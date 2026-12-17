"""Transactional Silver storage with DuckDB as the source of truth."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
from json import dumps
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import RLock
from typing import Self

import duckdb
from pydantic import TypeAdapter

from quantcore.adapters.base import (
    HistoryResult,
    InstrumentCatalog,
    MarketBarResult,
    SnapshotResult,
)
from quantcore.core.bars import BarInput, BarInputKind, MarketBar
from quantcore.core.enums import VerificationStatus
from quantcore.core.models import (
    DataProvenance,
    DataQualityIssue,
    DataUsagePolicy,
    Instant,
    MarketOfferSnapshot,
    MarketSnapshot,
    SourceMarketMapping,
    SourceResponse,
)
from quantcore.quality.engine import Assessment
from quantcore.quality.models import QualityReport
from quantcore.storage.bar_migration import migrate_bars_v2
from quantcore.storage.bars import (
    BAR_SELECTION,
    bar_query,
    mark_verified_bars,
    prepare_bars,
    read_bar_rows,
    save_bar_versions,
)
from quantcore.storage.base import (
    SaveResult,
    SaveStatus,
    StorageConflictError,
    StorageError,
    StorageFilter,
    StoragePolicyError,
    StorageStats,
    StoredHistory,
    StoredSnapshot,
)
from quantcore.storage.deadlines import (
    bound_deadline,
    install_retention,
    migrate_retention,
    tighten_snapshot_responses,
)
from quantcore.storage.exports import managed_export_path, publish_export
from quantcore.storage.history import prepare_history, read_history_rows, save_history_versions
from quantcore.storage.lineage import (
    input_key,
    install_bar_lineage,
    registered_input,
    verify_bar_inputs,
)
from quantcore.storage.policy import (
    ConditionEvidence,
    StoragePermission,
    authorize,
    authorize_derivation,
    earliest,
)
from quantcore.storage.quality import install_quality, read_annotations, save_annotation
from quantcore.storage.raw import RawArchive, RawReceipt
from quantcore.storage.retention import (
    RetentionMode,
    RetentionOptions,
    RetentionReport,
    run_retention,
)
from quantcore.storage.schema import (
    BARS_DDL,
    DDL,
    DECIMAL_COLUMNS,
    DECIMAL_TYPE,
    OBSERVATION_COLUMNS,
    SCHEMA_VERSION,
    encode_decimal,
)

_INSTANT = TypeAdapter(Instant)
_ISSUES = TypeAdapter(tuple[DataQualityIssue, ...])
_KEY = "source_id, market_key, snapshot_id, revision"
_OBSERVATION_SELECTION = ", ".join(f"o.{column}" for column in OBSERVATION_COLUMNS)
_STORED_SELECTION = """
    s.snapshot_json, s.market_json, r.response_json, r.provenance_json,
    p.policy_json, r.status, CAST(r.ingested_at AS VARCHAR),
    CAST(s.available_at AS VARCHAR), CAST(s.expires_at AS VARCHAR),
    s.catalog_json, s.quality_issues_json
"""
_DELIVERY_JOIN = """
    JOIN source_responses r
      ON r.source_id = s.source_id AND r.response_id = s.first_response_id
    JOIN data_usage_policies p ON p.source_id = r.source_id AND p.policy_id = r.policy_id
"""


def _digest(value: object) -> str:
    return sha256(dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def _market_key(market: SourceMarketMapping) -> str:
    return dumps((market.source_market_namespace, market.source_region, market.source_market_id))


def _offer_values(offer: MarketOfferSnapshot) -> tuple:
    values = offer.model_dump(include=set(OBSERVATION_COLUMNS))
    return tuple(
        encode_decimal(values[key]) if key in DECIMAL_COLUMNS else values[key]
        for key in OBSERVATION_COLUMNS
    )


class DuckDBStorage:
    def __init__(
        self,
        path: Path,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        managed_exports_root: Path | None = None,
        allow_bounded_bars: bool = False,
    ) -> None:
        self._path = path
        self._clock = clock
        self._managed_exports_root = managed_exports_root or path.parent
        self._allow_bounded_bars = allow_bounded_bars
        self._lock = RLock()
        self._connection: duckdb.DuckDBPyConnection | None = None
        self._in_transaction = False

    def __enter__(self) -> Self:
        self.initialize()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @property
    def _db(self) -> duckdb.DuckDBPyConnection:
        if self._connection is None:
            raise StorageError("Хранилище закрыто или не инициализировано.")
        return self._connection

    def _now(self) -> datetime:
        return _INSTANT.validate_python(self._clock())

    def initialize(self) -> None:
        with self._lock:
            if self._connection is not None:
                return
            try:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                self._connection = duckdb.connect(str(self._path))
                self._db.execute("SET TimeZone = 'UTC'")
                with self._transaction():
                    self._db.execute("""
                        CREATE TABLE IF NOT EXISTS schema_metadata (
                            singleton BOOLEAN PRIMARY KEY CHECK (singleton),
                            version INTEGER NOT NULL
                        )
                    """)
                    row = self._db.execute("SELECT version FROM schema_metadata").fetchone()
                    if row is None:
                        self._db.execute(DDL)
                        self._db.execute(BARS_DDL)
                        self._db.execute(
                            "INSERT INTO schema_metadata VALUES (TRUE, ?)", [SCHEMA_VERSION]
                        )
                        install_retention(self._db)
                    elif row[0] in (1, 2, 3):
                        if row[0] == 2:
                            migrate_bars_v2(self._db)
                        migrate_retention(self._db, row[0])
                        self._db.execute("UPDATE schema_metadata SET version = ?", [SCHEMA_VERSION])
                    elif row[0] in (4, 5, 6):
                        install_retention(self._db)
                        self._db.execute("UPDATE schema_metadata SET version = ?", [SCHEMA_VERSION])
                    elif row[0] == SCHEMA_VERSION:
                        install_retention(self._db)
                    else:
                        raise StorageError("Версия физической схемы DuckDB не поддерживается.")
                    install_quality(self._db)
                    install_bar_lineage(
                        self._db,
                        migration_cutoff=self._now() if row and row[0] != SCHEMA_VERSION else None,
                    )
            except (duckdb.Error, OSError, StorageError) as error:
                self.close()
                if isinstance(error, StorageError):
                    raise
                raise StorageError("Не удалось инициализировать DuckDB.") from error

    def close(self) -> None:
        with self._lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    @contextmanager
    def write_scope(self) -> Iterator[None]:
        """Coordinate Bronze/Silver publication with retention on this writer."""
        with self._lock:
            yield

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        if self._in_transaction:
            yield
            return
        self._db.execute("BEGIN")
        self._in_transaction = True
        try:
            yield
            self._db.execute("COMMIT")
        except BaseException:
            self._db.execute("ROLLBACK")
            raise
        finally:
            self._in_transaction = False

    def save_with_quality(
        self,
        write: Callable[[], SaveResult],
        result: SnapshotResult | HistoryResult | MarketBarResult,
        assessment: Assessment,
        *,
        evidence: tuple[ConditionEvidence, ...] = (),
    ) -> SaveResult:
        with self._lock:
            staged = replace(
                assessment,
                details=assessment.details.copy(),
                by_rule=assessment.by_rule.copy(),
                by_severity=assessment.by_severity.copy(),
            )
            try:
                with self._transaction():
                    saved = write()
                    staged.after_save(saved)
                    save_annotation(self._db, result, staged, saved, self._now(), evidence)
            except duckdb.Error as error:
                raise StorageError("Запись рыночных данных и оценки качества отменена.") from error
            assessment.report = staged.report
            assessment.details = staged.details
            assessment.by_rule = staged.by_rule
            assessment.by_severity = staged.by_severity
            return saved

    def retained_quality_inputs(
        self, references: set[tuple[str, str]], now: datetime
    ) -> set[tuple[str, str]]:
        with self._lock:
            if self._connection is None or not references:
                return set()
            sources, deliveries = zip(*sorted(references), strict=True)
            try:
                return set(
                    self._db.execute(
                        """
                    WITH requested AS (SELECT unnest(?::VARCHAR[]) AS source_id,
                                              unnest(?::VARCHAR[]) AS response_id)
                    SELECT r.source_id, r.response_id
                    FROM source_responses r JOIN requested USING (source_id, response_id)
                    LEFT JOIN effective_retention_deadlines d
                      ON d.retention_key = retention_key(['response', r.source_id, r.response_id])
                    WHERE least(r.expires_at, d.expires_at) IS NULL
                       OR least(r.expires_at, d.expires_at) > ?
                """,
                        [list(sources), list(deliveries), now],
                    ).fetchall()
                )
            except duckdb.Error as error:
                raise StorageError("Не удалось проверить сроки входов оценки качества.") from error

    def read_quality(
        self,
        *,
        source_id: str | None = None,
        response_id: str | None = None,
        as_of: datetime | None = None,
    ) -> tuple[QualityReport, ...]:
        with self._lock:
            return read_annotations(
                self._db,
                self._now(),
                source_id,
                response_id,
                _INSTANT.validate_python(as_of) if as_of is not None else None,
            )

    def save_snapshot(
        self, result: SnapshotResult, *, evidence: tuple[ConditionEvidence, ...] = ()
    ) -> SaveResult:
        with self._lock:
            now = self._now()
            permissions = (StoragePermission.NORMALIZED, StoragePermission.ARCHIVE)
            if result.response.bronze_archive_id is not None:
                permissions += (StoragePermission.RAW,)
            expiry = authorize(
                result.usage_policy,
                permissions,
                received_at=result.response.received_at,
                retention_started_at=result.provenance.retention_started_at,
                now=now,
                evidence=evidence,
            )
            rows = sorted(
                (_offer_values(offer) for offer in result.observations), key=lambda row: row[0]
            )
            if len({row[0] for row in rows}) != len(rows):
                raise StorageConflictError("Дублируется ключ инструмента внутри снимка.")
            try:
                with self._transaction():
                    return self._save(result, rows, now, expiry)
            except duckdb.Error as error:
                raise StorageError("Запись снимка в DuckDB отменена.") from error

    def _save(
        self,
        result: SnapshotResult,
        rows: list[tuple],
        now: datetime,
        expiry: datetime | None,
    ) -> SaveResult:
        response = result.response
        provenance = result.provenance
        policy = result.usage_policy
        source = result.market.source_id
        market_key = _market_key(result.market)
        snapshot = result.snapshot
        rejected = response.records_rejected or 0
        # Silver receives only approved normalizations and allowlisted response metadata.
        hidden_response_fields = {"raw_body", "raw_reference", "raw_checksum"}
        archive_id = response.bronze_archive_id
        response_identity = response.model_dump_json(
            exclude=hidden_response_fields | {"bronze_archive_id"}
        )
        response_json = (
            response.model_dump_json(exclude=hidden_response_fields)
            if archive_id is not None
            else response_identity
        )
        provenance_json = provenance.model_dump_json(exclude={"raw_checksum"})
        catalog_content = None
        if result.catalog is not None:
            catalog_content = [
                *sorted(item.model_dump_json() for item in result.catalog.instruments),
                *sorted(item.model_dump_json() for item in result.catalog.variants),
                *sorted(
                    item.model_dump_json(exclude={"verified_at"})
                    for item in result.catalog.mappings
                ),
            ]
        payload = _digest(
            (
                result.status.value,
                rows,
                catalog_content,
                result.market.source_market_mapping_id,
                result.market.market_segment_id,
            )
        )
        snapshot_id = snapshot.snapshot_id if snapshot else None
        expiry = bound_deadline(self._db, ["response", source, response.response_id], expiry, now)
        if snapshot_id is not None:
            expiry = bound_deadline(
                self._db, ["snapshot", source, market_key, snapshot_id], expiry, now
            )
            if expiry is not None:
                tighten_snapshot_responses(self._db, source, market_key, snapshot_id, expiry)
                self._db.execute(
                    """
                    UPDATE market_snapshots SET expires_at = least(expires_at, ?)
                    WHERE source_id = ? AND market_key = ? AND snapshot_id = ?
                """,
                    [expiry, source, market_key, snapshot_id],
                )
        delivery_fingerprint = _digest(
            (
                payload,
                snapshot_id,
                response_identity,
                provenance_json,
                policy.model_dump(mode="json"),
                result.market.model_dump(mode="json"),
                result.catalog.model_dump(mode="json") if result.catalog else None,
                result.quality_issues and _ISSUES.dump_python(result.quality_issues, mode="json"),
                snapshot.model_dump(mode="json")
                if snapshot
                else (
                    result.previous_snapshot.model_dump(mode="json")
                    if result.previous_snapshot
                    else None
                ),
            )
        )
        previous = self._db.execute(
            """
            SELECT delivery_fingerprint, snapshot_id, revision, CAST(expires_at AS VARCHAR),
                   json_extract_string(response_json, '$.bronze_archive_id')
            FROM source_responses WHERE source_id = ? AND response_id = ?
        """,
            [source, response.response_id],
        ).fetchone()
        if previous is not None:
            if previous[0] != delivery_fingerprint:
                raise StorageConflictError("Идентификатор доставки уже занят другим ответом.")
            if previous[3] is not None and _INSTANT.validate_python(previous[3]) <= now:
                raise StoragePolicyError("Истёк разрешённый срок хранения доставки.")
            if snapshot is not None:
                self._tighten_expiry(source, market_key, previous[1], previous[2], expiry)
            if archive_id is not None and previous[4] != archive_id:
                if previous[4] is not None:
                    raise StorageConflictError("Доставка уже связана с другим объектом Bronze.")
                self._db.execute(
                    """
                    UPDATE source_responses SET response_json = ?
                    WHERE source_id = ? AND response_id = ?
                """,
                    [response_json, source, response.response_id],
                )
            return SaveResult(
                status=SaveStatus.NO_UPDATE if snapshot is None else SaveStatus.DUPLICATE,
                delivery_replayed=True,
                snapshot_id=previous[1],
                revision=previous[2],
                duplicates=len(rows),
                rejected=rejected,
            )

        self._ensure_policy(policy)

        if snapshot is None:
            known = result.previous_snapshot
            link = None
            if known is not None:
                link = self._db.execute(
                    """
                    SELECT snapshot_id, revision, expires_at FROM market_snapshots
                    WHERE source_id = ? AND market_key = ? AND snapshot_id = ? AND revision = ?
                      AND (expires_at IS NULL OR expires_at > ?)
                """,
                    [source, market_key, known.snapshot_id, known.revision, now],
                ).fetchone()
            known_id, known_revision, known_expiry = (
                link if link is not None else (None, None, None)
            )
            expiry = earliest(expiry, known_expiry)
            self._insert_delivery(
                result,
                market_key,
                known_id,
                known_revision,
                now,
                expiry,
                response_json,
                provenance_json,
                delivery_fingerprint,
            )
            return SaveResult(
                status=SaveStatus.NO_UPDATE,
                snapshot_id=known_id,
                revision=known_revision,
                rejected=rejected,
            )

        history = self._db.execute(
            """
            SELECT revision, content_fingerprint, CAST(published_at AS VARCHAR),
                   CAST(expires_at AS VARCHAR), CAST(observed_at AS VARCHAR)
            FROM market_snapshots
            WHERE source_id = ? AND market_key = ? AND snapshot_id = ?
            ORDER BY revision DESC
        """,
            [source, market_key, snapshot_id],
        ).fetchall()
        content = _digest(
            (
                payload,
                snapshot.completeness.value,
                provenance.normalizer_version,
                provenance.domain_schema_version,
                snapshot.stream_key,
                snapshot.coverage_scope.value,
            )
        )
        published_at = snapshot.published_at
        current_publications = [_INSTANT.validate_python(row[2]) for row in history if row[2]]
        confirmed_republication = (
            published_at is not None
            and bool(current_publications)
            and published_at > max(current_publications)
        )
        for old_revision, old_content, old_publication, expires, observed in history:
            previous_observed = _INSTANT.validate_python(observed) if observed is not None else None
            if previous_observed != snapshot.observed_at:
                raise StorageConflictError("Один ключ снимка связан с разным временем наблюдения.")
            publication_differs = (
                published_at is not None
                and old_publication is not None
                and _INSTANT.validate_python(old_publication) != published_at
            )
            if old_content != content or confirmed_republication or publication_differs:
                continue
            expiry = earliest(expiry, _INSTANT.validate_python(expires) if expires else None)
            if expiry is not None and expiry <= now:
                raise StoragePolicyError("Повторная доставка не продлевает срок хранения снимка.")
            self._insert_delivery(
                result,
                market_key,
                snapshot_id,
                old_revision,
                now,
                expiry,
                response_json,
                provenance_json,
                delivery_fingerprint,
            )
            self._tighten_expiry(source, market_key, snapshot_id, old_revision, expiry)
            return SaveResult(
                status=SaveStatus.DUPLICATE,
                snapshot_id=snapshot_id,
                revision=old_revision,
                duplicates=len(rows),
                rejected=rejected,
            )

        prior_expiries = [_INSTANT.validate_python(row[3]) for row in history if row[3]]
        if prior_expiries:
            expiry = earliest(expiry, min(prior_expiries))
        if expiry is not None and expiry <= now:
            raise StoragePolicyError("Ревизия не продлевает срок хранения снимка.")
        revision = history[0][0] + 1 if history else 1
        self._insert_delivery(
            result,
            market_key,
            snapshot_id,
            revision,
            now,
            expiry,
            response_json,
            provenance_json,
            delivery_fingerprint,
        )
        stored_snapshot = snapshot.model_copy(update={"revision": revision})
        self._db.execute(
            """
            INSERT INTO market_snapshots VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
        """,
            [
                source,
                market_key,
                snapshot_id,
                revision,
                snapshot.source_market_mapping_id,
                snapshot.market_segment_id,
                response.response_id,
                snapshot.observed_at,
                published_at,
                max(now, published_at or now, snapshot.observed_at or now),
                expiry,
                snapshot.completeness.value,
                provenance.normalizer_version,
                provenance.domain_schema_version,
                content,
                snapshot.content_fingerprint,
                stored_snapshot.model_dump_json(),
                result.market.model_dump_json(),
                result.catalog.model_dump_json() if result.catalog else None,
                _ISSUES.dump_json(result.quality_issues).decode(),
            ],
        )
        self._insert_observations(source, market_key, snapshot.snapshot_id, revision, rows)
        ready_at = max(now, self._now(), published_at or now, snapshot.observed_at or now)
        if expiry is not None and ready_at >= expiry:
            raise StoragePolicyError("Разрешённый срок истёк во время записи.")
        self._db.execute(
            """
            UPDATE market_snapshots SET available_at = ?
            WHERE source_id = ? AND market_key = ? AND snapshot_id = ? AND revision = ?
        """,
            [ready_at, source, market_key, snapshot.snapshot_id, revision],
        )
        return SaveResult(
            status=SaveStatus.SAVED,
            snapshot_id=snapshot_id,
            revision=revision,
            observations_written=len(rows),
            rejected=rejected,
            new_revisions=int(bool(history)),
        )

    def _ensure_policy(self, policy: DataUsagePolicy) -> None:
        source = policy.source_id
        policy_json = policy.model_dump_json()
        self._db.execute(
            "INSERT INTO data_usage_policies VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
            [source, policy.usage_policy_id, policy_json],
        )
        stored_policy = self._db.execute(
            """
            SELECT policy_json FROM data_usage_policies WHERE source_id = ? AND policy_id = ?
        """,
            [source, policy.usage_policy_id],
        ).fetchone()
        if stored_policy is None or DataUsagePolicy.model_validate_json(stored_policy[0]) != policy:
            raise StorageConflictError("Идентификатор политики уже занят другим набором условий.")

    def register_external_bar_input(self, item: BarInput) -> None:
        """Register a verified input through a trusted operator path, never during ingest."""
        with self._lock:
            now = self._now()
            item = BarInput.model_validate(item.model_dump())
            if (
                item.kind != BarInputKind.EXTERNAL
                or item.revision is None
                or item.available_at > now
                or item.usage_policy.verification_status != VerificationStatus.VERIFIED
            ):
                raise StoragePolicyError("Требуется проверенный внешний вход и версия.")
            expiry = authorize(
                item.usage_policy,
                (
                    StoragePermission.DERIVED,
                    StoragePermission.NORMALIZED,
                    StoragePermission.ARCHIVE,
                ),
                received_at=item.provenance.received_at,
                retention_started_at=item.provenance.retention_started_at,
                existing_expiry=item.expires_at,
                now=now,
            )
            if expiry is not None:
                raise StoragePolicyError("Реестр внешних входов не поддерживает обязательный TTL.")
            try:
                with self._transaction():
                    source, response, observation, revision = input_key(item)
                    if self._db.execute(
                        "SELECT 1 FROM source_responses WHERE source_id = ? AND response_id = ?",
                        [source, response],
                    ).fetchone():
                        raise StoragePolicyError("Исходная доставка уже зарегистрирована в Silver.")
                    if bound_deadline(self._db, ["response", source, response], None, now):
                        raise StoragePolicyError("Для доставки уже действует ограниченный срок.")
                    previous = registered_input(self._db, item)
                    if previous is not None:
                        if previous != item:
                            raise StoragePolicyError(
                                "Внешнее наблюдение уже связано с другими данными."
                            )
                        return
                    response_origin = self._db.execute(
                        """
                        SELECT input_json FROM verified_external_bar_inputs
                        WHERE source_id = ? AND response_id = ? LIMIT 1
                        """,
                        [source, response],
                    ).fetchone()
                    if response_origin:
                        known = BarInput.model_validate_json(response_origin[0])
                        if (
                            known.provenance != item.provenance
                            or known.usage_policy != item.usage_policy
                        ):
                            raise StoragePolicyError(
                                "Происхождение внешней доставки уже зафиксировано."
                            )
                    self._ensure_policy(item.usage_policy)
                    self._db.execute(
                        "INSERT INTO verified_external_bar_inputs VALUES (?, ?, ?, ?, ?)",
                        [source, response, observation, revision, item.model_dump_json()],
                    )
            except duckdb.Error as error:
                raise StorageError("Регистрация внешнего наблюдения отменена.") from error

    def _insert_delivery(
        self,
        result: SnapshotResult | MarketBarResult | HistoryResult,
        market_key: str,
        snapshot_id: str | None,
        revision: int | None,
        now: datetime,
        expiry: datetime | None,
        response_json: str,
        provenance_json: str,
        delivery_fingerprint: str,
    ) -> None:
        expiry = bound_deadline(
            self._db,
            ["response", result.market.source_id, result.response.response_id],
            expiry,
            now,
        )
        if self._db.execute(
            "SELECT 1 FROM verified_external_bar_inputs WHERE source_id = ? AND response_id = ?",
            [result.market.source_id, result.response.response_id],
        ).fetchone():
            raise StoragePolicyError("Идентификатор доставки зарезервирован для внешнего входа.")
        self._db.execute(
            """
            INSERT INTO source_responses VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
            [
                result.market.source_id,
                result.response.response_id,
                result.usage_policy.usage_policy_id,
                market_key,
                snapshot_id,
                revision,
                result.status.value,
                result.response.received_at,
                now,
                expiry,
                response_json,
                provenance_json,
                delivery_fingerprint,
            ],
        )

    def _tighten_expiry(
        self,
        source: str,
        market_key: str,
        snapshot_id: str | None,
        revision: int | None,
        expiry: datetime | None,
    ) -> None:
        if expiry is None or snapshot_id is None:
            return
        self._db.execute(
            """
            UPDATE market_snapshots SET expires_at = ?
            WHERE source_id = ? AND market_key = ? AND snapshot_id = ? AND revision = ?
              AND (expires_at IS NULL OR expires_at > ?)
        """,
            [expiry, source, market_key, snapshot_id, revision, expiry],
        )

    def _insert_observations(
        self, source: str, market_key: str, snapshot_id: str, revision: int, rows: list[tuple]
    ) -> None:
        if not rows:
            return
        casts = ", ".join(
            f"CAST(batch.{name} AS {DECIMAL_TYPE})" if name in DECIMAL_COLUMNS else f"batch.{name}"
            for name in OBSERVATION_COLUMNS
        )
        arrays = ", ".join(
            f"UNNEST(?::{'BIGINT' if name == 'active_listings_count' else 'VARCHAR'}[]) AS {name}"
            for name in OBSERVATION_COLUMNS
        )
        # Column lists make this one vectorized INSERT, without a temporary data file.
        self._db.execute(
            f"INSERT INTO market_offer_observations "
            f"SELECT ?, ?, ?, ?, {casts} FROM (SELECT {arrays}) batch",
            [source, market_key, snapshot_id, revision, *map(list, zip(*rows, strict=True))],
        )

    def _visible(
        self,
        selection: StorageFilter,
        *,
        snapshot_id: str | None = None,
        revision: int | None = None,
    ) -> tuple[str, list]:
        now = self._now()
        cutoff = min(selection.as_of, now) if selection.as_of is not None else now
        expiry = "least(s.expires_at, scope.expires_at, receipt.expires_at)"
        conditions = ["available_at <= ?", f"({expiry} IS NULL OR {expiry} > ?)"]
        params = [cutoff, now]
        for field, value in (
            ("source_id", selection.source_id),
            ("market_segment_id", selection.market_segment_id),
            ("source_market_mapping_id", selection.source_market_mapping_id),
            ("snapshot_id", snapshot_id),
            ("revision", revision),
        ):
            if value is not None:
                conditions.append(f"{field} = ?")
                params.append(value)
        for operator, value in ((">=", selection.start), ("<", selection.end)):
            if value is not None:
                conditions.append(f"observed_at {operator} ?")
                params.append(value)
        return (
            f"""
            WITH visible AS (
                SELECT s.* REPLACE ({expiry} AS expires_at)
                FROM market_snapshots s
                LEFT JOIN effective_retention_deadlines scope ON scope.retention_key =
                    retention_key(['snapshot', s.source_id, s.market_key, s.snapshot_id])
                LEFT JOIN effective_retention_deadlines receipt ON receipt.retention_key =
                    retention_key(['response', s.source_id, s.first_response_id])
                WHERE {" AND ".join(conditions)}
                QUALIFY row_number() OVER (
                    PARTITION BY source_id, market_key, snapshot_id
                    ORDER BY CASE completeness WHEN 'COMPLETE' THEN 0
                                                WHEN 'PARTIAL' THEN 1 ELSE 2 END,
                             coalesce(published_at, available_at) DESC, revision DESC
                ) = 1
            )
        """,
            params,
        )

    def _select_snapshots(
        self,
        selection: StorageFilter,
        *,
        snapshot_id: str | None = None,
        revision: int | None = None,
    ) -> tuple[StoredSnapshot, ...]:
        visible, params = self._visible(selection, snapshot_id=snapshot_id, revision=revision)
        instrument = ""
        if selection.instrument_id is not None:
            instrument = f"""
                WHERE EXISTS (
                    SELECT 1 FROM market_offer_observations o JOIN visible v USING ({_KEY})
                    WHERE v.source_id = s.source_id AND v.market_key = s.market_key
                      AND v.snapshot_id = s.snapshot_id AND v.revision = s.revision
                      AND o.instrument_id = ?
                )
            """
            params.append(selection.instrument_id)
        rows = self._db.execute(
            f"{visible} SELECT {_STORED_SELECTION} FROM visible s {_DELIVERY_JOIN} {instrument} "
            "ORDER BY s.observed_at, s.source_id, s.market_key, s.snapshot_id",
            params,
        ).fetchall()
        return tuple(
            StoredSnapshot(
                snapshot=MarketSnapshot.model_validate_json(snap),
                market=SourceMarketMapping.model_validate_json(market),
                response=SourceResponse.model_validate_json(response),
                provenance=DataProvenance.model_validate_json(provenance),
                usage_policy=DataUsagePolicy.model_validate_json(policy),
                status=status,
                ingested_at=ingested,
                available_at=available,
                expires_at=expiry,
                catalog=InstrumentCatalog.model_validate_json(catalog) if catalog else None,
                quality_issues=_ISSUES.validate_json(issues),
            )
            for (
                snap,
                market,
                response,
                provenance,
                policy,
                status,
                ingested,
                available,
                expiry,
                catalog,
                issues,
            ) in rows
        )

    def get_snapshot(
        self,
        source_id: str,
        snapshot_id: str,
        *,
        source_market_mapping_id: str | None = None,
        revision: int | None = None,
        as_of: datetime | None = None,
    ) -> StoredSnapshot | None:
        with self._lock:
            rows = self._select_snapshots(
                StorageFilter(
                    source_id=source_id,
                    source_market_mapping_id=source_market_mapping_id,
                    as_of=as_of,
                ),
                snapshot_id=snapshot_id,
                revision=revision,
            )
            if len(rows) > 1:
                raise StorageConflictError("Уточните исходный рынок для неоднозначного ключа.")
            return rows[0] if rows else None

    def list_snapshots(self, selection: StorageFilter | None = None) -> tuple[StoredSnapshot, ...]:
        with self._lock:
            return self._select_snapshots(selection or StorageFilter())

    def _select_offers(
        self,
        selection: StorageFilter,
        *,
        snapshot_id: str | None = None,
        revision: int | None = None,
    ) -> tuple[str, str, list]:
        cte, params = self._visible(selection, snapshot_id=snapshot_id, revision=revision)
        where = ""
        if selection.instrument_id is not None:
            where = "WHERE o.instrument_id = ?"
            params.append(selection.instrument_id)
        source = f"""
            FROM market_offer_observations o JOIN visible s USING ({_KEY})
            {_DELIVERY_JOIN} {where}
        """
        return cte, source, params

    def read_observations(
        self,
        selection: StorageFilter | None = None,
        *,
        snapshot_id: str | None = None,
        revision: int | None = None,
        limit: int | None = None,
    ) -> tuple[MarketOfferSnapshot, ...]:
        if limit is not None and (type(limit) is not int or limit < 1):
            raise ValueError("INVALID_OFFER_READ_LIMIT")
        with self._lock:
            cte, source, params = self._select_offers(
                selection or StorageFilter(), snapshot_id=snapshot_id, revision=revision
            )
            rows = self._db.execute(
                f"""
                {cte}
                SELECT s.source_id, s.source_market_mapping_id, s.market_segment_id,
                       s.snapshot_id, s.revision, CAST(s.observed_at AS VARCHAR),
                       CAST(r.received_at AS VARCHAR),
                       json_extract_string(r.provenance_json, '$.provenance_id'),
                       {_OBSERVATION_SELECTION}
                {source}
                ORDER BY s.observed_at, s.source_id, s.market_key, s.snapshot_id,
                         o.source_instrument_mapping_id
            """,
                params,
            ).fetchall()
            return tuple(
                MarketOfferSnapshot(
                    source_id=source_id,
                    source_market_mapping_id=mapping,
                    market_segment_id=segment,
                    snapshot_id=snapshot,
                    snapshot_revision=revision,
                    observed_at=observed,
                    received_at=received,
                    provenance_id=provenance,
                    **dict(zip(OBSERVATION_COLUMNS, fields, strict=True)),
                )
                for (
                    source_id,
                    mapping,
                    segment,
                    snapshot,
                    revision,
                    observed,
                    received,
                    provenance,
                    *fields,
                ) in rows
            )

    def save_bars(
        self, result: MarketBarResult, *, evidence: tuple[ConditionEvidence, ...] = ()
    ) -> SaveResult:
        with self._lock:
            now = self._now()
            response = result.response
            permissions = (StoragePermission.NORMALIZED, StoragePermission.ARCHIVE)
            if response.bronze_archive_id:
                permissions += (StoragePermission.RAW,)
            expiry = authorize(
                result.usage_policy,
                permissions,
                received_at=response.received_at,
                retention_started_at=result.provenance.retention_started_at,
                now=now,
                evidence=evidence,
            )
            input_expiry = authorize_derivation(
                result.observations,
                result.usage_policy,
                permissions,
                received_at=response.received_at,
                retention_started_at=result.provenance.retention_started_at,
                now=now,
                evidence=evidence,
            )
            expiry = earliest(expiry, input_expiry)
            if expiry is not None and not self._allow_bounded_bars:
                raise StoragePolicyError(
                    "Запись свечей с TTL требует действующего расписания очистки."
                )
            prepared = prepare_bars(result)
            response_json = response.model_dump_json(
                exclude={"raw_body", "raw_reference", "raw_checksum"}
            )
            provenance_json = result.provenance.model_dump_json(exclude={"raw_checksum"})
            delivery_metadata = (
                result.model_dump(mode="json", exclude={"observations", "response", "provenance"}),
                response.model_dump_json(
                    exclude={"raw_body", "raw_reference", "raw_checksum", "bronze_archive_id"}
                ),
                provenance_json,
            )
            fingerprint = _digest(
                (
                    "MARKET_BAR",
                    [
                        (row.identity, row.fingerprint, row.bar.available_at.isoformat())
                        for row in prepared
                    ],
                    *delivery_metadata,
                )
            )
            try:
                with self._transaction():
                    verified = verify_bar_inputs(self._db, result, now)
                    expiry = bound_deadline(
                        self._db,
                        ["response", result.market.source_id, response.response_id],
                        expiry,
                        now,
                    )
                    delivery_expiry = expiry
                    for row in prepared:
                        if row.bar.inputs:
                            self._db.executemany(
                                """
                                INSERT INTO retention_dependencies VALUES (
                                    retention_key(?::VARCHAR[]), retention_key(?::VARCHAR[])
                                ) ON CONFLICT DO NOTHING
                            """,
                                [
                                    (
                                        ["response", result.market.source_id, response.response_id],
                                        [
                                            "response",
                                            item.provenance.source_id,
                                            item.provenance.response_id,
                                        ],
                                    )
                                    for item in row.bar.inputs
                                ],
                            )
                        inherited = [
                            bound_deadline(
                                self._db,
                                [
                                    "response",
                                    item.provenance.source_id,
                                    item.provenance.response_id,
                                ],
                                verified[item.model_dump_json()],
                                now,
                            )
                            for item in row.bar.inputs
                        ]
                        actual = bound_deadline(
                            self._db, ["bar", row.identity], earliest(expiry, *inherited), now
                        )
                        delivery_expiry = earliest(delivery_expiry, actual)
                        if actual is not None:
                            if not self._allow_bounded_bars:
                                raise StoragePolicyError(
                                    "Для свечей с TTL требуется канал очистки."
                                )
                            self._db.execute(
                                """
                                INSERT INTO retention_deadlines
                                SELECT DISTINCT
                                    retention_key(['response', d.source_id, d.response_id]), ?
                                FROM bar_deliveries d JOIN market_bars b USING (bar_id, revision)
                                WHERE b.identity_key = ?
                                ON CONFLICT (retention_key) DO UPDATE
                                SET expires_at = least(retention_deadlines.expires_at,
                                                       excluded.expires_at)
                            """,
                                [actual, row.identity],
                            )
                    expiry = bound_deadline(
                        self._db,
                        ["response", result.market.source_id, response.response_id],
                        delivery_expiry,
                        now,
                    )
                    previous = self._db.execute(
                        """
                        SELECT delivery_fingerprint,
                               json_extract_string(response_json, '$.bronze_archive_id')
                        FROM source_responses WHERE source_id = ? AND response_id = ?
                        """,
                        [result.market.source_id, response.response_id],
                    ).fetchone()
                    if previous is not None:
                        matches = previous[0] == fingerprint
                        if not matches and all(row.legacy_id is not None for row in prepared):
                            legacy_fingerprint = _digest(
                                (
                                    "MARKET_BAR",
                                    [
                                        (
                                            row.legacy_id,
                                            row.fingerprint,
                                            row.bar.available_at.isoformat(),
                                        )
                                        for row in prepared
                                    ],
                                    *delivery_metadata,
                                )
                            )
                            if previous[0] == legacy_fingerprint:
                                identities = self._db.execute(
                                    """
                                    SELECT b.identity_key FROM bar_deliveries d
                                    JOIN market_bars b USING (bar_id, revision)
                                    WHERE d.source_id = ? AND d.response_id = ?
                                    """,
                                    [result.market.source_id, response.response_id],
                                ).fetchall()
                                matches = {identity for (identity,) in identities} == {
                                    row.identity for row in prepared
                                }
                        if not matches or (
                            previous[1]
                            and response.bronze_archive_id
                            and previous[1] != response.bronze_archive_id
                        ):
                            raise StorageConflictError("Идентификатор доставки уже занят.")
                        if response.bronze_archive_id and previous[1] is None:
                            self._db.execute(
                                """
                                UPDATE source_responses SET response_json = ?
                                WHERE source_id = ? AND response_id = ?
                                """,
                                [response_json, result.market.source_id, response.response_id],
                            )
                        if any(row.bar.requires_derived_permission for row in prepared):
                            mark_verified_bars(
                                self._db, result.market.source_id, response.response_id
                            )
                        return SaveResult(
                            status=SaveStatus.DUPLICATE,
                            delivery_replayed=True,
                            duplicates=len(prepared),
                            rejected=response.records_rejected or 0,
                        )
                    self._ensure_policy(result.usage_policy)
                    self._insert_delivery(
                        result,
                        _market_key(result.market),
                        None,
                        None,
                        now,
                        expiry,
                        response_json,
                        provenance_json,
                        fingerprint,
                    )
                    return save_bar_versions(self._db, result, prepared, now)
            except duckdb.Error as error:
                raise StorageError("Запись свечей в DuckDB отменена.") from error

    def backfill_target(self) -> tuple[str, str | None]:
        """Opaque checkpoint binding, without creating or opening the market database."""
        path = self._path.resolve()
        location = sha256(str(path).encode()).hexdigest()[:32]
        try:
            attributes = path.stat()
        except FileNotFoundError:
            return location, None
        except OSError as error:
            raise StorageError("Не удалось подтвердить идентичность базы импорта.") from error
        generation = sha256(f"{attributes.st_dev}:{attributes.st_ino}".encode()).hexdigest()[:32]
        return location, generation

    def save_history(
        self, result: HistoryResult, *, evidence: tuple[ConditionEvidence, ...] = ()
    ) -> SaveResult:
        with self._lock:
            now = self._now()
            response = result.response
            expiry = authorize(
                result.usage_policy,
                (StoragePermission.NORMALIZED, StoragePermission.ARCHIVE),
                received_at=response.received_at,
                retention_started_at=result.provenance.retention_started_at,
                now=now,
                evidence=evidence,
            )
            if expiry is not None:
                raise StoragePolicyError("Исторический импорт с TTL требует расписания очистки.")
            if response.bronze_archive_id is not None:
                raise StoragePolicyError("Исторический импорт не прикрепляет исходный архив.")
            prepared = prepare_history(result)
            source = result.market.source_id
            response_json = response.model_dump_json(
                exclude={"raw_body", "raw_reference", "raw_checksum"}
            )
            provenance_json = result.provenance.model_dump_json(exclude={"raw_checksum"})
            digest = _digest(
                (
                    result.request.data_type.value,
                    response_json,
                    provenance_json,
                    result.usage_policy.model_dump(mode="json"),
                    [
                        (
                            row.key,
                            row.fingerprint,
                            (
                                row.observation.available_at.isoformat()
                                if row.observation.available_at
                                else None
                            ),
                        )
                        for row in prepared
                    ],
                    result.request.model_dump(mode="json"),
                )
            )
            try:
                with self._transaction():
                    previous = self._db.execute(
                        """
                        SELECT delivery_fingerprint FROM source_responses
                        WHERE source_id = ? AND response_id = ?
                    """,
                        [source, response.response_id],
                    ).fetchone()
                    self._ensure_policy(result.usage_policy)
                    keys = [row.key for row in prepared]
                    blocked = self._db.execute(
                        """
                        SELECT EXISTS (
                            SELECT 1 FROM retention_deadlines d
                            JOIN unnest(?::VARCHAR[]) k(key)
                              ON d.retention_key = retention_key(['history', k.key])
                        ) OR EXISTS (
                            SELECT 1 FROM history_deadlines
                            WHERE expires_at IS NOT NULL
                              AND history_id IN (SELECT unnest(?::VARCHAR[]))
                        )
                    """,
                        [keys, keys],
                    ).fetchone()[0]
                    if blocked:
                        raise StoragePolicyError("Повтор истории не отменяет обязательный TTL.")
                    if previous is not None:
                        if previous[0] != digest:
                            raise StorageConflictError("Идентификатор исторической доставки занят.")
                        return SaveResult(
                            status=SaveStatus.DUPLICATE,
                            delivery_replayed=True,
                            duplicates=len(prepared),
                            rejected=response.records_rejected or 0,
                        )
                    self._insert_delivery(
                        result,
                        _market_key(result.market),
                        None,
                        None,
                        now,
                        expiry,
                        response_json,
                        provenance_json,
                        digest,
                    )
                    return save_history_versions(self._db, result, prepared, now)
            except duckdb.Error as error:
                raise StorageError("Запись исторических агрегатов отменена.") from error

    def read_history(self, selection: StorageFilter | None = None) -> tuple[StoredHistory, ...]:
        with self._lock:
            return read_history_rows(self._db, selection or StorageFilter(), self._now())

    def read_reference_history(
        self, selection: StorageFilter | None = None
    ) -> tuple[StoredHistory, ...]:
        with self._lock:
            return read_history_rows(
                self._db, selection or StorageFilter(), self._now(), reference_versions=True
            )

    def read_bars(self, selection: StorageFilter | None = None) -> tuple[MarketBar, ...]:
        with self._lock:
            return read_bar_rows(self._db, selection or StorageFilter(), self._now())

    def export_bars_parquet(
        self,
        path: Path,
        selection: StorageFilter | None = None,
        *,
        evidence: tuple[ConditionEvidence, ...] = (),
    ) -> int:
        with self._lock:
            now = self._now()
            cte, source, params = bar_query(selection or StorageFilter(), now)
            count = self._db.execute(f"{cte} SELECT count(*) FROM visible", params).fetchone()
            if count is None or count[0] == 0:
                return 0
            cte += """
                , ancestors(root_id, root_revision, bar_id, revision) AS (
                    SELECT bar_id, revision, bar_id, revision FROM visible
                    UNION
                    SELECT a.root_id, a.root_revision, parent.bar_id, parent.revision
                    FROM ancestors a JOIN market_bars child USING (bar_id, revision)
                    CROSS JOIN LATERAL json_each(child.inputs) i
                    JOIN market_bars parent ON
                        parent.bar_id = json_extract_string(i.value, '$.observation_id')
                        AND parent.revision = CAST(json_extract(i.value, '$.revision') AS BIGINT)
                        AND parent.source_id =
                            json_extract_string(i.value, '$.provenance.source_id')
                        AND parent.first_response_id =
                            json_extract_string(i.value, '$.provenance.response_id')
                    WHERE coalesce(json_extract_string(i.value, '$.kind'), 'MARKET_BAR') =
                          'MARKET_BAR'
                ), applied AS (
                    SELECT a.root_id AS bar_id, a.root_revision AS revision,
                           p.policy_json, r.received_at, v.retention_expiry,
                           CAST(json_extract_string(r.provenance_json, '$.retention_started_at')
                               AS TIMESTAMPTZ) AS started_at,
                           (a.bar_id <> a.root_id OR a.revision <> a.root_revision
                               OR json_array_length(b.inputs) > 0
                               OR b.aggregation_method IS NOT NULL) AS derived
                    FROM ancestors a JOIN market_bars b USING (bar_id, revision)
                    JOIN visible v ON (v.bar_id, v.revision) = (a.root_id, a.root_revision)
                    JOIN bar_deliveries d ON (d.bar_id, d.revision) = (b.bar_id, b.revision)
                    JOIN source_responses r
                      ON r.source_id = d.source_id AND r.response_id = d.response_id
                    JOIN data_usage_policies p
                      ON p.source_id = r.source_id AND p.policy_id = r.policy_id
                    UNION ALL
                    SELECT a.root_id, a.root_revision, json_extract(i.value, '$.usage_policy'),
                           CAST(json_extract_string(i.value, '$.provenance.received_at')
                               AS TIMESTAMPTZ), v.retention_expiry,
                           CAST(json_extract_string(i.value, '$.provenance.retention_started_at')
                               AS TIMESTAMPTZ), TRUE
                    FROM ancestors a JOIN market_bars b USING (bar_id, revision)
                    JOIN visible v ON (v.bar_id, v.revision) = (a.root_id, a.root_revision)
                    CROSS JOIN LATERAL json_each(b.inputs) i
                )
            """
            policies = self._db.execute(
                f"{cte} SELECT policy_json, min(received_at), min(retention_expiry), "
                "min(started_at), bool_or(derived) FROM applied GROUP BY policy_json",
                params,
            ).fetchall()
            deadline = None
            for body, received, existing, started_at, derived in policies:
                permissions = (
                    StoragePermission.NORMALIZED,
                    StoragePermission.ARCHIVE,
                    StoragePermission.EXPORT,
                )
                if derived:
                    permissions += (StoragePermission.DERIVED,)
                deadline = earliest(
                    deadline,
                    authorize(
                        DataUsagePolicy.model_validate_json(body),
                        permissions,
                        received_at=received,
                        existing_expiry=existing,
                        retention_started_at=started_at,
                        now=now,
                        evidence=evidence,
                    ),
                )
            query = f"""
                {cte}
                SELECT {BAR_SELECTION}, b.bar_id, b.source_market_mapping_id,
                       CASE WHEN json_array_length(b.inputs) > 0
                            THEN 'QUANTCORE' ELSE 'EXTERNAL' END AS calculation_origin,
                       r.ingested_at, r.response_id, r.provenance_json,
                       r.policy_id, ?::TIMESTAMPTZ AS expires_at,
                       (SELECT to_json(list(DISTINCT a.policy_json)) FROM applied a
                        WHERE a.bar_id = b.bar_id AND a.revision = b.revision
                       ) AS applicable_policies
                {source}
                ORDER BY b.open_time, b.bar_id
            """
            dependencies = f"""
                {cte}
                SELECT retention_key(['bar', identity_key]) FROM visible
                UNION SELECT retention_key(['response', source_id, first_response_id]) FROM visible
                UNION SELECT retention_key([
                     'response', json_extract_string(i.value, '$.provenance.source_id'),
                     json_extract_string(i.value, '$.provenance.response_id')
                ]) FROM visible v, json_each(v.inputs) i
            """
            self._export(path, query, [*params, deadline], deadline, dependencies, params, policies)
            return count[0]

    def has_archived_response(self, source_id: str, archive_id: str) -> bool:
        with self._lock:
            return (
                self._db.execute(
                    """
                SELECT 1 FROM source_responses
                WHERE source_id = ?
                  AND json_extract_string(response_json, '$.bronze_archive_id') = ?
                LIMIT 1
            """,
                    [source_id, archive_id],
                ).fetchone()
                is not None
            )

    def retain(
        self,
        mode: RetentionMode = RetentionMode.PLAN,
        *,
        options: RetentionOptions | None = None,
        raw: RawArchive | None = None,
    ) -> RetentionReport:
        with self._lock:
            return run_retention(
                self._db,
                mode=RetentionMode(mode),
                options=options or RetentionOptions(),
                clock=self._now,
                transaction=self._transaction,
                raw=raw,
                exports_root=self._managed_exports_root,
            )

    def read_raw(
        self,
        raw: RawArchive,
        archive_id: str,
        *,
        evidence: tuple[ConditionEvidence, ...] = (),
    ) -> tuple[RawReceipt, bytes]:
        """Read a committed Bronze copy under the same lock as deadline changes."""
        with self._lock:
            now = self._now()
            count, deadline = self._db.execute(
                """
                SELECT count(*), min(least(r.expires_at, d.expires_at, s.expires_at))
                FROM source_responses r
                LEFT JOIN effective_retention_deadlines d ON d.retention_key =
                    retention_key(['response', r.source_id, r.response_id])
                LEFT JOIN market_snapshots s USING (source_id, market_key, snapshot_id, revision)
                WHERE json_extract_string(r.response_json, '$.bronze_archive_id') = ?
                """,
                [archive_id],
            ).fetchone()
            if count == 0 or (deadline is not None and deadline <= now):
                raise StoragePolicyError("Архив не связан с действующей доставкой Silver.")
            receipt, body = raw.read(archive_id, evidence=evidence)
            deadline = earliest(deadline, receipt.expires_at)
            if deadline is not None and deadline <= self._now():
                raise StoragePolicyError("Истёк разрешённый срок хранения Bronze.")
            return receipt.model_copy(update={"expires_at": deadline}), body

    def open_existing_for_plan(self) -> None:
        """A diagnostic plan never creates or migrates a database."""
        with self._lock:
            if self._connection is not None:
                return
            try:
                self._connection = duckdb.connect(str(self._path), read_only=True)
                self._db.execute("SET TimeZone = 'UTC'")
                if self._db.execute("SELECT version FROM schema_metadata").fetchone() != (
                    SCHEMA_VERSION,
                ):
                    raise StorageError("Для PLAN требуется существующая база актуальной версии.")
                from quantcore.storage.deadlines import prepare_retention_views

                prepare_retention_views(self._db)
            except (duckdb.Error, StorageError) as error:
                self.close()
                raise StorageError("Не удалось открыть базу для PLAN.") from error

    def get_storage_stats(self) -> StorageStats:
        with self._lock:
            row = self._db.execute("""
                SELECT
                    (SELECT count(*) FROM (
                        SELECT DISTINCT source_id, market_key, snapshot_id FROM market_snapshots
                    )),
                    (SELECT count(*) FROM market_snapshots),
                    (SELECT count(*) FROM market_offer_observations),
                    (SELECT count(*) FROM source_responses)
            """).fetchone()
            assert row is not None
            paths = (self._path, self._path.with_name(f"{self._path.name}.wal"))
            return StorageStats(
                snapshots=row[0],
                revisions=row[1],
                observations=row[2],
                deliveries=row[3],
                size_bytes=sum(path.stat().st_size for path in paths if path.is_file()),
            )

    def export_parquet(
        self,
        path: Path,
        selection: StorageFilter | None = None,
        *,
        evidence: tuple[ConditionEvidence, ...] = (),
    ) -> int:
        with self._lock:
            now = self._now()
            cte, source, params = self._select_offers(selection or StorageFilter())
            count_row = self._db.execute(f"{cte} SELECT count(*) {source}", params).fetchone()
            assert count_row is not None
            count = count_row[0]
            if count == 0:
                return 0
            cte_argument_count = cte.count("?")
            selected = f"""
                {cte}, selected AS (
                    SELECT DISTINCT s.source_id, s.market_key, s.snapshot_id,
                                    s.revision, s.expires_at
                    {source}
                ), applied AS (
                    SELECT s.*, p.policy_json, r.received_at,
                           CAST(json_extract_string(r.provenance_json, '$.retention_started_at')
                               AS TIMESTAMPTZ) AS started_at
                    FROM selected s JOIN source_responses r USING ({_KEY})
                    JOIN data_usage_policies p
                      ON p.source_id = r.source_id AND p.policy_id = r.policy_id
                    WHERE r.status <> 'NO_UPDATE'
                )
            """
            policies = self._db.execute(
                f"""
                {selected}
                SELECT policy_json, CAST(min(received_at) AS VARCHAR),
                       CAST(min(expires_at) AS VARCHAR), min(started_at)
                FROM applied GROUP BY policy_json
            """,
                params,
            ).fetchall()
            authorization_expiry = None
            for policy_json, received, expires, started_at in policies:
                policy = DataUsagePolicy.model_validate_json(policy_json)
                deadline = authorize(
                    policy,
                    (
                        StoragePermission.NORMALIZED,
                        StoragePermission.ARCHIVE,
                        StoragePermission.EXPORT,
                    ),
                    received_at=_INSTANT.validate_python(received),
                    retention_started_at=started_at,
                    now=now,
                    evidence=evidence,
                    existing_expiry=_INSTANT.validate_python(expires) if expires else None,
                )
                authorization_expiry = earliest(authorization_expiry, deadline)
            query = f"""
                {selected}, policy_sets AS (
                    SELECT {_KEY}, to_json(list(DISTINCT policy_json)) AS applicable_policies
                    FROM applied GROUP BY {_KEY}
                )
                SELECT s.source_id, s.source_market_mapping_id, s.market_segment_id,
                       s.snapshot_id, s.revision, s.observed_at, s.published_at, r.received_at,
                       r.ingested_at, s.available_at,
                       least(s.expires_at, ?::TIMESTAMPTZ) AS expires_at,
                       s.completeness, s.content_fingerprint, s.provider_fingerprint,
                       s.normalizer_version, r.response_id, r.provenance_json,
                       r.policy_id, p.policy_json,
                       (SELECT q.applicable_policies FROM policy_sets q
                        WHERE q.source_id = s.source_id AND q.market_key = s.market_key
                          AND q.snapshot_id = s.snapshot_id AND q.revision = s.revision)
                       AS applicable_policies, s.market_json, {_OBSERVATION_SELECTION}
                {source}
            """
            dependencies = f"""
                {selected}
                SELECT retention_key(['snapshot', source_id, market_key, snapshot_id])
                FROM selected
            """
            self._export(
                path,
                query,
                [*params, authorization_expiry, *params[cte_argument_count:]],
                authorization_expiry,
                dependencies,
                params,
                policies,
            )
            return count

    def _export(
        self,
        path: Path,
        query: str,
        params: list,
        deadline: datetime | None,
        dependency_query: str,
        dependency_params: list,
        policies: list,
    ) -> None:
        root = self._managed_exports_root
        if root is not None and path.absolute().parent == root.absolute():
            keys = [
                key for (key,) in self._db.execute(dependency_query, dependency_params).fetchall()
            ]
            manifest = dumps([row[0] for row in policies])
            try:
                publish_export(
                    self._db,
                    root,
                    path,
                    deadline,
                    keys,
                    manifest,
                    lambda stage: self._write_parquet(stage, query, params),
                )
            except (duckdb.Error, OSError) as error:
                raise StorageError("Не удалось создать управляемый экспорт.") from error
        elif deadline is not None:
            raise StoragePolicyError("Экспорт с ограниченным сроком требует управляемого каталога.")
        else:
            self._copy_parquet(path, query, params)

    def get_managed_export(self, filename: str) -> Path:
        with self._lock:
            if self._managed_exports_root is None:
                raise StoragePolicyError("Управляемый каталог не настроен.")
            try:
                return managed_export_path(
                    self._db, self._managed_exports_root, filename, self._now()
                )
            except OSError as error:
                raise StorageError("Управляемый экспорт отсутствует или недоступен.") from error

    def _write_parquet(self, path: Path, query: str, params: list) -> None:
        sql_path = str(path).replace("'", "''")
        self._db.execute(f"COPY ({query}) TO '{sql_path}' (FORMAT PARQUET)", params)

    def _copy_parquet(self, path: Path, query: str, params: list) -> None:
        if path.exists() or path.is_symlink():
            raise StorageError("Файл экспорта уже существует.")
        temporary = None
        try:
            with NamedTemporaryFile(dir=path.parent, suffix=".parquet", delete=False) as file:
                temporary = Path(file.name)
            self._write_parquet(temporary, query, params)
            temporary.chmod(0o600)
            path.hardlink_to(temporary)
        except (duckdb.Error, OSError) as error:
            raise StorageError("Не удалось создать Parquet-экспорт.") from error
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
