"""Synthetic identity controls. No real people, publisher addresses or news."""

import importlib
import json
import sqlite3
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from io import BytesIO
from zipfile import ZipFile

import duckdb
import pytest

from quantcore.core.artifacts import file_sha256
from quantcore.research.event_identity import IdentityDecision
from quantcore.research.gdelt_identity import (
    ACTOR_FIELDS,
    COLUMNS,
    attach_evidence,
    observation,
    prepare_evidence,
)

DAY = date(2022, 6, 15)
AT = datetime(2026, 12, 18, 12, tzinfo=UTC)
LATER = AT + timedelta(hours=1)
LAST = LATER + timedelta(hours=1)


@pytest.fixture
def runner(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    monkeypatch.syspath_prepend(".")
    return importlib.import_module("scripts.process_event_archive")


def part(runner, root, delivery, rows, received=AT, digest=None):
    period = delivery.strftime("%Y%m%d")
    name = period + ".export.CSV.zip"
    month = delivery.isoformat()[:7]
    path = root / "events" / month / period / "events.parquet"
    path.parent.mkdir(parents=True)
    policy = runner.PROCESSING_POLICY.usage_policy_id
    with duckdb.connect() as db:
        db.execute("""CREATE TABLE data(source_id UBIGINT,event_day DATE,event_code VARCHAR,
               country1 VARCHAR,country2 VARCHAR)""")
        db.executemany("INSERT INTO data VALUES (?,?,?,?,?)", rows)
        db.execute(
            """COPY (SELECT *,? source_package,? package_sha256,? policy_id,
              'gdelt-daily-58' source_schema,?::TIMESTAMPTZ received_at,
              ?::TIMESTAMPTZ available_at,NULL::TIMESTAMPTZ published_at,false pit_eligible,
              NULL::VARCHAR organization1_kind,NULL::VARCHAR organization2_kind,
              'interaction' category,'reported_event' assertion FROM data) TO ? (FORMAT PARQUET)
        """,
            [
                name,
                digest or sha256(name.encode()).hexdigest(),
                policy,
                received,
                received,
                str(path),
            ],
        )
    receipt = dict(
        name=name,
        month=month,
        parquet_sha256=file_sha256(path),
        policy=policy,
        received_at=received.isoformat(),
    )
    with sqlite3.connect(root / "ingest.sqlite3") as db:
        db.execute("CREATE TABLE IF NOT EXISTS parts (name VARCHAR,month VARCHAR,payload VARCHAR)")
        db.execute("INSERT INTO parts VALUES (?,?,?)", [name, month, json.dumps(receipt)])


def read(out, table, fields):
    with duckdb.connect() as db:
        return db.execute(
            f"SELECT {fields} FROM read_parquet(?) ORDER BY ALL", [str(out / f"{table}.parquet")]
        ).fetchall()


def test_windows_include_late_records_and_move_revisions(tmp_path, runner):
    root = tmp_path / "archive"
    next_day = DAY + timedelta(days=1)
    part(runner, root, DAY, [(1, DAY, "040", "AAA", "BBB"), (2, DAY, "040", "AAA", "BBB")])
    part(runner, root, next_day, [(4, next_day, "043", "AAA", "BBB")])
    part(
        runner,
        root,
        date(2022, 9, 1),
        [(3, DAY, "040", "AAA", "BBB"), (1, next_day, "040", "BBB", "AAA")],
        LATER,
    )

    def snapshot(key, start, end, cutoff):
        out = tmp_path / key
        runner.process(root, out, None, start, end, cutoff_at=cutoff)
        return read(out, "event_members", "source_id,event_day,record_version,event_id,stage_id")

    before = snapshot("early", DAY, DAY, AT)
    assert [r[0] for r in before] == [1, 2]
    all_rows = snapshot("whole", DAY, next_day, LATER)
    first = snapshot("first", DAY, DAY, LATER)
    second = snapshot("second", next_day, next_day, LATER)
    assert all_rows == sorted(first + second)
    assert [r[0] for r in first] == [2, 3]
    assert [r[0] for r in second] == [1, 4]
    assert len(set(r[3] for r in all_rows)) == 4
    assert len(read(tmp_path / "whole", "event_revisions", "record_version")) == 5
    assert snapshot("again", DAY, DAY, AT) == before


def test_simultaneous_versions_are_not_resolved_by_hash(tmp_path, runner):
    root = tmp_path / "archive"
    for i, code in enumerate(("040", "042")):
        part(runner, root, DAY + timedelta(days=i), [(8, DAY, code, "AAA", "BBB")])
    out = tmp_path / "out"
    runner.process(root, out, None, DAY, DAY, cutoff_at=AT)
    assert read(out, "event_members", "event_code,identity_state") == [
        ("040", "CONFLICT"),
        ("042", "CONFLICT"),
    ]


def event(i, code, reverse, width):
    row = [""] * width
    row[0:2] = [str(i), "20220615"]
    for k, c in zip((5, 15), ("BBB", "AAA") if reverse else ("AAA", "BBB"), strict=True):
        row[k : k + 10] = [c + "GOV", c + " UNIT", c, c, "", "", "", "GOV", "BUS", "IGO"]
    row[26] = code
    step = 8 if width == 61 else 7
    for pos in range(35, 35 + step * 3, step):
        geo = ["4", "SYNTHETIC", "XX", "XX01", "A2", "2", "3", "42"]
        if width != 61:
            geo.pop(4)
        row[pos : pos + step] = geo
    row[35 + step * 3] = "20220615120000" if width == 61 else "20220615"
    if width > 57:
        row[-1] = "https://example.invalid/item"
    return row


def packed(feed, rows, at):
    name = feed + ".CSV"
    stream = BytesIO()
    with ZipFile(stream, "w") as z:
        z.writestr(name, "".join("\t".join(r) + "\n" for r in rows))
    body = stream.getvalue()
    return feed, name, sha256(body).hexdigest(), body, at


def fixture(tmp_path, runner, codes, *, offset=80):
    root = tmp_path / "archive"
    evidence = tmp_path / "evidence"
    raw = [event(i, c, i == 2, 58) for i, c in enumerate(codes, 1)]
    daily = packed("daily", raw, AT)
    export = packed("events", [event(i, c, i == 2, 61) for i, c in enumerate(codes, 1)], AT)
    mentions = []
    for i in range(1, len(codes) + 1):
        mentions.append(
            [
                str(i),
                "20220615120000",
                "20220615120000",
                "1",
                "",
                raw[0][-1],
                "4",
                *(["60", "20"] if i == 2 else ["20", "60"]),
                str(offset if i == 2 else 80),
                "1",
                "100",
                "",
                "",
                "",
                "",
            ]
        )
    part(runner, root, DAY, [(int(r[0]), DAY, r[26], r[7], r[17]) for r in raw], digest=daily[2])
    with duckdb.connect() as db:
        digest = prepare_evidence(
            db, evidence, [daily, export, packed("mentions", mentions, LATER)]
        )
    return dict(identity_path=evidence, identity_sha256=digest)


@pytest.mark.parametrize(
    ("codes", "offset", "groups"),
    [
        (("057", "057"), 80, 1),
        (("042", "043"), 80, 1),
        (("173", "173"), 80, 2),
        (("040", "040"), 85, 2),
        (("040", "040", "040"), 80, 3),
    ],
)
def test_local_action_not_day_or_parties(tmp_path, runner, codes, offset, groups):
    kw = fixture(tmp_path, runner, codes, offset=offset)
    out = tmp_path / "out"
    runner.process(tmp_path / "archive", out, None, DAY, DAY, cutoff_at=LATER, **kw)
    members = read(out, "event_members", "event_id,incident_id,stage_id,actor1_id,membership_at")
    assert len(members) == len(codes)
    assert len({m[0] for m in members}) == groups
    assert len(read(out, "event_profiles", "event_id")) == groups
    assert all(m[1] != m[2] and m[3] is None for m in members)
    if groups == 1:
        assert all(m[4] == LATER for m in members)
    assert len(read(out, "identity_mentions", "mention_id")) == len(codes)
    assert len(read(out, "identity_observations", "actor1_name")) == 2 * len(codes)


def test_asof_retraction_and_independent_axes(tmp_path, runner):
    kw = fixture(tmp_path, runner, ("046", "046"))

    def snapshot(name, at, **opts):
        out = tmp_path / name
        runner.process(tmp_path / "archive", out, None, DAY, DAY, cutoff_at=at, **kw, **opts)
        return out

    early = snapshot("early", AT)
    assert not read(early, "identity_mentions", "mention_id")
    assert len(read(early, "event_profiles", "event_id")) == 2
    merged = snapshot("merged", LATER)
    assert len(read(merged, "event_profiles", "event_id")) == 1
    versions = read(merged, "event_members", "record_version")
    doc = read(merged, "identity_mentions", "document_id")[0][0]
    rows = [
        IdentityDecision(
            record_version=v[0],
            revision=1,
            evidence="a" * 64,
            known_at=LAST,
            incident="case-1",
            stage=f"stage-{i}",
            relation=relation,
            document_id=doc,
            publication="REPUBLICATION",
            actor1_id="org-1",
            reject_anchor=True,
        )
        for i, (v, relation) in enumerate(
            zip(versions, ("NEW_INCIDENT", "DEVELOPMENT"), strict=True)
        )
    ]
    rows.append(
        IdentityDecision(
            record_version=versions[0][0],
            revision=2,
            evidence="b" * 64,
            known_at=LAST + timedelta(hours=1),
            reject_anchor=True,
            incident="case-2",
            stage="first",
            relation="NEW_INCIDENT",
            publication="INDEPENDENT",
            document_id=doc,
        )
    )
    path = tmp_path / "decisions"
    path.write_text("\n".join(d.model_dump_json() for d in rows))
    path.chmod(0o600)
    opts = dict(decisions_path=path, decisions_sha256=file_sha256(path))
    replay = snapshot("replay", LATER, **opts)
    assert read(replay, "event_members", "membership_version") == read(
        merged, "event_members", "membership_version"
    )
    changed = snapshot("changed", LAST, **opts)
    assert len(read(changed, "event_profiles", "event_id")) == 2
    ids = read(changed, "event_members", "incident_id,stage_id,publication_relation,actor1_id")
    assert ids[0][0] == ids[1][0] and ids[0][1] != ids[1][1]
    assert ids[0][2:] == ("REPUBLICATION", "org-1")
    corrected = snapshot("corrected", LAST + timedelta(hours=1), **opts)
    assert len(read(corrected, "identity_decisions", "revision")) == 3
    assert len(set(read(corrected, "event_members", "incident_id"))) == 2
    assert ("INDEPENDENT",) in read(corrected, "identity_documents", "publication_relation")


def test_evidence_integrity_and_projection(tmp_path, runner):
    for feed, n in [("monthly", 57), ("daily", 58), ("events", 61)]:
        row = event(7, "057", False, n)
        obs = dict(zip(COLUMNS["observations"][4:], observation(row, feed), strict=True))
        assert [obs["actor1_" + k] for k in ACTOR_FIELDS] == row[5:15]
        assert obs["actor1_geo_feature"] == obs["action_geo_feature"] == "42"
        assert obs["actor1_geo_adm2"] == ("A2" if n == 61 else "")
        assert "https:" not in str(obs)
    kw = fixture(tmp_path, runner, ("040", "040"))
    path = kw["identity_path"]
    (path / "positions.parquet").write_bytes(b"corrupted")
    with duckdb.connect() as db, pytest.raises(ValueError, match="EVIDENCE_INTEGRITY"):
        attach_evidence(db, path, kw["identity_sha256"], LAST)


def test_receipts_and_period_fail_closed(tmp_path, runner):
    pilot = importlib.import_module("scripts.prepare_event_identity")
    with pytest.raises(ValueError, match="PILOT_WINDOW"):
        next(pilot.packages(tmp_path / "absent", DAY, date(2023, 1, 1)))
    row = event(7, "057", False, 58)
    row[1] = "20230101"
    with pytest.raises(ValueError, match="EVENT_PERIOD"):
        observation(row, "daily")
    good = packed("daily", [event(1, "040", False, 58)], AT)
    with duckdb.connect() as db:
        with pytest.raises(ValueError, match="PACKAGE_INTEGRITY"):
            prepare_evidence(db, tmp_path / "bad", [(*good[:2], "0" * 64, *good[3:])])
        assert not (tmp_path / "bad").exists()
        digest = prepare_evidence(db, tmp_path / "only", [good])
        attach_evidence(db, tmp_path / "only", digest, AT)
        assert db.execute("SELECT count(*) FROM positions").fetchone() == (0,)
    with sqlite3.connect(":memory:") as ledger:
        ledger.execute("CREATE TABLE parts(month VARCHAR,name VARCHAR,payload VARCHAR)")
        for month, name in [("2010-01", "201001.zip"), ("2022-06", "20220615.export.CSV.zip")]:
            payload = dict(
                month=month,
                name=name,
                policy=runner.PROCESSING_POLICY.usage_policy_id,
                sha256="1" * 64,
                wire_bytes=1000,
            )
            ledger.execute("INSERT INTO parts VALUES (?, ?, ?)", [month, name, json.dumps(payload)])
        month = date(2010, 1, 1)
        assert pilot.archive_rows(ledger, month, month)[0][:2] == ("monthly", "201001.csv")
        assert pilot.archive_rows(ledger, DAY, DAY)[0][:2] == ("daily", "20220615.export.CSV")


def test_review_requires_version_time_and_document(tmp_path, runner):
    kw = fixture(tmp_path, runner, ("057", "057"))
    out = tmp_path / "initial"
    runner.process(tmp_path / "archive", out, None, DAY, DAY, cutoff_at=LAST, **kw)
    record = read(out, "event_members", "record_version")[0][0]
    doc = read(out, "identity_documents", "document_id")[0][0]
    item = dict(record_version=record, known_at=LAST, evidence="a" * 64, revision=1)
    with pytest.raises(ValueError, match="INCOMPLETE"):
        IdentityDecision(**item, incident="episode")
    for n, (change, reason) in enumerate(
        [
            (dict(revision=2), "SEQUENCE"),
            (dict(known_at=AT - timedelta(seconds=1)), "SEQUENCE"),
            (
                dict(
                    document_id="f" * 64,
                    publication="INDEPENDENT",
                    incident="i",
                    stage="s",
                    relation="SAME_STAGE",
                ),
                "UNVERIFIED",
            ),
        ]
    ):
        path = tmp_path / "decisions"
        path.write_text(IdentityDecision(**(item | change)).model_dump_json())
        path.chmod(0o600)
        target = tmp_path / f"invalid-{n}"
        with pytest.raises(ValueError, match=reason):
            runner.process(
                tmp_path / "archive",
                target,
                None,
                DAY,
                DAY,
                cutoff_at=LAST,
                **kw,
                decisions_path=path,
                decisions_sha256=file_sha256(path),
            )
        assert not target.exists()
    assert doc != "f" * 64
