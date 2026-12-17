"""Load selected JSON configuration and expose a reduced effective view."""

from dataclasses import dataclass
from json import loads
from pathlib import Path

from quantcore.config import Settings
from quantcore.scheduler.launch import AdapterKind, LaunchConfig, LaunchSettings, SourceBinding
from quantcore.settings_sources import configured


@dataclass(frozen=True)
class Configuration:
    settings: Settings
    launch: LaunchConfig | None
    market_path: Path
    state_path: Path
    adapters: dict[AdapterKind, SourceBinding]

    def effective(self) -> dict:
        from quantcore.observability.logging import safe_value

        settings = self.settings
        return {
            "environment": settings.environment,
            "locale": settings.locale,
            "fallback_locale": settings.fallback_locale,
            "timezone": settings.timezone,
            "log_level": settings.log_level,
            "log_format": settings.log_format,
            "file_logging": settings.log_path is not None,
            "log_max_bytes": settings.log_max_bytes,
            "log_backups": settings.log_backups,
            "log_retention_days": settings.log_retention_days,
            "storage_path": safe_value(str(self.market_path)),
            "state_path": safe_value(str(self.state_path)),
            "observation": settings.observation.model_dump(mode="json"),
            "collector_history_size": settings.collector_history_size,
            "postgres_configured": settings.personal_postgres is not None,
            "retention_batch_size": settings.retention_batch_size,
            "backfill_batch_size": settings.backfill_batch_size,
            "backfill_request_budget": settings.backfill_request_budget,
            "adapters": list(sorted(self.adapters)),
            "providers": [
                {
                    "provider": safe_value(name),
                    "rate": budget.rate.model_dump(mode="json"),
                    "endpoints": [
                        {"route": safe_value(endpoint), **rate.model_dump(mode="json")}
                        for endpoint, rate in sorted(budget.endpoints.items())
                    ],
                }
                for name, budget in sorted(self.launch.scheduler.providers.items())
            ]
            if self.launch
            else [],
            "jobs": [
                {
                    "job_id": safe_value(job.job_id),
                    "kind": job.execution.kind,
                    "enabled": job.enabled,
                    "schedule": job.schedule.model_dump(mode="json") if job.schedule else None,
                    "timeout_seconds": job.timeout_seconds,
                    "provider": safe_value(job.provider) if job.provider else None,
                    "request_limit": job.request_limit,
                    "retry": job.retry.model_dump(mode="json"),
                }
                for job in self.launch.scheduler.jobs
            ]
            if self.launch
            else [],
        }


_LEGACY_PATHS = {
    "storage_path": "storage_path",
    "state_path": "state_path",
    "raw_root": "retention_raw_dir",
    "exports_root": "retention_exports_dir",
}


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("DUPLICATE_CONFIGURATION_FIELD")
        result[key] = value
    return result


def load_configuration(path: Path | None, overrides: dict) -> Configuration:
    raw = loads(path.read_bytes(), object_pairs_hook=_unique_object) if path else {}
    if not isinstance(raw, dict):
        raise ValueError("CONFIG_OBJECT_REQUIRED")
    local = raw.pop("settings", {})
    if not isinstance(local, dict) or set(local) - Settings.model_fields.keys():
        raise ValueError("INVALID_APPLICATION_SETTINGS")
    postgres = local.get("personal_postgres")
    if isinstance(postgres, dict) and "dsn" in postgres:
        raise ValueError("POSTGRES_DSN_REQUIRES_SECRET_SOURCE")
    for old, canonical in _LEGACY_PATHS.items():
        if old in raw:
            value = raw.pop(old)
            if canonical in local and local[canonical] != value:
                raise ValueError("CONFLICTING_CONFIGURATION_PATHS")
            local[canonical] = value
    if set(raw) - LaunchSettings.model_fields.keys():
        raise ValueError("UNKNOWN_CONFIGURATION_FIELD")
    settings = configured(Settings, local, overrides)
    options = configured(LaunchSettings, raw)
    if any(key != selection.adapter for key, selection in options.adapters.items()):
        raise ValueError("ADAPTER_SETTINGS_MISMATCH")
    market_path = settings.storage_path or settings.data_dir / "market.duckdb"
    state_path = settings.state_path or settings.data_dir / "scheduler.sqlite3"
    files = [path.resolve() for path in (market_path, state_path, settings.log_path) if path]
    if len(set(files)) != len(files):
        raise ValueError("CONFIGURATION_FILE_PATH_COLLISION")
    if options.scheduler is None:
        if options.bindings or options.checkpoints_root is not None:
            raise ValueError("MISSING_SCHEDULER_CONFIGURATION")
        launch = None
    else:
        launch = LaunchConfig(
            scheduler=options.scheduler,
            storage_path=market_path,
            state_path=state_path,
            raw_root=settings.retention_raw_dir,
            exports_root=settings.retention_exports_dir,
            checkpoints_root=options.checkpoints_root,
            bindings=options.bindings,
        )
    return Configuration(settings, launch, market_path, state_path, options.adapters)
