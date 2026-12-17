"""Load selected JSON configuration and expose a reduced effective view."""

from dataclasses import dataclass
from json import loads
from pathlib import Path

from pydantic import TypeAdapter

from quantcore.config import Settings, configured
from quantcore.scheduler.launch import AdapterKind, LaunchConfig, SourceBinding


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


def load_configuration(path: Path | None, overrides: dict) -> Configuration:
    raw = loads(path.read_bytes()) if path else {}
    if not isinstance(raw, dict):
        raise ValueError("CONFIG_OBJECT_REQUIRED")
    raw_settings = raw.pop("settings", {})
    if not isinstance(raw_settings, dict) or set(raw_settings) - Settings.model_fields.keys():
        raise ValueError("INVALID_APPLICATION_SETTINGS")
    adapters = TypeAdapter(dict[AdapterKind, SourceBinding]).validate_python(
        raw.pop("adapters", {})
    )
    if any(key != selection.adapter for key, selection in adapters.items()):
        raise ValueError("ADAPTER_SETTINGS_MISMATCH")
    if set(raw) - LaunchConfig.model_fields.keys():
        raise ValueError("UNKNOWN_CONFIGURATION_FIELD")
    local = dict(raw_settings)
    for name in ("storage_path", "state_path"):
        if name in raw:
            local[name] = raw[name]
    settings = configured(Settings, local, overrides)
    market_path = settings.storage_path or settings.data_dir / "market.duckdb"
    state_path = settings.state_path or settings.data_dir / "scheduler.sqlite3"
    launch = None
    if "scheduler" in raw:
        launch = LaunchConfig.model_validate(
            {
                **raw,
                "storage_path": market_path,
                "state_path": state_path,
                "raw_root": settings.retention_raw_dir or raw.get("raw_root"),
                "exports_root": settings.retention_exports_dir or raw.get("exports_root"),
            }
        )
    elif set(raw) - {"storage_path", "state_path"}:
        raise ValueError("MISSING_SCHEDULER_CONFIGURATION")
    if market_path.resolve() == state_path.resolve():
        raise ValueError("OPERATIONAL_AND_MARKET_PATH_COLLISION")
    return Configuration(settings, launch, market_path, state_path, adapters)
