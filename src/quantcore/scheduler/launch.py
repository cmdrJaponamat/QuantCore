"""User configuration for scheduling and process-local resources."""

from pathlib import Path
from typing import Literal, Self

from pydantic import Field, field_validator, model_validator
from pydantic_settings import SettingsConfigDict

from quantcore.adapters.crypto.config import CCXTSettings
from quantcore.adapters.umbral.config import UmbralSettings
from quantcore.core.models import DomainModel
from quantcore.scheduler.models import RetentionJob, SchedulerSettings
from quantcore.settings_sources import LayeredSettings, configured

AdapterKind = Literal["synthetic", "umbral", "ccxt"]


class SourceBinding(DomainModel):
    adapter: AdapterKind
    umbral: UmbralSettings | None = None
    ccxt: CCXTSettings | None = None

    @model_validator(mode="before")
    @classmethod
    def resolve_source_config(cls, value):
        if isinstance(value, dict):
            value = value.copy()
            kind = value.get("adapter")
            for key, model in (("umbral", UmbralSettings), ("ccxt", CCXTSettings)):
                raw = value.get(key)
                if raw is not None and (key != kind or not isinstance(raw, (dict, model))):
                    raise ValueError("ADAPTER_SETTINGS_MISMATCH")
                if key == kind and not isinstance(raw, model):
                    if raw is not None and set(raw) - model.model_fields.keys():
                        raise ValueError("UNKNOWN_ADAPTER_SETTINGS")
                    value[key] = configured(model, raw)
        return value


class LaunchSettings(LayeredSettings):
    """JSON launch fields with corresponding environment and dotenv overrides."""

    model_config = SettingsConfigDict(env_prefix="QUANTCORE_")

    scheduler: SchedulerSettings | None = None
    checkpoints_root: Path | None = None
    bindings: dict[str, SourceBinding] = Field(default_factory=dict)
    adapters: dict[AdapterKind, SourceBinding] = Field(default_factory=dict)

    @field_validator("checkpoints_root", mode="before")
    @classmethod
    def validate_checkpoint_path(cls, value):
        if isinstance(value, str) and (not value.strip() or "\x00" in value or "://" in value):
            raise ValueError("INVALID_CHECKPOINT_PATH")
        return value


class LaunchConfig(DomainModel):
    scheduler: SchedulerSettings
    state_path: Path
    storage_path: Path
    raw_root: Path | None = None
    exports_root: Path | None = None
    checkpoints_root: Path | None = None
    bindings: dict[str, SourceBinding] = Field(default_factory=dict)

    @model_validator(mode="after")
    def check_paths_and_jobs(self) -> Self:
        if self.state_path.resolve() == self.storage_path.resolve():
            raise ValueError("OPERATIONAL_AND_MARKET_PATH_COLLISION")
        if any(
            job.job_id not in self.bindings
            for job in self.scheduler.jobs
            if job.enabled and not isinstance(job.execution, RetentionJob)
        ):
            raise ValueError("MISSING_SOURCE_BINDING")
        return self
