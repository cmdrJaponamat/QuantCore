"""Configuration for a single documented Umbral auction house."""

from typing import Annotated, Literal

from pydantic import Field, HttpUrl, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from quantcore.core.models import Label

SOURCE_ID = "umbral"
DOCUMENTATION = "https://umbralmarket.com/forever/developers"
ATTRIBUTION = "Data by Umbral Market"
ATTRIBUTION_URL = "https://umbralmarket.com/forever"


class UmbralSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="QUANTCORE_UMBRAL_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
        frozen=True,
    )

    base_url: HttpUrl = HttpUrl("https://umbralmarket.com/api/forever/v1/")
    region: Literal["eu", "us"] = "eu"
    house_id: Annotated[int, Field(gt=0)] = 111
    source_set: Literal["A", "B", "C", "D", "E"] = "B"
    faction: Literal["alliance", "horde", "neutral"] = "alliance"
    ruleset: Literal["normal", "pvp", "rp", "rppvp"] = "normal"
    connect_timeout: Annotated[float, Field(gt=0, allow_inf_nan=False)] = 8.0
    read_timeout: Annotated[float, Field(gt=0, allow_inf_nan=False)] = 20.0
    history_request_interval_seconds: Annotated[int, Field(ge=1)] = 3600
    user_agent: Label = "QuantCore/0.1 (Umbral Market integration)"

    @field_validator("base_url")
    @classmethod
    def validate_base_url(cls, value: HttpUrl) -> HttpUrl:
        if value.scheme != "https" or any(
            part is not None
            for part in (value.username, value.password, value.query, value.fragment)
        ):
            raise ValueError("base_url требует HTTPS и адрес без параметров и учётных данных")
        return value

    @field_validator("user_agent")
    @classmethod
    def validate_user_agent(cls, value: str) -> str:
        if not value.isascii() or not value.isprintable():
            raise ValueError("User-Agent должен содержать только печатные ASCII-символы")
        return value
