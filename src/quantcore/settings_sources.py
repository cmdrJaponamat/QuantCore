"""One precedence order for all environment-aware settings models."""

from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict


class LayeredSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        env_parse_none_str="null",
        extra="ignore",
        hide_input_in_errors=True,
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ):
        explicit = init_settings()
        file_values = explicit.pop("_json_values", {})

        def cli_values():
            return explicit

        def json_values():
            return file_values

        return cli_values, env_settings, dotenv_settings, json_values


def configured[S: LayeredSettings](
    model: type[S],
    values: dict | None = None,
    overrides: dict | None = None,
) -> S:
    """Resolve and validate values in a single settings pass."""
    return model(_json_values=values or {}, **(overrides or {}))
