"""Initialize the QuantCore application."""

import logging
import sys


def main() -> int:
    from pydantic import ValidationError
    from pydantic_settings import SettingsError

    from quantcore import __version__
    from quantcore.config import Settings
    from quantcore.logging_config import configure_logging

    try:
        settings = Settings()
    except (ValidationError, SettingsError) as error:
        print("Некорректная конфигурация QuantCore.", file=sys.stderr)
        if isinstance(error, ValidationError):
            for issue in error.errors(
                include_input=False, include_context=False, include_url=False
            ):
                field = issue["loc"][0] if issue["loc"] else None
                if field in Settings.model_fields:
                    print(f"QUANTCORE_{field.upper()} — {issue['type']}", file=sys.stderr)
        return 2

    configure_logging(settings.log_level)
    logging.getLogger("quantcore.__main__").debug("Конфигурация загружена")
    print(f"QuantCore {__version__} — инициализация выполнена.")
    return 0


if __name__ == "__main__":
    if len(sys.argv) > 1:
        from quantcore.cli import entrypoint

        raise SystemExit(entrypoint())
    raise SystemExit(main())
