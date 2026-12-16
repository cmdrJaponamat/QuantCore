"""Initialize the QuantCore application."""

import logging
import sys

from pydantic import ValidationError

from quantcore import __version__
from quantcore.config import Settings
from quantcore.logging_config import configure_logging


def main() -> int:
    try:
        settings = Settings()
    except ValidationError as error:
        print("Некорректная конфигурация QuantCore.", file=sys.stderr)
        for issue in error.errors(include_input=False, include_context=False, include_url=False):
            field = "_".join(str(part) for part in issue["loc"]).upper()
            print(f"QUANTCORE_{field} — {issue['msg']}", file=sys.stderr)
        return 2

    configure_logging(settings.log_level)
    logging.getLogger("quantcore.__main__").debug("Конфигурация загружена")
    print(f"QuantCore {__version__} — инициализация выполнена.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
