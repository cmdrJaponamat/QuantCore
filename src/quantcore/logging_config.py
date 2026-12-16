"""Configure console logging for the QuantCore logger hierarchy."""

import logging
import time

from quantcore.config import LogLevel

_HANDLER_NAME = "quantcore.console"


def configure_logging(level: LogLevel) -> None:
    """Set the level and install one UTC console handler for QuantCore."""
    logger = logging.getLogger("quantcore")
    logger.setLevel(level)
    logger.propagate = False

    for handler in logger.handlers:
        if handler.name == _HANDLER_NAME:
            handler.setLevel(level)
            return

    formatter = logging.Formatter(
        "%(asctime)sZ %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    formatter.converter = time.gmtime
    handler = logging.StreamHandler()
    handler.set_name(_HANDLER_NAME)
    handler.setLevel(level)
    handler.setFormatter(formatter)
    logger.addHandler(handler)
