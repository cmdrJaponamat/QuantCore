"""Load UTF-8 translation resources with locale and key fallback."""

import json
import re
from importlib.resources import files
from pathlib import Path

_LOCALE = re.compile(r"[A-Za-z]{2,8}(?:[-_][A-Za-z0-9]{2,8})*")
_BASE = "en"


def _resources(name: str, directory: Path | None) -> dict[str, str]:
    if not _LOCALE.fullmatch(name):
        return {}
    name = name.replace("_", "-").lower()
    result = {}
    locations = [files("quantcore.cli").joinpath("locales", name + ".json")]
    if directory is not None:
        locations.append(directory / (name + ".json"))
    for resource in locations:
        try:
            values = json.loads(resource.read_text(encoding="utf-8"))
            if isinstance(values, dict):
                result.update(
                    (key, value) for key, value in values.items() if isinstance(value, str)
                )
        except (ValueError, OSError):
            continue
    return result


class Translator:
    def __init__(self, locale: str, fallback: str = _BASE, directory: Path | None = None) -> None:
        layers = (_BASE, fallback, locale.replace("_", "-").partition("-")[0], locale)
        self.messages = {}
        for name in dict.fromkeys(layers):
            self.messages.update(_resources(name, directory))
        self.locale = (
            locale
            if _resources(locale, directory)
            else (
                locale.replace("_", "-").partition("-")[0]
                if _resources(locale.replace("_", "-").partition("-")[0], directory)
                else fallback
                if _resources(fallback, directory)
                else _BASE
            )
        )

    def __call__(self, key: str, **values: object) -> str:
        template = self.messages.get(key)
        if template is None:
            return f"[{key}]"
        try:
            return template.format_map(values)
        except (KeyError, ValueError, IndexError, AttributeError):
            return f"[{key}]"
