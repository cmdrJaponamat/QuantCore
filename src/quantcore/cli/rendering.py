"""Stable JSON envelopes and localized text, with logs on a separate stream."""

import json
from enum import IntEnum
from typing import TextIO

from pydantic import BaseModel

from quantcore.cli.i18n import Translator


class ExitCode(IntEnum):
    OK = 0
    FAILED = 1
    INVALID = 2
    PARTIAL = 3
    POLICY = 4
    INTERRUPTED = 5


class Renderer:
    def __init__(self, encoding: str, translator: Translator, stream: TextIO) -> None:
        self.encoding = encoding
        self.translate = translator
        self.stream = stream

    def emit(
        self,
        command: str,
        status: str,
        result: BaseModel | dict | list | None = None,
        *,
        code: str | None = None,
    ) -> None:
        data = result.model_dump(mode="json") if isinstance(result, BaseModel) else result
        error = {"code": code} if code else None
        if self.encoding == "json":
            line = json.dumps(
                {
                    "schema_version": 1,
                    "command": command,
                    "status": status,
                    "data": data,
                    "error": error,
                },
                ensure_ascii=False,
                allow_nan=False,
            )
            print(line, file=self.stream, flush=True)
            return
        title = (
            self.translate(f"command.{command}")
            if f"command.{command}" in self.translate.messages
            else command
        )
        print(
            self.translate("result.title", command=title, status=self._value(status)),
            file=self.stream,
        )
        if code:
            key = f"error.{code}"
            explanation = (
                self.translate(key)
                if key in self.translate.messages
                else self.translate("error.generic", code=code)
            )
            print(explanation, file=self.stream)
        self._text(data)
        self.stream.flush()

    def _value(self, value: object) -> str:
        if value is None:
            return self.translate("value.unknown")
        if type(value) is bool:
            return self.translate(f"value.{str(value).lower()}")
        for key in (f"status.{value}", f"check.{value}"):
            if key in self.translate.messages:
                return self.translate(key)
        return str(value)

    def _text(self, data: object, indent: int = 0) -> None:
        prefix = " " * indent
        if isinstance(data, dict):
            for key, value in data.items():
                label_key = f"field.{key}"
                label = self.translate(label_key) if label_key in self.translate.messages else key
                if isinstance(value, (dict, list)) and value:
                    print(f"{prefix}{label}", file=self.stream)
                    self._text(value, indent + 2)
                elif not isinstance(value, (dict, list)):
                    print(f"{prefix}{label} — {self._value(value)}", file=self.stream)
        elif isinstance(data, list):
            for value in data:
                if isinstance(value, (dict, list)):
                    self._text(value, indent + 2)
                else:
                    print(f"{prefix}- {self._value(value)}", file=self.stream)
        elif data is not None:
            print(f"{prefix}{self._value(data)}", file=self.stream)
