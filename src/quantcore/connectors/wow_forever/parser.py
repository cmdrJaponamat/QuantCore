"""Parser for one SavedVariables assignment. The input is never executable."""

import re
from typing import Self

from pydantic import ValidationError

from quantcore.connectors.wow_forever.contracts import (
    SAVED_VARIABLE,
    BridgeCode,
    BridgeError,
    Capture,
)
from quantcore.connectors.wow_forever.files import BridgeSettings

_SPACE = re.compile(r"(?:[ \t\r\n]+|--[ \t]*\[[0-9]{1,6}\][ \t]*(?=\r?\n|\Z))*")
_INTEGER = re.compile(r"[0-9]{1,16}(?![0-9])")
_WORD = re.compile(r"[A-Za-z_][A-Za-z_0-9]*")
_DIGIT = re.compile(r"[0-9]{1,3}")
_ESCAPES = {"\\": b"\\", '"': b'"', "n": b"\n", "r": b"\r", "t": b"\t"}


class _Parser:
    def __init__(self, value: str, limits: BridgeSettings) -> None:
        self.value = value
        self.limits = limits
        self.index = 0
        self.nodes = 0

    def _peek(self) -> str:
        self.index = _SPACE.match(self.value, self.index).end()
        return self.value[self.index : self.index + 1]

    def _take(self, literal: str) -> Self:
        self._peek()
        if self.value.startswith(literal, self.index):
            self.index += len(literal)
            return self
        raise self._unexpected()

    def _unexpected(self) -> BridgeError:
        return BridgeError(
            BridgeCode.RETRY_SNAPSHOT
            if self.index == len(self.value)
            else BridgeCode.INVALID_FORMAT
        )

    def _match(self, pattern: re.Pattern) -> str:
        self._peek()
        match = pattern.match(self.value, self.index)
        if match is None:
            raise self._unexpected()
        self.index = match.end()
        return match[0]

    def _string(self) -> str:
        self._take('"')
        data = bytearray()
        while self.index < len(self.value):
            ch = self.value[self.index]
            self.index += 1
            if ch == '"':
                try:
                    return data.decode("utf-8")
                except UnicodeError:
                    raise BridgeError(BridgeCode.INVALID_FORMAT) from None
            if ch == "\\":
                escaped = self.value[self.index : self.index + 1]
                if not escaped:
                    raise self._unexpected()
                if escaped in _ESCAPES:
                    data.extend(_ESCAPES[escaped])
                    self.index += 1
                elif match := _DIGIT.match(self.value, self.index):
                    number = int(match[0])
                    if number > 255:
                        raise self._unexpected()
                    data.append(number)
                    self.index = match.end()
                else:
                    raise self._unexpected()
            elif ord(ch) < 32 or ord(ch) == 127:
                raise self._unexpected()
            else:
                data.extend(ch.encode("utf-8"))
            if len(data) > self.limits.max_string_bytes:
                raise BridgeError(BridgeCode.LIMIT_EXCEEDED)
        raise self._unexpected()

    def _atom(self, depth: int):
        self.nodes += 1
        if self.nodes > self.limits.max_nodes:
            raise BridgeError(BridgeCode.LIMIT_EXCEEDED)
        token = self._peek()
        if token == "{":
            return self._table(depth + 1)
        if token == '"':
            return self._string()
        if token.isascii() and token.isdecimal():
            return int(self._match(_INTEGER))
        if token and (token.isalpha() or token == "_"):
            word = self._match(_WORD)
            if word in ("true", "false"):
                return word == "true"
        raise self._unexpected()

    def _table(self, depth: int):
        if depth > self.limits.max_depth:
            raise BridgeError(BridgeCode.LIMIT_EXCEEDED)
        self._take("{")
        items = {}
        while self._peek() != "}":
            if self._peek() == "[":
                self._take("[")
                key = self._string() if self._peek() == '"' else int(self._match(_INTEGER))
                self._take("]")._take("=")
            else:
                key = len(items) + 1
            if key in items or (items and type(next(iter(items))) is not type(key)):
                raise BridgeError(BridgeCode.INVALID_FORMAT)
            items[key] = self._atom(depth)
            if self._peek() == ",":
                self._take(",")
            elif self._peek() != "}":
                raise self._unexpected()
        self._take("}")
        if items and type(next(iter(items))) is int:
            if set(items) != set(range(1, len(items) + 1)):
                raise BridgeError(BridgeCode.INVALID_FORMAT)
            return [items[i] for i in range(1, len(items) + 1)]
        return items

    def parse(self) -> dict:
        if self._match(_WORD) != SAVED_VARIABLE:
            raise BridgeError(BridgeCode.INVALID_FORMAT)
        result = self._take("=")._table(1)
        if self._peek() or not isinstance(result, dict):
            raise BridgeError(BridgeCode.INVALID_FORMAT)
        return result


def parse_capture(data: bytes, limits: BridgeSettings) -> Capture:
    if len(data) > limits.max_bytes:
        raise BridgeError(BridgeCode.LIMIT_EXCEEDED)
    try:
        decoded = data.decode("utf-8-sig")
    except UnicodeError:
        raise BridgeError(BridgeCode.INVALID_FORMAT) from None
    raw = _Parser(decoded, limits).parse()
    if type(raw.get("schema_version")) is not int or raw["schema_version"] != 1:
        raise BridgeError(BridgeCode.UNSUPPORTED_VERSION)
    if raw.get("complete_record") is not True:
        raise BridgeError(BridgeCode.RETRY_SNAPSHOT)
    if raw.get("bags") == {}:
        raw["bags"] = []
    try:
        return Capture.model_validate(raw)
    except ValidationError:
        raise BridgeError(BridgeCode.INVALID_FORMAT) from None
