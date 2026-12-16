"""Normalized PLC data type representations.

This module encodes application values and decodes
normalized memory bytes.

It does not define SRTP wire selectors or assume
that unaligned discrete wire payloads are normalized.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from types import MappingProxyType

from .exceptions import DataTypeError


def _positive_count(count):
    if type(count) is not int or count < 1:
        raise DataTypeError(
            "Element count must be a positive integer"
        )

    return count


@dataclass(frozen=True)
class DataType:
    """Immutable normalized memory type."""

    name: str
    format_code: str | None
    minimum: int | None = None
    maximum: int | None = None

    @property
    def is_discrete(self) -> bool:
        return self.format_code is None

    @property
    def byte_size(self) -> int:
        """Scalar byte size before Boolean packing."""

        if self.is_discrete:
            return 1

        return struct.calcsize(
            "<" + self.format_code
        )

    @property
    def native_units(self) -> int:
        """Bits for BOOL, words for numeric types."""

        if self.is_discrete:
            return 1

        return self.byte_size // 2

    def payload_size(self, count=1) -> int:
        count = _positive_count(count)

        if self.is_discrete:
            return (count + 7) // 8

        return count * self.byte_size

    def _validate_value(self, value):
        if self.is_discrete:
            if type(value) is bool:
                return value

            if type(value) is int and value in (0, 1):
                return bool(value)

            raise DataTypeError(
                f"Invalid BOOL value: {value!r}"
            )

        if self.minimum is not None:
            if type(value) is not int:
                raise DataTypeError(
                    f"{self.name} requires an integer"
                )

            if not self.minimum <= value <= self.maximum:
                raise DataTypeError(
                    f"{self.name} value out of range: "
                    f"{value}"
                )

            return value

        if type(value) not in (int, float):
            raise DataTypeError(
                f"{self.name} requires a numeric value"
            )

        return value

    def encode_array(self, values) -> bytes:
        """Encode one or more normalized values."""

        if isinstance(
            values,
            (str, bytes, bytearray, memoryview),
        ):
            raise DataTypeError(
                "Expected an iterable of typed values"
            )

        try:
            values = tuple(values)

        except TypeError as ex:
            raise DataTypeError(
                "Expected an iterable of typed values"
            ) from ex

        count = _positive_count(len(values))

        if self.is_discrete:
            payload = bytearray(
                self.payload_size(count)
            )

            for index, value in enumerate(values):
                if self._validate_value(value):
                    payload[index // 8] |= (
                        1 << (index % 8)
                    )

            return bytes(payload)

        normalized = tuple(
            self._validate_value(value)
            for value in values
        )

        try:
            return struct.pack(
                f"<{count}{self.format_code}",
                *normalized,
            )

        except (
            struct.error,
            OverflowError,
            TypeError,
        ) as ex:
            raise DataTypeError(
                f"Cannot encode {self.name}: {ex}"
            ) from ex

    def decode_array(self, payload, count):
        """Decode normalized memory into a tuple."""

        count = _positive_count(count)

        if not isinstance(
            payload,
            (bytes, bytearray, memoryview),
        ):
            raise DataTypeError(
                "Expected a bytes-like memory payload"
            )

        payload = bytes(payload)

        expected = self.payload_size(count)

        if len(payload) != expected:
            raise DataTypeError(
                f"{self.name}[{count}] requires "
                f"{expected} bytes, got {len(payload)}"
            )

        if self.is_discrete:
            return tuple(
                bool(
                    payload[index // 8]
                    & (1 << (index % 8))
                )
                for index in range(count)
            )

        return struct.unpack(
            f"<{count}{self.format_code}",
            payload,
        )

    def encode(self, value) -> bytes:
        return self.encode_array((value,))

    def decode(self, payload):
        return self.decode_array(payload, 1)[0]


BOOL = DataType("BOOL", None)

WORD = DataType(
    "WORD", "H", 0, 65535
)

UINT = DataType(
    "UINT", "H", 0, 65535
)

INT = DataType(
    "INT", "h", -32768, 32767
)

DWORD = DataType(
    "DWORD", "I", 0, 4294967295
)

UDINT = DataType(
    "UDINT", "I", 0, 4294967295
)

DINT = DataType(
    "DINT", "i", -2147483648, 2147483647
)

REAL = DataType("REAL", "f")


TYPES = MappingProxyType({
    dtype.name: dtype
    for dtype in (
        BOOL, WORD, UINT, INT,
        DWORD, UDINT, DINT, REAL,
    )
})


def get_dtype(name: str) -> DataType:
    """Resolve a registered type by name."""

    if not isinstance(name, str):
        raise DataTypeError(
            "Data type name must be a string"
        )

    try:
        return TYPES[name.strip().upper()]

    except KeyError:
        raise DataTypeError(
            f"Unsupported data type: {name!r}"
        ) from None