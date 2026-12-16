"""Parse one-based GE physical reference addresses.

Public reference addresses describe PLC memory, not
SRTP wire offsets or transfer counts.

Controller-specific memory capacity is deliberately
not assumed by this module.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from .exceptions import AddressError


WORD_AREAS = frozenset({
    "R", "AI", "AQ",
})

DISCRETE_AREAS = frozenset({
    "I", "Q", "M", "T", "G",
    "S", "SA", "SB", "SC",
})

SYSTEM_AREAS = frozenset({
    "S", "SA", "SB", "SC",
})

AREAS = WORD_AREAS | DISCRETE_AREAS

_ADDRESS = re.compile(
    r"%?([A-Z]+)([0-9]+)",
    re.ASCII | re.IGNORECASE,
)


@dataclass(frozen=True)
class Reference:
    """Canonical one-based physical reference."""

    area: str
    index: int

    def __post_init__(self):
        if (
            not isinstance(self.area, str)
            or self.area not in AREAS
        ):
            raise AddressError(
                f"Unsupported memory area: {self.area!r}"
            )

        if (
            type(self.index) is not int
            or self.index < 1
        ):
            raise AddressError(
                "Reference index must be a positive integer"
            )

    @property
    def address(self) -> str:
        """Normalized PLC address."""

        return f"%{self.area}{self.index}"

    @property
    def is_discrete(self) -> bool:
        return self.area in DISCRETE_AREAS

    @property
    def is_word(self) -> bool:
        return self.area in WORD_AREAS

    @property
    def is_system(self) -> bool:
        return self.area in SYSTEM_AREAS

    @property
    def default_dtype(self) -> str:
        """Unambiguous raw interpretation.

        A register does not necessarily represent a
        signed integer or floating-point value.
        """

        return "BOOL" if self.is_discrete else "WORD"

    def advance(self, units: int) -> Reference:
        """Advance by native reference units.

        Word areas advance by registers.
        Discrete areas advance by individual bits.
        """

        if type(units) is not int:
            raise AddressError(
                "Reference displacement must be an integer"
            )

        return Reference(
            self.area,
            self.index + units,
        )

    def __str__(self) -> str:
        return self.address


def parse_address(value: str | Reference) -> Reference:
    """Normalize a physical GE memory address.

    Accept an optional percent sign, case-insensitive
    area names and leading zeros.

    Reject partial matches, indirect expressions and
    unsupported addressing syntax.
    """

    if isinstance(value, Reference):
        return value

    if not isinstance(value, str):
        raise AddressError(
            "Address must be a string or Reference"
        )

    match = _ADDRESS.fullmatch(value.strip())

    if match is None:
        raise AddressError(
            f"Invalid PLC reference: {value!r}"
        )

    area, index = match.groups()

    try:
        number = int(index)
    except ValueError as ex:
        raise AddressError(
            f"Invalid reference index: {index!r}"
        ) from ex

    return Reference(
        area.upper(),
        number,
    )