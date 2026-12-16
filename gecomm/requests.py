"""Normalize application-level tag requests."""

from __future__ import annotations

import re

from .addressing import Reference
from .exceptions import AddressError, DataTypeError
from .tags import TagSpec


_ARRAY = re.compile(
    r"([^{}]+)\{([0-9]+)\}",
    re.ASCII,
)


def parse_tag(
    value: str | Reference | TagSpec,
    *,
    dtype: str | None = None,
    count: int | None = None,
) -> TagSpec:
    """Normalize a physical address or typed request.

    Array counts refer to application elements.

    Explicit options cannot silently override an
    existing TagSpec or array-count expression.
    """

    if count is not None and (
        type(count) is not int or count < 1
    ):
        raise DataTypeError(
            "Element count must be a positive integer"
        )

    if isinstance(value, TagSpec):
        if dtype is None and count is None:
            return value

        candidate = TagSpec(
            value.reference,
            value.dtype if dtype is None else dtype,
            value.count if count is None else count,
        )

        if candidate != value:
            raise DataTypeError(
                "Conflicting options for existing TagSpec"
            )

        return value

    if isinstance(value, str):
        value = value.strip()

        if "{" in value or "}" in value:
            match = _ARRAY.fullmatch(value)

            if match is None:
                raise AddressError(
                    f"Invalid array request: {value!r}"
                )

            address, text_count = match.groups()

            try:
                array_count = int(text_count)

            except ValueError as ex:
                raise DataTypeError(
                    "Invalid array element count"
                ) from ex

            if (
                count is not None
                and count != array_count
            ):
                raise DataTypeError(
                    "Conflicting array element counts"
                )

            value = address
            count = array_count

    return TagSpec(
        value,
        dtype,
        1 if count is None else count,
    )