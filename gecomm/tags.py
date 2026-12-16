"""Immutable typed physical-memory requests."""

from __future__ import annotations

from dataclasses import dataclass

from .addressing import Reference, parse_address
from .datatypes import DataType, get_dtype
from .exceptions import DataTypeError


@dataclass(frozen=True)
class TagSpec:
    """A physical reference, type and element count.

    Count represents application values, not
    SRTP wire units.

    Controller-specific bounds and maximum transfer
    sizes are validated by the request planner.
    """

    address: str | Reference
    dtype: str | None = None
    count: int = 1

    def __post_init__(self):
        reference = parse_address(self.address)

        if self.dtype is None:
            dtype = get_dtype(
                reference.default_dtype
            )
        else:
            dtype = get_dtype(self.dtype)

        if type(self.count) is not int or self.count < 1:
            raise DataTypeError(
                "Element count must be a positive integer"
            )

        if reference.is_discrete != dtype.is_discrete:
            raise DataTypeError(
                f"{dtype.name} is incompatible with "
                f"{reference.address}"
            )

        object.__setattr__(
            self, "address", reference
        )

        object.__setattr__(
            self, "dtype", dtype.name
        )

    @property
    def reference(self) -> Reference:
        return self.address

    @property
    def data_type(self) -> DataType:
        return get_dtype(self.dtype)

    @property
    def native_units(self) -> int:
        """Number of occupied registers or bits."""

        return (
            self.data_type.native_units
            * self.count
        )

    @property
    def payload_size(self) -> int:
        """Size of the normalized memory payload."""

        return self.data_type.payload_size(
            self.count
        )

    @property
    def first_reference(self) -> Reference:
        return self.reference

    @property
    def last_reference(self) -> Reference:
        return self.reference.advance(
            self.native_units - 1
        )

    @property
    def is_system(self) -> bool:
        return self.reference.is_system

    @property
    def area(self) -> str:
        return self.reference.area

    @property
    def start(self) -> int:
        """Inclusive one-based native address."""

        return self.reference.index

    @property
    def stop(self) -> int:
        """Exclusive native address boundary."""

        return self.start + self.native_units
    def __str__(self) -> str:
        suffix = (
            f"{{{self.count}}}"
            if self.count != 1
            else ""
        )

        return (
            f"{self.reference.address}"
            f"{suffix}:{self.dtype}"
        )