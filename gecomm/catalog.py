"""Immutable application tag catalogs.

A catalog maps symbolic application names to
typed physical memory references.

Catalogs contain metadata, not acquired values,
network connections or controller state.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from .exceptions import (
    AddressError,
    ConfigurationError,
    DataTypeError,
)

from .tags import TagSpec


_ARRAY_REQUEST = re.compile(
    r"([^\[\]]+)\[([0-9]+)(?::([0-9]+))?\]",
    flags=re.ASCII,
)


def _array_request(name):
    """Parse a one-dimensional symbolic subscript."""

    match = _ARRAY_REQUEST.fullmatch(name)

    if match is None:
        return None

    try:
        start = int(match.group(2))

        stop = (
            int(match.group(3))
            if match.group(3) is not None
            else None
        )

    except ValueError:
        raise AddressError(
            "Array subscript is too large"
        ) from None

    return match.group(1), start, stop
def _validate_catalog(catalog):
    if (
        catalog is not None
        and not isinstance(catalog, TagCatalog)
    ):
        raise ConfigurationError(
            "catalog must be a TagCatalog or None"
        )

    return catalog
def _normalize_name(name):
    if not isinstance(name, str):
        raise ConfigurationError(
            "Catalog name must be a string"
        )

    name = name.strip()

    if not name:
        raise ConfigurationError(
            "Catalog name cannot be empty"
        )

    if (
        name.startswith("%")
        or any(
            character in name
            for character in "{}\r\n\0"
        )
    ):
        raise ConfigurationError(
            f"Invalid catalog name: {name!r}"
        )

    return name


@dataclass(frozen=True)
class CatalogEntry:
    """One immutable symbolic variable definition."""

    name: str
    spec: TagSpec
    description: str = ""

    def __post_init__(self):
        object.__setattr__(
            self,
            "name",
            _normalize_name(self.name),
        )

        if not isinstance(self.spec, TagSpec):
            raise ConfigurationError(
                "Catalog entry requires a TagSpec"
            )

        if not isinstance(self.description, str):
            raise ConfigurationError(
                "Catalog description must be a string"
            )

    @property
    def address(self):
        return str(self.spec.reference)

    @property
    def dtype(self):
        return self.spec.dtype

    @property
    def count(self):
        return self.spec.count


@dataclass(
    frozen=True,
    init=False,
    eq=False,
    repr=False,
)
class TagCatalog(Mapping):
    """Read-only case-insensitive symbolic tag mapping.

    Original spelling and insertion order are
    preserved for display and enumeration.

    Case-insensitive name collisions are rejected.

    Different names may intentionally reference
    the same physical memory.

    The catalog makes no assumptions about a
    controller's installed memory capacity.
    """

    entries: tuple[CatalogEntry, ...]
    allow_derived: bool
    _by_name: Mapping[str, CatalogEntry]
    _array_children: Mapping
    _fingerprint: str

    def __init__(
        self,
        entries=(),
        *,
        allow_derived=True,
    ):
        if type(allow_derived) is not bool:
            raise ConfigurationError(
                "allow_derived must be a Boolean"
            )

        index = {}
        ordered = []
        children = {}

        for entry in entries:
            if not isinstance(entry, CatalogEntry):
                raise ConfigurationError(
                    "Expected CatalogEntry objects"
                )

            key = entry.name.casefold()

            if key in index:
                raise ConfigurationError(
                    "Duplicate catalog name: "
                    f"{entry.name!r} conflicts with "
                    f"{index[key].name!r}"
                )

            index[key] = entry
            ordered.append(entry)
            # Index explicit child definitions so
            # derived requests can check for conflicts
            # without scanning the whole catalog.
            try:
                parsed = _array_request(entry.name)
            except AddressError:
                parsed = None

            if parsed is not None:
                parent, offset, stop = parsed

                if stop is None:
                    children.setdefault(
                        parent.strip().casefold(),
                        [],
                    ).append((offset, entry))

        object.__setattr__(
            self,
            "entries",
            tuple(ordered),
        )

        object.__setattr__(
            self,
            "_by_name",
            MappingProxyType(index),
        )

        object.__setattr__(
            self,
            "allow_derived",
            allow_derived,
        )

        object.__setattr__(
            self,
            "_array_children",
            MappingProxyType({
                key: tuple(values)
                for key, values in children.items()
            }),
        )

        # Versioned canonical representation.
        # Names, descriptions, insertion order and
        # derivation policy are all significant.
        canonical = json.dumps(
            [
                "gecomm-catalog-v1",
                allow_derived,
                [
                    [
                        entry.name,
                        entry.address,
                        entry.dtype,
                        entry.count,
                        entry.description,
                    ]
                    for entry in ordered
                ],
            ],
            ensure_ascii=True,
            separators=(",", ":"),
        )

        object.__setattr__(
            self,
            "_fingerprint",
            hashlib.sha256(
                canonical.encode("ascii")
            ).hexdigest(),
        )

    @property
    def fingerprint(self):
        """Stable SHA-256 identifier of catalog metadata."""

        return self._fingerprint

    def _derive(
        self,
        parent,
        start,
        stop,
    ):
        if not self.allow_derived:
            raise AddressError(
                "Derived array access is disabled "
                "for this catalog"
            )

        if parent.count <= 1:
            raise AddressError(
                f"{parent.name!r} is not a "
                "multi-element array"
            )

        if (
            type(start) is not int
            or type(stop) is not int
            or not 0 <= start < stop <= parent.count
        ):
            raise AddressError(
                f"Invalid array range for "
                f"{parent.name!r}: "
                f"{start!r}:{stop!r}; "
                f"element count is {parent.count}"
            )

        width = parent.spec.data_type.native_units

        # An explicit child may be independently
        # mapped in a manually constructed catalog.
        # Never silently derive through a conflict.
        for index, child in self._array_children.get(
            parent.name.casefold(),
            (),
        ):
            if not start <= index < stop:
                continue

            expected = TagSpec(
                parent.spec.reference.advance(
                    index * width
                ),
                parent.dtype,
            )

            if child.spec != expected:
                raise AddressError(
                    "Derived array range conflicts "
                    f"with explicit entry "
                    f"{child.name!r}"
                )

        return TagSpec(
            parent.spec.reference.advance(
                start * width
            ),
            parent.dtype,
            stop - start,
        )

    def element(self, name, index):
        """Explicitly derive one zero-based element."""

        if type(index) is not int:
            raise AddressError(
                "Array index must be an integer"
            )

        try:
            parent = self[name]
        except KeyError:
            raise AddressError(
                f"Unknown array: {name!r}"
            ) from None

        return self._derive(
            parent,
            index,
            index + 1,
        )

    def slice(self, name, start, stop):
        """Derive an end-exclusive array range."""

        try:
            parent = self[name]
        except KeyError:
            raise AddressError(
                f"Unknown array: {name!r}"
            ) from None

        return self._derive(
            parent,
            start,
            stop,
        )

    def _resolve_if_known(self, name):
        """Resolve an exact name or derived subscript.

        Return None for an unknown symbolic name.
        Invalid known array ranges raise AddressError.
        """

        if not isinstance(name, str):
            return None

        exact = self.get(name)

        if exact is not None:
            return exact.spec

        parsed = _array_request(
            name.strip()
        )

        if parsed is None:
            return None

        parent_name, start, stop = parsed

        parent = self.get(parent_name)

        if parent is None:
            return None

        if stop is None:
            stop = start + 1

        return self._derive(
            parent,
            start,
            stop,
        )
    def __len__(self):
        return len(self.entries)

    def __iter__(self):
        return (
            entry.name
            for entry in self.entries
        )

    def __getitem__(self, name):
        if not isinstance(name, str):
            raise KeyError(name)

        return self._by_name[
            name.strip().casefold()
        ]

    def __repr__(self):
        return (
            f"TagCatalog(entries={len(self)})"
        )

    def resolve(self, name):
        """Resolve a symbolic name or array subscript.

        Explicit catalog entries take precedence
        over derived array requests.
        """

        spec = self._resolve_if_known(name)

        if spec is None:
            raise AddressError(
                f"Unknown catalog tag: {name!r}"
            )

        return spec

    def resolve_many(self, *names):
        """Resolve names in original caller order."""

        return tuple(
            self.resolve(name)
            for name in names
        )

    def names_for(self, address):
        """Find symbols with the specified base address.

        This matches starting addresses, not every
        physical location occupied by an array.
        """

        from .addressing import parse_address

        reference = parse_address(address)

        return tuple(
            entry.name
            for entry in self.entries
            if entry.spec.reference == reference
        )

    @classmethod
    def from_pme(
        cls,
        path,
        *,
        csv_encoding="utf-8-sig",
    ):
        """Load a complete PME variable export.

        Use import_pme() to inspect unsupported
        definitions or deliberately use a partial catalog.
        """

        from .pme import import_pme

        report = import_pme(
            path,
            csv_encoding=csv_encoding,
        )

        return report.require_complete()
    def to_csv(
        self,
        path,
        *,
        encoding="utf-8",
    ):
        """Export a portable catalog without overwriting.

        The portable CSV format does not carry
        restricted derivation policy. Such catalogs
        must not be exported with weaker semantics.
        """

        if not self.allow_derived:
            raise ConfigurationError(
                "Cannot export a catalog with "
                "derived array access disabled; "
                "the portable CSV format cannot "
                "preserve that restriction"
            )

        output = io.StringIO(newline="")

        writer = csv.writer(
            output,
            lineterminator="\r\n",
        )

        writer.writerow([
            "name",
            "address",
            "dtype",
            "count",
            "description",
        ])

        for entry in self.entries:
            writer.writerow([
                entry.name,
                entry.address,
                entry.dtype,
                entry.count,
                entry.description,
            ])

        # Finish serialization and encoding before
        # creating the destination.
        data = output.getvalue().encode(
            encoding
        )

        with open(path, "xb") as destination:
            destination.write(data)

    @classmethod
    def from_csv(
        cls,
        path,
        *,
        encoding="utf-8-sig",
    ):
        """Import the documented gecomm CSV format.

        Required columns:
            name, address

        Optional columns:
            dtype, count, description

        Blank dtype uses the memory area's default.
        Blank count defaults to one.

        This is not a vendor-specific export parser.

        Malformed rows and duplicate symbolic names
        reject the entire import.
        """

        required = {"name", "address"}

        allowed = required | {
            "dtype",
            "count",
            "description",
        }

        entries = []
        seen = {}

        with open(
            path,
            "r",
            encoding=encoding,
            newline="",
        ) as source:
            reader = csv.DictReader(
                source,
                strict=True,
            )

            try:
                fields = reader.fieldnames

                if not fields:
                    raise ConfigurationError(
                        "Catalog CSV has no header"
                    )

                if (
                    len(fields) != len(set(fields))
                    or not required.issubset(fields)
                    or not set(fields).issubset(allowed)
                ):
                    raise ConfigurationError(
                        "Invalid catalog CSV header; "
                        "expected name,address and "
                        "optional dtype,count,description"
                    )

                for row in reader:
                    try:
                        if (
                            None in row
                            or any(
                                value is None
                                for value in row.values()
                            )
                        ):
                            raise ConfigurationError(
                                "Incorrect column count"
                            )

                        count_text = row.get(
                            "count", ""
                        ).strip()

                        if count_text:
                            if (
                                not count_text.isascii()
                                or not count_text.isdecimal()
                            ):
                                raise ConfigurationError(
                                    "Count must be a "
                                    "positive integer"
                                )

                            count = int(count_text)

                        else:
                            count = 1

                        dtype = (
                            row.get("dtype", "").strip()
                            or None
                        )

                        spec = TagSpec(
                            row["address"].strip(),
                            dtype,
                            count,
                        )

                        entry = CatalogEntry(
                            name=row["name"],
                            spec=spec,
                            description=row.get(
                                "description", ""
                            ),
                        )

                        key = entry.name.casefold()

                        if key in seen:
                            raise ConfigurationError(
                                "Duplicate catalog name "
                                f"{entry.name!r}; "
                                "first defined at line "
                                f"{seen[key]}"
                            )

                        seen[key] = reader.line_num

                        entries.append(entry)

                    except (
                        AddressError,
                        ConfigurationError,
                        DataTypeError,
                        ValueError,
                    ) as error:
                        raise ConfigurationError(
                            f"Catalog CSV line "
                            f"{reader.line_num}: {error}"
                        ) from error

            except csv.Error as error:
                raise ConfigurationError(
                    f"Malformed catalog CSV near "
                    f"line {reader.line_num}: {error}"
                ) from error

        return cls(entries)