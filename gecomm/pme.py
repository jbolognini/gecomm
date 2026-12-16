"""Proficy Machine Edition variable export import.

Initial support targets the observed AllVars.xml
variable database structure.

Import is entirely offline. No PLC connection,
initialization or write operation is performed.
"""

from __future__ import annotations

import csv
import io
import re
import xml.etree.ElementTree as ET

from dataclasses import dataclass
from pathlib import Path

from .catalog import CatalogEntry, TagCatalog
from .exceptions import (
    AddressError,
    ConfigurationError,
    DataTypeError,
)
from .tags import TagSpec


MAX_EXPORT_BYTES = 32 * 1024 * 1024

_CONTROLLER_SOURCE = "ge ip controller"


@dataclass(frozen=True)
class PmeImportIssue:
    """An exported definition that cannot be imported."""

    ordinal: int
    name: str
    address: str
    dtype: str
    message: str


@dataclass(frozen=True)
class PmeImportReport:
    """Immutable import result with explicit diagnostics."""

    catalog: TagCatalog
    issues: tuple[PmeImportIssue, ...]
    variables_seen: int
    source_format: str

    @property
    def imported_count(self):
        return len(self.catalog)

    @property
    def skipped_count(self):
        return len(self.issues)

    @property
    def complete(self):
        return not self.issues

    def require_complete(self):
        """Return the catalog only if no definitions failed."""

        if self.issues:
            first = self.issues[0]

            raise ConfigurationError(
                f"PME import incomplete: "
                f"{self.skipped_count} of "
                f"{self.variables_seen} definitions rejected. "
                f"First issue: {first.name!r}: "
                f"{first.message}. "
                "Use import_pme() to inspect the report."
            )

        return self.catalog


class _SafeTreeBuilder(ET.TreeBuilder):
    """Disallow DTDs and declared XML entities."""

    def doctype(self, name, pubid, system):
        raise ConfigurationError(
            "DTD declarations are not permitted "
            "in PME variable exports"
        )


def _load_xml(path):
    with path.open("rb") as source:
        payload = source.read(
            MAX_EXPORT_BYTES + 1
        )

    if len(payload) > MAX_EXPORT_BYTES:
        raise ConfigurationError(
            "PME export exceeds the 32 MiB import limit"
        )

    try:
        root = ET.fromstring(
            payload,
            parser=ET.XMLParser(
                target=_SafeTreeBuilder()
            ),
        )

    except ET.ParseError as error:
        raise ConfigurationError(
            f"Malformed PME XML: {error}"
        ) from error

    if root.tag != "Variables":
        raise ConfigurationError(
            "Expected a PME Variables XML document"
        )

    if any(
        child.tag != "Variable"
        for child in root
    ):
        raise ConfigurationError(
            "Unexpected element in PME Variables root"
        )

    return root


def _field(node, name):
    """Read one direct field, never a nested variable field."""

    fields = node.findall(name)

    if not fields:
        return ""

    if len(fields) != 1 or len(fields[0]):
        raise ConfigurationError(
            f"Invalid or duplicate XML field {name}"
        )

    return fields[0].text or ""


def _dimension(text, name):
    text = text.strip()

    if (
        not text
        or not text.isascii()
        or not text.isdecimal()
    ):
        raise ConfigurationError(
            f"Invalid {name}: {text!r}"
        )

    try:
        return int(text)

    except ValueError as error:
        raise ConfigurationError(
            f"Invalid {name}"
        ) from error


_ADDRESS_QUALIFIERS = (
    "IOAddressOffset",
    "IOAddressAlias",
    "Input_VTL",
    "Output_VTL",
)


def _check_address_qualifiers(get_field):
    """Reject mapping modifiers not yet interpreted."""

    for name in _ADDRESS_QUALIFIERS:
        if get_field(name).strip():
            raise ConfigurationError(
                f"Unsupported address qualifier: {name}"
            )
def _make_entry(
    *,
    name,
    address,
    dtype,
    description,
    dimension1,
    dimension2,
    data_source,
):
    """Shared physical-definition validation."""

    if not name.strip():
        raise ConfigurationError(
            "Variable has no name"
        )

    if (
        data_source.strip().casefold()
        != _CONTROLLER_SOURCE
    ):
        raise ConfigurationError(
            f"Unsupported or missing data source: "
            f"{data_source!r}"
        )

    if not address.strip():
        raise AddressError(
            "Variable has no physical reference address"
        )

    if not address.strip().startswith("%"):
        raise AddressError(
            "Expected an explicit percent-prefixed "
            "physical reference"
        )

    if not dtype.strip():
        raise DataTypeError(
            "Variable has no declared datatype"
        )

    first = _dimension(
        dimension1,
        "ArrayDimension1",
    )

    second = _dimension(
        dimension2,
        "ArrayDimension2",
    )

    if second != 0:
        raise ConfigurationError(
            "Multidimensional arrays are not "
            "currently supported"
        )

    spec = TagSpec(
        address.strip(),
        dtype.strip(),
        first or 1,
    )

    # Validate the current physical wire address
    # envelope, not installed controller capacity.
    maximum = (
        524288
        if spec.reference.is_discrete
        else 65536
    )

    if spec.last_reference.index > maximum:
        raise AddressError(
            "Variable exceeds the supported "
            "physical address range"
        )

    return (
        CatalogEntry(
            name=name,
            spec=spec,
            description=description,
        ),
        first,
    )


def _validate_element(entry, dimension, parent):
    """Validate an explicit nested array element.

    The export supplies the address. We verify it
    against its parent rather than inventing one.
    """

    if parent is None:
        raise ConfigurationError(
            "Nested element has no supported parent"
        )

    parent_entry, parent_dimension = parent

    if parent_dimension <= 0:
        raise ConfigurationError(
            "Nested element parent is not an array"
        )

    match = re.fullmatch(
        r"([^\[\]]+)\[([0-9]+)\]",
        entry.name,
        flags=re.ASCII,
    )

    if (
        match is None
        or match.group(1).casefold()
        != parent_entry.name.casefold()
    ):
        raise ConfigurationError(
            "Nested array element name does not "
            "match its parent definition"
        )

    index = int(match.group(2))

    if index >= parent_dimension:
        raise ConfigurationError(
            "Nested array element index is out of bounds"
        )

    if (
        dimension != 0
        or entry.spec.count != 1
        or entry.dtype != parent_entry.dtype
    ):
        raise ConfigurationError(
            "Nested element datatype or count "
            "does not match its parent"
        )

    expected = (
        parent_entry.spec.reference.advance(
            index
            * parent_entry.spec.data_type.native_units
        )
    )

    if entry.spec.reference != expected:
        raise ConfigurationError(
            "Nested element address does not "
            "match its parent array layout"
        )


def _import_xml(path):
    root = _load_xml(path)

    entries = []
    issues = []
    seen_names = {}
    ordinal = 0

    # Explicit stack preserves export order without
    # recursive Python traversal.
    pending = [
        (node, False, None)
        for node in reversed(list(root))
    ]

    while pending:
        node, nested, parent = pending.pop()

        ordinal += 1

        # Ambiguous names are structural errors,
        # even when one definition is unsupported.
        name = _field(node, "Name").strip()

        if name:
            key = name.casefold()

            if key in seen_names:
                raise ConfigurationError(
                    f"Duplicate PME variable {name!r}: "
                    f"definitions {seen_names[key]} "
                    f"and {ordinal}"
                )

            seen_names[key] = ordinal

        address = ""
        dtype = ""
        accepted = None

        try:
            address = _field(node, "IOAddress")
            dtype = _field(node, "DataType")

            _check_address_qualifiers(
                lambda field: _field(node, field)
            )
            entry, dimension = _make_entry(
                name=name,
                address=address,
                dtype=dtype,
                description=_field(
                    node, "Description"
                ),
                dimension1=_field(
                    node, "ArrayDimension1"
                ),
                dimension2=_field(
                    node, "ArrayDimension2"
                ),
                data_source=_field(
                    node, "DataSource"
                ),
            )

            if nested:
                _validate_element(
                    entry,
                    dimension,
                    parent,
                )

            elif _csv_element_parent(
                entry.name
            ) is not None:
                raise ConfigurationError(
                    "XML array elements must be "
                    "nested under their parent"
                )

            entries.append(entry)

            accepted = (entry, dimension)

        except (
            AddressError,
            DataTypeError,
            ConfigurationError,
            ValueError,
        ) as error:
            issues.append(
                PmeImportIssue(
                    ordinal=ordinal,
                    name=name,
                    address=address,
                    dtype=dtype,
                    message=str(error),
                )
            )

        for child in reversed(
            node.findall("Variable")
        ):
            pending.append(
                (child, True, accepted)
            )

    return PmeImportReport(
        catalog=TagCatalog(
            entries,
            allow_derived=not issues,
        ),
        issues=tuple(issues),
        variables_seen=ordinal,
        source_format="xml",
    )


_CSV_REQUIRED_FIELDS = frozenset({
    "Name",
    "DataType",
    "Description",
    "ArrayDimension1",
    "ArrayDimension2",
    "DataSource",
    "IOAddress",
})


def _load_csv(path, encoding):
    """Load and structurally validate a flat PME export."""

    with path.open("rb") as source:
        payload = source.read(
            MAX_EXPORT_BYTES + 1
        )

    if len(payload) > MAX_EXPORT_BYTES:
        raise ConfigurationError(
            "PME export exceeds the 32 MiB import limit"
        )

    try:
        text = payload.decode(encoding)

    except UnicodeError as error:
        raise ConfigurationError(
            f"Cannot decode PME CSV using {encoding!r}"
        ) from error

    source = io.StringIO(
        text,
        newline="",
    )

    reader = csv.DictReader(
        source,
        strict=True,
    )

    rows = []
    names = {}

    try:
        fields = reader.fieldnames

        if not fields:
            raise ConfigurationError(
                "PME CSV has no header"
            )

        if len(fields) != len(set(fields)):
            raise ConfigurationError(
                "Duplicate PME CSV header fields"
            )

        missing = (
            _CSV_REQUIRED_FIELDS - set(fields)
        )

        if missing:
            raise ConfigurationError(
                "Missing PME CSV fields: "
                + ", ".join(sorted(missing))
            )

        for row in reader:
            line = reader.line_num

            if (
                None in row
                or any(
                    value is None
                    for value in row.values()
                )
            ):
                raise ConfigurationError(
                    f"Incorrect PME CSV column count "
                    f"at line {line}"
                )

            ordinal = len(rows) + 1

            name = row["Name"].strip()

            if name:
                key = name.casefold()

                if key in names:
                    raise ConfigurationError(
                        f"Duplicate PME variable {name!r}: "
                        f"definitions {names[key]} "
                        f"and {ordinal}"
                    )

                names[key] = ordinal

            rows.append(
                (ordinal, row)
            )

    except csv.Error as error:
        raise ConfigurationError(
            f"Malformed PME CSV near "
            f"line {reader.line_num}: {error}"
        ) from error

    return rows


def _csv_issue(ordinal, row, error):
    return PmeImportIssue(
        ordinal=ordinal,
        name=row["Name"].strip(),
        address=row["IOAddress"],
        dtype=row["DataType"],
        message=str(error),
    )


def _csv_element_parent(name):
    """Recognize a flat, explicitly exported array element."""

    if "[" not in name and "]" not in name:
        return None

    match = re.fullmatch(
        r"([^\[\]]+)\[([0-9]+)\]",
        name,
        flags=re.ASCII,
    )

    if match is None:
        raise ConfigurationError(
            "Unsupported array element name syntax"
        )

    return match.group(1).casefold()


def _import_csv(path, encoding):
    rows = _load_csv(path, encoding)

    accepted = {}
    parents = {}
    elements = {}
    issues = []

    # First pass: validate physical definitions
    # independently of their position in the file.
    for ordinal, row in rows:
        try:
            _check_address_qualifiers(
                lambda field: row.get(field, "")
            )

            entry, dimension = _make_entry(
                name=row["Name"],
                address=row["IOAddress"],
                dtype=row["DataType"],
                description=row["Description"],
                dimension1=row["ArrayDimension1"],
                dimension2=row["ArrayDimension2"],
                data_source=row["DataSource"],
            )

            parent_key = _csv_element_parent(
                entry.name
            )

            accepted[ordinal] = (
                entry,
                dimension,
            )

            if parent_key is None:
                parents[
                    entry.name.casefold()
                ] = (
                    entry,
                    dimension,
                )

            else:
                elements[ordinal] = parent_key

        except (
            AddressError,
            DataTypeError,
            ConfigurationError,
            ValueError,
        ) as error:
            issues.append(
                _csv_issue(
                    ordinal,
                    row,
                    error,
                )
            )

    # Second pass: validate explicit array elements.
    # Their parents need not precede them in the CSV.
    entries = []

    for ordinal, row in rows:
        definition = accepted.get(ordinal)

        if definition is None:
            continue

        entry, dimension = definition

        try:
            if ordinal in elements:
                parent = parents.get(
                    elements[ordinal]
                )

                _validate_element(
                    entry,
                    dimension,
                    parent,
                )

            entries.append(entry)

        except (
            AddressError,
            DataTypeError,
            ConfigurationError,
            ValueError,
        ) as error:
            issues.append(
                _csv_issue(
                    ordinal,
                    row,
                    error,
                )
            )

    issues.sort(
        key=lambda issue: issue.ordinal
    )

    return PmeImportReport(
        catalog=TagCatalog(
            entries,
            allow_derived=not issues,
        ),
        issues=tuple(issues),
        variables_seen=len(rows),
        source_format="csv",
    )
def import_pme(
    path,
    *,
    csv_encoding="utf-8-sig",
):
    """Import PME metadata and report unsupported definitions.

    Structural file errors raise ConfigurationError.
    Unsupported individual definitions are reported
    without guessing their physical representation.

    Inspect report.issues before deliberately using
    a partial catalog.
    """

    path = Path(path)

    suffix = path.suffix.lower()

    if suffix == ".xml":
        return _import_xml(path)

    if suffix == ".csv":
        return _import_csv(
            path,
            csv_encoding,
        )

    raise ConfigurationError(
        "Supported PME import formats: XML and CSV"
    )