# Symbolic tag catalogs

A TagCatalog is an immutable collection of
symbolic names and typed physical references.

It contains metadata only.

Catalogs are independent of driver sessions,
live PLC values, polling schedules and sockets.

## Programmatic construction

    from gecomm import (
        CatalogEntry,
        TagCatalog,
        TagSpec,
    )

    catalog = TagCatalog([
        CatalogEntry(
            "Tank_Level",
            TagSpec("%R100", "REAL"),
            "Tank level in feet",
        ),
        CatalogEntry(
            "Pump_Running",
            TagSpec("%M20"),
        ),
        CatalogEntry(
            "Alarm_History",
            TagSpec("%R200", "INT", 32),
        ),
    ])

## Name lookup

Names are case-insensitive under the catalog's
lookup policy.

Original spelling and insertion order are preserved.

Leading and trailing whitespace is removed.

Case-insensitive collisions reject the catalog.

CatalogEntry exposes the symbolic name,
description, base address, datatype and count.

Different symbolic names may reference the same
physical address, including different datatype
interpretations of the same acquired memory.

Names beginning with a percent character or
containing braces are reserved from catalog use.

Raw address-like names without a percent character
may be stored.

If a request matches both a catalog name and a
valid bare physical address, the request is rejected
as ambiguous.

Use an explicit percent-prefixed address for
physical access, or catalog.resolve(name) to
explicitly select the symbolic definition.

An explicit percent-prefixed request always uses
physical address resolution.

## Portable CSV format

The gecomm CSV format has two required columns:

    name,address

Optional columns are:

    dtype,count,description

A complete example:

    name,address,dtype,count,description
    Tank_Level,%R100,REAL,1,Tank level
    Pump_Running,%M20,BOOL,1,Pump running
    Alarm_History,%R200,INT,32,Alarm history

Import the file:

    catalog = TagCatalog.from_csv("tags.csv")

The default encoding is UTF-8 with optional BOM.

Quoted descriptions and embedded commas are
supported using the Python standard CSV parser.

Blank dtype selects the memory area's default
datatype. Blank count selects one element.

Malformed rows, unsupported datatype definitions,
duplicate names and invalid addresses reject
the complete import.

Errors identify the affected CSV line where
available.

Header-only files produce an empty catalog.

File access and encoding errors are propagated.

The portable CSV schema is not intended to be
a vendor-specific programming software format.

Dedicated Proficy Machine Edition import adapters
will be implemented using verified export schemas.

No unsupported vendor variable type will be
silently converted into another physical type.

## Proficy Machine Edition XML import

Import an AllVars.xml variable database:

    catalog = TagCatalog.from_pme("AllVars.xml")

The initial adapter targets the observed PME
8.60 Variables/Variable export structure.

A strict import rejects incomplete catalogs.

For explicit diagnostics:

    from gecomm import import_pme

    report = import_pme("AllVars.xml")

    print(report.imported_count)
    print(report.skipped_count)

    for issue in report.issues:
        print(issue.name, issue.message)

    catalog = report.require_complete()

Applications may deliberately choose to use
report.catalog after reviewing unsupported
definitions.

The report distinguishes rejected definitions
from successfully imported physical references.

Duplicate symbolic names reject the entire file,
including collisions involving unsupported entries.

The adapter accepts the GE IP Controller data
source observed in the supported export schema.

Missing or unsupported data sources are rejected.

Addresses must be explicit percent-prefixed
physical references.

Only datatypes represented by gecomm's existing
datatype registry are imported.

No unknown datatype is silently converted.

Zero first and second dimensions represent a
scalar. A positive first dimension with zero
second dimension represents a one-dimensional
array in the supported export structure.

Multidimensional arrays are reported as unsupported
until their physical layout is validated.

Explicit nested array elements are imported as
independently addressable symbolic definitions.

Their datatype, index and physical address must
agree with their parent array.

Missing elements are not synthesized.

An unsupported parent prevents its nested elements
from being imported.

Exported initial values, force settings, retentive
settings and display formats are not applied.

The importer checks the currently supported wire
address envelope, not installed memory capacity.

The XML parser rejects DTD declarations and files
larger than 32 MiB.

Malformed XML and unexpected root structures reject
the complete import.

The adapter does not process PLC logic export files,
discover symbols online or implement symbolic SRTP.

Additional PME versions require separate
format validation.

For offline inspection of an export:

    python run_catalog_check.py AllVars.xml

Use --details to print rejected variable names and
their diagnostic messages.
## Proficy Machine Edition CSV import

The same public import interface accepts the
observed PME 8.60 AllVars.csv export format.

    catalog = TagCatalog.from_pme("AllVars.csv")

For diagnostics:

    report = import_pme("AllVars.csv")

    catalog = report.require_complete()

The CSV adapter requires these case-sensitive
column names:

- Name
- DataType
- Description
- ArrayDimension1
- ArrayDimension2
- DataSource
- IOAddress

Column ordering is not significant.

Additional export metadata columns are permitted.
Initial values, force settings, display formats
and retentive settings are not applied.

Duplicate column names, missing required
columns and incorrect row widths reject the
complete export.

Quoted descriptions, multiline fields and
comma-separated initial values are supported
by the standard CSV parser.

The initial adapter uses UTF-8 with optional BOM.

For a known Windows legacy encoding:

    catalog = TagCatalog.from_pme(
        "AllVars.csv",
        csv_encoding="cp1252",
    )

Encoding detection and silent fallback decoding
are not performed.

Array element definitions appear as separate
CSV rows rather than nested XML variables.

The importer validates all parent definitions
before checking individual array elements.

The parent's row need not precede its elements.

An explicitly exported element must have a
supported parent array, a valid zero-based
index, matching datatype and a matching
physical address.

Missing elements are not synthesized.

Nonempty IOAddressOffset, IOAddressAlias,
Input_VTL and Output_VTL fields are rejected
in the initial implementation because their
address mapping semantics are not established.

This restriction also applies to the XML adapter.

Multiple symbolic definitions may intentionally
share an explicit physical address.

No alias-based or indirect address expression
is converted into an assumed physical address.

The same 32 MiB export size limit, physical
address validation and strict import policy
apply to both formats.

## Comparing export formats

The offline inspection utility can compare
two exports:

    python run_catalog_check.py AllVars.csv --compare AllVars.xml

The comparison checks symbolic names, resolved
physical references, datatypes, element counts
and descriptions.

Insertion order is reported separately.

An incomplete import or differing catalog
definitions produces a nonzero exit status.

Only aggregate counts are printed by default.
Use --details to inspect differing names.
## Using the catalog with a driver

Explicit resolution works immediately:

    spec = catalog.resolve("Tank_Level")
    result = plc.read(spec)

For stable acquisition groups:

    specs = catalog.resolve_many(
        "Tank_Level",
        "Pump_Running",
    )

    plan = plc.compile_read(*specs)

    results = plc.execute(plan)

The catalog does not change acquisition planning,
logical operation ordering or write authorization.

Explicit resolution returns physical TagSpec
objects and produces physical result labels.

For direct symbolic access, associate the catalog
with either public driver:

    with SrtpDriver(
        "192.168.1.10",
        catalog=catalog,
    ) as plc:
        result = plc.read("Tank_Level")

        plan = plc.compile_read(
            "Tank_Level",
            "Pump_Running",
        )

        results = plc.execute(plan)

The asynchronous driver supports the same
constructor option and symbolic names.

The immutable catalog is available through the
driver's read-only catalog property.

Standalone compilation also supports a catalog:

    plan = compile_read(
        "Tank_Level",
        catalog=catalog,
    )

Direct symbolic requests preserve the original
caller spelling in Result.tag.

Result.address identifies the resolved physical
memory reference.

Symbolic and raw physical requests may be mixed
in the same optimized acquisition.

Catalog datatype and count metadata are
authoritative. Explicit conflicting overrides
are rejected rather than silently replacing them.

Symbolic arrays support zero-based element
selection and end-exclusive slicing.

    plc.read("Levels")
    plc.read("Levels[2]")
    plc.read("Levels[2:5]")

The last request reads elements 2, 3 and 4.

Explicitly exported names take precedence over
automatically derived subscripts.

Address calculation uses the datatype's native
memory width. A REAL array beginning at %R100
has its third element at %R104.

The same resolution is available without a driver:

    catalog.resolve("Levels[2]")
    catalog.element("Levels", 2)
    catalog.slice("Levels", 2, 5)

The element and slice methods explicitly derive
physical references from the parent definition.

Derived ranges are rejected when they intersect
an inconsistent explicit child definition.

Negative indices, open-ended slices, strides,
empty slices and multidimensional subscripts
are not supported.

Single-element selections produce scalar values.
Larger selections produce tuples.

A scalar or single-element definition cannot
be distinguished from a one-element array in
the current TagSpec model. Derived subscripts
therefore require a parent count greater than one.

Incomplete PME imports disable derived array
access across their catalog. Explicit accepted
entries remain accessible, but rejected children
are not silently reconstructed from their parents.

An incomplete catalog is not a validated PLC
memory map. Applications must independently
review accepted definitions before use.

Individual array elements can be written when
the existing scalar write implementation supports
their memory area and datatype. Multi-element
writes remain unsupported.

Compiled plans capture resolved physical metadata
at compilation time.

Executing a plan on another driver does not
resolve its symbolic labels again.

Only reuse plans on controllers with compatible
physical memory layouts.

Symbolic writes use the same public authorization,
supported memory areas, datatype validation,
ordering and acknowledgment policies as raw
physical writes.

A catalog does not grant write authorization.

The allow_write option remains required.

Unknown or ambiguous symbolic requests produce
individual invalid-request results without
transmitting those requests.

## Catalog fingerprints and portable persistence

Each immutable catalog has a deterministic
SHA-256 fingerprint:

    revision = catalog.fingerprint

The version-one canonical representation includes
names, physical references, datatypes, counts,
descriptions, insertion order and derived-array
access policy.

Identical catalog definitions produce identical
fingerprints regardless of their source format.

The fingerprint identifies application metadata.
It does not establish PLC program identity,
controller compatibility or data freshness.

To persist a catalog in the portable gecomm CSV
format:

    catalog.to_csv("tags.csv")

    restored = TagCatalog.from_csv("tags.csv")

    assert (
        restored.fingerprint
        == catalog.fingerprint
    )

Export preserves original name spelling,
insertion order, normalized addresses, datatypes,
counts and descriptions.

The destination must not already exist.
Serialization and encoding complete before
the destination is created.

Filesystem write failures can still leave an
incomplete destination file.

Catalogs with derived array access disabled
cannot be exported through this format because
the format cannot preserve that restriction.

CSV output preserves literal metadata. It is not
sanitized for spreadsheet formula evaluation;
treat untrusted exports as data rather than
opening them directly in a spreadsheet.
## Validation and limitations

The catalog validates symbolic name uniqueness
and the supported application TagSpec model.

Catalog entries do not establish actual installed
controller memory capacity.

Physical transfer range validation remains the
responsibility of the existing planner and driver.

Catalogs do not contain access credentials,
write authorization, force permissions, live
values or mutable acquisition buffers.

Catalog definitions are immutable and may be
shared across application threads.

No PLC communication occurs during catalog
construction or CSV import.