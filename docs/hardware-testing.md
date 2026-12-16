# Physical controller acceptance

Physical hardware acceptance is separate from
synthetic regression testing.

Use only explicitly authorized controllers and
approved reference-memory ranges.

The read-only acceptance utility does not perform
network discovery, memory scanning, writes,
program downloads, firmware management or
controller configuration changes.

Even read operations consume PLC communication
resources. Begin with a small designated memory
range and conservative acquisition settings.

## Read-only acceptance utility

The utility is available from the source checkout.

    python run_hardware_check.py --help

An illustrative configuration:

    python run_hardware_check.py --host 192.168.1.10 --authorized --family "Series 90-30" --read "%R100:INT"

Replace the example endpoint and reference with
authorized values for the controller being tested.

There is no default target endpoint.

The --authorized flag is mandatory.

Reference syntax:

    %REFERENCE:TYPE[:COUNT]

Examples:

    %R100:INT
    %R200:REAL
    %R300:WORD:16
    %M1:BOOL:32

The count is the number of logical elements, not
the number of physical words or bytes.

Repeat --read to select additional explicitly
authorized memory ranges.

All requested definitions are compiled and
validated before network communication.

## Controller identification

Supply the applicable nonconfidential catalog
numbers and firmware versions:

    --family "Series 90-30"
    --cpu MODEL
    --ethernet-module MODEL
    --cpu-firmware VERSION
    --ethernet-firmware VERSION

These identifiers are operator-supplied and
are not independently read from the controller.

## Acquisition configuration

The default maximum local payload is 1024 bytes.

This is not a guarantee of controller capability.

Use --max-payload to explicitly select a smaller
payload limit when testing older hardware.

Other options include:

    --repeat 3
    --connect-timeout 5
    --request-timeout 2
    --operation-timeout 10
    --read-retries 0

Read retries default to zero for acceptance tests
so initial communication failures are visible.

Each operation has a bounded deadline.

The utility limits both the number of explicit
reference definitions and total logical elements.

It does not continuously poll the controller.

## Acquisition comparison

The default acquisition mode uses an immutable
compiled read plan.

Use --compare to additionally acquire the same
references using ordinary optimized and
unoptimized reads.

The three modes execute sequentially.

Differences in acquired values may reflect
normal changes in live PLC memory.

By default, such differences are reported
but do not fail acceptance.

Use --stable only when all selected memory
values are expected to remain constant
throughout the acquisition comparisons.

The comparison is not a transactional
snapshot of PLC memory.

## Expected memory values

Where independently established reference
values are available, supply expected values
using one-based request ordinals.

For a scalar INT:

    --expect "1=123"

For an array of three integers:

    --expect "2=[100,101,102]"

For a Boolean:

    --expect "3=true"

Expected values apply to every selected
acquisition mode and repetition.

Comparison is exact.

For REAL values, use independently established
values that are exactly representable in the
PLC's floating-point representation.

A failed acquisition cannot satisfy an
expected-value check.

Do not modify production PLC memory merely
to establish an expected value.

## Acceptance reports

Use --json to save a report:

    --json acceptance-results.json

The utility refuses to overwrite an existing
report.

Reports omit the target host, physical reference
addresses, acquired values, expected values and
raw exception messages.

They include request ordinals, memory areas,
data types, element counts, acquisition outcomes,
timing and available numerical PLC status codes.

Operator-supplied controller descriptions are
included verbatim. Do not enter customer names,
network addresses or confidential identifiers
in these fields.

Inspect the resulting report before publication.

The utility cannot independently establish
whether an endpoint is physical hardware or a
synthetic implementation.

Consequently, its output does not automatically
assert physical hardware verification.

A successful report is evidence for the specific
tested endpoint, reference definitions and
communication configuration.

It does not establish interoperability with
every controller in the same product family.

Exit codes:

- 0: All requested acceptance checks passed.
- 1: Acquisition or expected-value validation failed.
- 2: Invalid arguments, configuration or local utility error.
- 130: Interrupted by the operator.

## Hardware acceptance sequence

Use a staged, operator-controlled procedure.

1. Confirm authorization and controller identity.
2. Read a single known register.
3. Verify independently known numeric representations.
4. Test designated discrete-memory references.
5. Test contiguous and unaligned read ranges.
6. Increase payload sizes conservatively, where approved.
7. Compare compiled and unoptimized acquisitions.
8. Record observed limits and failure status codes.
9. Repeat using other approved controller models.

Do not assume that an address supported by the
wire encoding exists in a particular controller.

A failed transfer does not alone establish the
controller's maximum supported payload.

Write acceptance, neighbor preservation,
connection interruption and sustained-load
hardware testing require separate approved
procedures.

The initial read-only utility deliberately
does not automate those activities.