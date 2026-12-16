# gecomm usage

The public drivers support typed physical
reference-memory reads, supported scalar writes,
local symbolic catalogs, compiled read plans and
client-managed polling subscriptions.

The current implementation has been developed
against synthetic protocol fixtures and independent
loopback TCP endpoints.

Physical PLC compatibility remains unverified.

## Synchronous usage

    from gecomm import SrtpDriver

    with SrtpDriver("192.168.1.10") as plc:
        result = plc.read("%R100", dtype="INT")

        if result:
            print(result.value)
        else:
            print(result.error)

One request returns a Result.

Multiple requests return a list of Result objects
in the original request order.

    results = plc.read("%R100", "%AI1", "%M5")

## Native asynchronous usage

    from gecomm import AsyncSrtpDriver

    async with AsyncSrtpDriver("192.168.1.10") as plc:
        result = await plc.read("%R100", dtype="INT")

Multiple asyncio tasks may share the same driver
on its owning event loop.

## Typed requests

    from gecomm import TagSpec

    results = plc.read(
        TagSpec("%R100", "REAL"),
        TagSpec("%R200", "INT", 10),
        "%M5",
    )

Supported types:

- BOOL
- WORD
- INT
- UINT
- DWORD
- DINT
- UDINT
- REAL

Word-oriented references default to WORD.

Discrete references default to BOOL.

The driver does not automatically infer application
data types from PLC physical memory.

## Arrays

    result = plc.read("%R100{20}", dtype="REAL")

Equivalent:

    result = plc.read(
        "%R100", dtype="REAL", count=20
    )

The count represents application values rather
than physical memory units.

Twenty REAL values require forty physical words.

Single-element reads return scalar values.

Multi-element reads return immutable tuples.

Logical arrays exceeding one transfer are split
automatically.

Multiword application elements are never split
between physical transfers.

An incomplete logical array returns a failed
Result without a partial or stale value.

## Thread safety

A synchronous driver may be shared by ordinary
Python application threads.

    from concurrent.futures import ThreadPoolExecutor

    with SrtpDriver("192.168.1.10") as plc:
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(
                pool.map(plc.read, addresses)
            )

The driver serializes physical communication
through its exclusive session actor.

## Multiple controllers

    from gecomm import CommunicationRuntime
    from gecomm import SrtpDriver

    with CommunicationRuntime() as runtime:
        with SrtpDriver(
            "192.168.1.10",
            runtime=runtime
        ) as first:
            with SrtpDriver(
                "192.168.1.11",
                runtime=runtime
            ) as second:
                ...

Both controllers can communicate concurrently on
one event-loop thread.

Closing either driver does not close the supplied
runtime or unrelated sessions.

## Connection lifecycle

Network connection and SRTP initialization are lazy.

Constructing or opening a driver does not by itself
verify PLC connectivity.

The first valid physical operation initiates communication.

Starting a managed subscription can also initiate
communication through its background acquisition.

Closing a driver permanently closes its session.

Create a new driver when a closed instance needs
to be replaced.

## Results

Result attributes include:

- tag
- value
- type
- address
- status
- error
- quality
- timestamp
- duration

Result truthiness means operation success.

A successfully acquired False Boolean or zero
register is a successful Result.

Failed items return no value.

The original request label is preserved separately
from its normalized physical reference.

Timestamp is local acquisition completion time.

Duration is elapsed time since batch submission,
including preceding work and queue residence.

## Deadlines and errors

All physical transfers within a read call share
one absolute operation deadline.

Expected per-item communication failures return
failed Result objects.

Invalid individual references do not prevent valid
items in the same batch from being processed.

Invalid driver configuration, closed driver access
and invalid event-loop ownership raise exceptions.

If the synchronous caller's overall waiting
deadline expires before batch completion can be
delivered, OperationDeadlineExceeded may be raised.

The underlying read operations remain bounded by
their original deadline.

An expired synchronous wait does not guarantee that
the complete set of per-item outcomes is available.

## Writing register values

Writes are disabled by default.

Explicitly enable them when constructing a driver.

    from gecomm import SrtpDriver

    with SrtpDriver(
        "192.168.1.10",
        allow_write=True
    ) as plc:
        result = plc.write(
            "%R100", 123, dtype="INT"
        )

        print(result.write_outcome)

The same API is available asynchronously:

    result = await plc.write(
        "%R100", 12.5, dtype="REAL"
    )

The initial implementation permits a single typed
value occupying one or two physical R registers,
or an individual M-memory Boolean.

The returned successful value represents the
encoded requested value, not an acquired readback.

CONFIRMED means the selected protocol profile
accepted the PLC acknowledgment.

REJECTED means a correlated service error was
received. It does not independently prove that
memory remained unchanged.

NOT_ATTEMPTED means write transmission did
not begin.

UNCERTAIN means transmission may have begun
but the operation outcome could not be established.

Do not automatically repeat an uncertain write.

### Native Boolean marker writes

Individual M-memory bits may be written using
the same public write interface.

    result = plc.write("%M5", True, verify=True)

    result = plc.write("%M5", False)

The native write targets one bit without
performing an implicit byte read-modify-write.

Optional verification extracts only the
requested bit from an independent memory read.

Changes to neighboring bits do not cause a
verification mismatch.

Native marker writes have a provisional
one-based wire address range of 1 through 65536.

This is not a guarantee of controller capacity.

Other discrete memory areas and Boolean arrays
remain unsupported for writes.

All existing authorization, ordering and
uncertain-write policies apply.

Physical-controller interoperability and
neighbor preservation remain unverified.
### Independent readback verification

Verification is disabled by default.

Enable it for an individual write:

    result = plc.write(
        "%R100",
        12.5,
        dtype="REAL",
        verify=True,
    )

Alternatively, configure a driver-wide default:

    with SrtpDriver(
        "192.168.1.10",
        allow_write=True,
        verify_writes=True,
    ) as plc:
        result = plc.write("%R100", 123)

An individual call can override the default
using verify=True or verify=False.

The asynchronous driver supports the same options.

Verification performs a separate physical read
after a valid write acknowledgment.

The acquired bytes must exactly match the
encoded write payload.

For REAL values, this avoids comparison against
the original higher-precision Python float.

Exact comparison also distinguishes positive
and negative floating-point zero.

VERIFIED means acknowledgment and matching
readback were both obtained.

A failed verification preserves CONFIRMED as
the write outcome and reports VERIFICATION_FAILED
as the operation status.

The failed Result contains no value.

The write may have succeeded even when its
subsequent verification fails.

Never automatically repeat a write because
verification failed.

An unacknowledged write remains UNCERTAIN.

Automatic verification does not attempt to
resolve an uncertain acknowledgment.

The application may separately read the memory
when investigating an uncertain outcome.

Verification uses the original operation deadline
and holds the logical ordering barrier.

Normal read retry settings apply to verification
reads, but the original write is never retried.

Cancellation during verification preserves the
settled acknowledgment and readback outcome.

Verification establishes memory contents at the
time of acquisition, not permanent retention.

PLC logic and other external clients may still
change the addressed memory.
### Write cancellation

An asynchronous write cancelled before physical
admission does not transmit.

After physical admission, cancellation requests
abandonment if still unsent and waits for its
terminal outcome.

WriteCancelled is a regular gecomm exception
and contains the settled Result in its result attribute.

It deliberately does not inherit from
asyncio.CancelledError.

Asyncio may replace cancellation exceptions
when retrieving a cancelled task's outcome,
losing custom exception attributes.

After physical admission, cancellation is
translated into WriteCancelled after settlement
so the application receives the actual result.

The task completes with an exception rather
than entering the cancelled state.

This exception can also propagate through
asyncio.gather and asyncio.wait_for.

Callers must inspect WriteCancelled.result
rather than assume the write did not execute.

The write retains logical admission until settlement.

This intentionally differs from ordinary immediate
read cancellation.

### Synchronous write deadlines

The original operation deadline controls whether
a write may begin transmission.

The synchronous caller may wait for additional
bounded settlement time to obtain the outcome.

This additional interval is the runtime's configured
close_timeout.

If the runtime cannot deliver completion within
that interval, WritePendingError is raised.

Its pending attribute is a PendingWrite handle.

Call pending.result(timeout=...) to retrieve the
eventual outcome without issuing another write.

A timeout while waiting on that handle does not
cancel the original operation.

Never treat an unresolved completion as a
definitively rejected write.

Use only authorized test controllers and
non-process-critical memory for hardware validation.

Physical write interoperability remains unverified.
## Automatic multi-tag read optimization

Ordinary multi-tag read calls automatically
combine compatible physical memory ranges.

    results = plc.read(
        "%R100",
        "%R101",
        "%R102",
    )

The same applies to the asynchronous driver.

Returned results preserve the original
application request order.

To disable cross-tag merging:

    results = plc.read(
        "%R100",
        "%R101",
        "%R102",
        optimize=False,
    )

Unoptimized execution is useful for diagnostics,
compatibility investigation and benchmarking.

Adjacent, overlapping and duplicate physical
ranges are eligible for default optimization.

Gap merging is disabled unless explicitly requested.

    results = plc.read(
        "%R100",
        "%R102",
        merge_gap_bytes=2,
    )

Optional failure isolation requires an explicit
fallback read budget and eligible PLC status pairs.

See docs/planner.md for the full policy.

A merged physical failure may affect several
logical results. Disable optimization when
individual acquisition outcomes are required.

Single scalar or array reads retain a lightweight
execution path without unnecessary compilation.
## Optimized compiled reads

For repeated acquisition of a stable group
of addresses, compile the group once.

    plan = plc.compile_read(
        "%R100",
        "%R101",
        "%R102",
        "%M1",
        "%M2",
    )

    results = plc.execute(plan)

For an asynchronous driver:

    results = await plc.execute(plan)

Inspect the estimated physical transaction count:

    print(plan.statistics.optimized_transfers)

Adjacent, overlapping and duplicate compatible
ranges can share physical reads.

Optional gap merging:

    plan = plc.compile_read(
        "%R100",
        "%R102",
        merge_gap_bytes=2,
    )

Gap merging is disabled by default.

The plan is immutable and does not contain
acquired values or network state.

Read plans may be reused across compatible
driver instances.

See docs/planner.md for the complete planning
and execution contract.
## Symbolic tag access

Associate an immutable catalog with a driver:

    from gecomm import TagCatalog, SrtpDriver

    catalog = TagCatalog.from_csv("tags.csv")

    with SrtpDriver(
        "192.168.1.10",
        catalog=catalog,
    ) as plc:
        result = plc.read("Tank_Level")

        results = plc.read(
            "Tank_Level",
            "Pump_Running",
            "%R200",
        )

Symbolic names retain their original caller
labels in returned results.

The actual physical reference is available
in Result.address.

Both driver types support symbolic reads,
compiled plans and supported scalar writes.

Catalogs do not bypass write authorization.

Explicit physical addresses remain available.

If a bare address-like name is ambiguous,
use a percent-prefixed physical address or
explicitly resolve the catalog entry.

See docs/catalog.md for resolution rules
and the portable CSV schema.
## Dynamic read coalescing

Independent compatible foreground read requests
may share acquisitions when dynamic coalescing
is explicitly enabled.

    with SrtpDriver(
        "192.168.1.10",
        coalesce_reads=True,
    ) as plc:
        ...

This is distinct from the default optimization of
multiple references within a single read call.

Coalescing does not introduce an intentional
collection delay and does not merge requests
across an intervening foreground write barrier.

It remains disabled by default.

See [coalescing](coalescing.md) for compatibility,
admission limits and performance considerations.

## Managed polling subscriptions

    with SrtpDriver("192.168.1.10") as plc:
        with plc.subscribe(
            "%R100",
            "%M5",
            interval=0.25,
        ) as subscription:
            for updates in subscription:
                for result in updates:
                    print(result.tag, result.value)

For native asyncio applications:

    async with AsyncSrtpDriver("192.168.1.10") as plc:
        async with plc.subscribe(
            "%R100",
            "%M5",
            interval=0.25,
        ) as subscription:
            async for updates in subscription:
                print(updates)

Subscriptions acquire values periodically using
the driver's existing session.

They do not create an additional PLC connection
for each polling group.

Independent groups can have different intervals
and share compatible simultaneously due reads.

By default, initial values and subsequent value
or status changes are delivered.

Use changes_only=False to make every completed
acquisition eligible for delivery, subject to
the configured buffering and overflow policy.

Latest-value and bounded FIFO delivery policies
are available.

Cache inspection is available through:

    snapshots = subscription.snapshot()

Polling scheduler diagnostics are available through:

    diagnostics = plc.polling_diagnostics

See [managed subscriptions](subscriptions.md)
for the complete delivery, lifecycle and cache
contracts.

## Current limitations

- Physical-controller compatibility remains unverified.
- Writes restricted to scalar R-memory values
  and individual M-memory Booleans.
- No extended block or Boolean-array writes.
- No physical output or system-memory writes.
- Symbolic catalog resolution is local, not native
  controller-side symbolic communication.
- Native bit-selector writes are limited to the
  implemented individual M-memory Boolean service.
- No hardware-validated controller capability profiles.
- No request pipelining or multiple outstanding
  wire exchanges on one session.
- No transactional multi-transfer snapshots.

Explicit public logical reads execute in FIFO
admission order.

Each read call retains logical admission until
its batch completes, expires or is cancelled.

Separate public read calls do not interleave
their physical transfers during normal execution.

After cancellation of an active read, its existing
physical exchange may continue draining before
the next operation begins wire communication.

Independent controller sessions remain concurrent.
Managed background polling uses a separate
bounded admission slot and yields between
physical read blocks.

Foreground operations can execute between these
blocks while retaining their original FIFO ordering.

A pending write may therefore change PLC memory
between portions of a background polling acquisition.

The background scheduler does not interrupt
an in-flight SRTP exchange or an admitted write
verification sequence.

A multi-transfer read is not a transactional
single-scan PLC snapshot.

The physical wire address space is not a statement
of actual controller memory capacity.

Use controller-specific memory limits when they
are known.

The initial local payload ceiling is 1024 bytes.