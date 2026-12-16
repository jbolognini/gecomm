# Dynamic cross-caller read coalescing

## Objective

Allow compatible independent read operations
already waiting in the same session ordering
segment to share physical acquisitions.

Static compilation optimizes a single caller.

Dynamic composition optimizes across callers.

The initial offline composition module combines
validated immutable plans without parsing
their addresses again.

It reuses the existing physical-range compiler
and preserves every original logical item.

Caller slices restore each operation's original
result ordering and cardinality.

Composition is not a cache.

Every combined execution must acquire fresh values.

## Initial compatibility policy

Only plans with matching physical payload limits
and gap-merging policies may share a group.

Plans with failure isolation enabled are initially
excluded because fallback budgets are independent
application-level policies.

Unoptimized reads must not be silently optimized.

Independent controller sessions never coalesce.

## Scheduling requirements

The initial live implementation should be opt-in.

No artificial batching delay is introduced.

Only pending operations within the same consecutive
read ordering segment are eligible for grouping.

An operation arriving after physical acquisition
begins must not join that acquisition.

An intervening write or other noncoalescible
operation seals the current ordering segment.

Physical acquisition and verification must never
move across an application write barrier.

Admission accounting must count original callers,
not merely combined physical groups.

Default composition limits are 32 callers
and 4096 logical requests per combined group.

Exceeding a composition limit must prevent further
group growth rather than reject otherwise admissible
individual read operations.

## Independent caller lifecycle

Each caller retains its own submission time,
deadline, cancellation state and terminal result.

Queued expired or cancelled callers must not
contribute new physical read requirements.

Cancellation of one caller must not abandon
acquisition required by other callers.

A short-deadline caller must not incorrectly
truncate the operation budget of longer-deadline
callers sharing the same acquisition.

Caller-specific deadlines must be checked
independently before publishing results.

The session actor remains the sole physical
transport owner.

## Performance

Composition avoids repeated address parsing,
but still performs physical-range optimization
and result mapping construction.

The CPU cost may exceed the saved communication
cost for small, low-latency acquisitions.

Identical precompiled plan fast paths and direct
physical-block composition are potential future
optimizations.

Evaluate them using measured results rather than
assuming every reduction in transaction count
improves elapsed time.

## Initial live implementation

Enable dynamic grouping with the driver option:

    plc = AsyncSrtpDriver(
        "192.168.1.10",
        coalesce_reads=True,
    )

The synchronous driver accepts the same option.

The option defaults to False.

Eligible ordinary reads and compiled executions
use the session's logical read grouping queue.

An explicit optimize=False bypasses grouping
and seals the previous ordering segment.

Failure-isolation plans are not grouped.

The FIFO token for a new group is reserved
before its execution task is scheduled.

Original caller counts remain subject to logical
admission capacity.

Group growth stops at 32 callers or 4096
logical requests.

Oversized individual plans retain ordinary
independent execution.

The first acquisition starts when its token
permits execution, without a batching timer.

Reads arriving after group execution starts
cannot join it.

Identical plan objects use a fast path that
acquires and decodes the existing plan once.

Other compatible plans use offline composition.

Each caller receives independent immutable results.

The longest admitted caller deadline determines
the combined acquisition budget.

Individual callers independently enforce their
own original operation deadlines.

An expired caller receives deadline failure
results even if a longer-deadline caller
eventually obtains successful values.

A caller leaving before group execution no
longer contributes its physical requirements.

After execution starts, the existing physical
plan is not rebuilt when one caller departs.

The remaining callers continue independently.

If every active caller departs, the group task
may stop acquisition. The session actor remains
responsible for settling any active wire read.

No writes are coalesced.

No group crosses an intervening noncoalescible
logical operation.
## Validation status

Offline plan composition and live queue
integration have synthetic regression coverage.

Tests exercise caller cancellation, independent
deadlines, admission limits and write barriers.

Session shutdown settles its physical actor,
drains the remaining physical queue and awaits
internally owned read-group tasks.

Repeated queued group abandonment must recover
capacity without issuing physical reads.

Group composition limits create additional FIFO
groups rather than rejecting otherwise admissible
logical operations.

No hardware-controller interoperability has
been established.