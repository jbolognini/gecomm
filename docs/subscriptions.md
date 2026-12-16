# Managed polling and subscriptions

This feature is being implemented incrementally.

Subscriptions are client-managed periodic reads,
not unsolicited SRTP services or PLC event journals.

## Delivery policy foundation

SubscriptionOptions is an immutable configuration
object containing:

- interval: desired acquisition interval in seconds.
- changes_only: filter unchanged acquisitions.
- deadband: absolute numeric change threshold.
- delivery: latest or fifo.
- capacity: bounded number of pending batches.
- overflow: drop_oldest or drop_newest.

Latest delivery is the default.

The delivery buffer is internal to the library.

AsyncSrtpDriver.subscribe() creates a managed
subscription that acquires data using the existing
communication engine.

## Initial delivery and changes

The first acquisition is delivered even when its
value is zero, False or a communication failure.

When changes_only is enabled, subsequent
acquisitions are compared against the most recently
accepted value for each logical request position.

Timestamp, duration and changing error-message
wording are not considered value changes.

Changes in quality, status code or PLC error codes
are delivered independently of numeric deadbands.

Communication failures carry no acquired value.

A successful acquisition after a failure is
delivered even if the PLC value matches the
previous successful acquisition.

## Deadbands

Deadbands use absolute application value units.

A numeric value changes when its absolute
difference exceeds the configured deadband.

The baseline is not advanced by filtered samples.
Gradual movement therefore eventually becomes
a qualifying change.

Boolean transitions bypass numeric deadbands.

For arrays, a qualifying change in any element
delivers the complete immutable array result.

Repeated NaN values and identical infinities are
treated as unchanged. Transitions between finite
and nonfinite values qualify as changes.

When changes_only is disabled, every acquisition
is eligible for delivery regardless of deadband.

## Latest delivery

At most one consolidated batch is pending.

Each logical request position retains its newest
accepted update. A new update replaces an older
pending update for the same position.

Changes to other positions are retained.

Pending updates are delivered in original logical
request order.

Duplicate labels and physical aliases remain
separate logical request positions.

Consolidation is not a history mechanism. A brief
quality failure or value transition can be replaced
before the consumer retrieves it.

## FIFO delivery

FIFO retains successive change batches up to a
configured capacity.

On overflow:

- drop_oldest discards the oldest pending batch.
- drop_newest rejects the newly offered batch.

With drop_newest, the accepted comparison baseline
does not advance for the rejected batch. A stable
changed value can therefore be offered again on
a subsequent acquisition.

With drop_oldest, the baseline remains the last
accepted value even if its pending batch is lost.

Applications requiring complete event history
must detect overflow and use a suitable
historical acquisition strategy.

No finite client queue can guarantee lossless
delivery to an indefinitely slower consumer.

## Diagnostics

Delivery diagnostics include:

- Acquisition sample and observed-result counts.
- Filtered and accepted result counts.
- Delivered batch and result counts.
- Dropped batch and result counts.
- Consolidated result counts.
- Pending batch and result counts.
- Closed state.

Consolidation is counted separately from FIFO
overflow. Shutdown discards are included in
the dropped counters.

Diagnostics describe delivery to the consumer,
not protocol transaction counts.

## Ownership and shutdown

The internal buffer is event-loop confined.

Publication is synchronous and does not wait
for consumer processing.

Only one consumer may wait on a subscription
buffer at a time.

Cancelling a waiting consumer does not close
the buffer.

Closing discards pending updates, releases
stored baselines and wakes a waiting iterator.

The subscription manager owns acquisition
registration, cancellation, shared acquisition
membership and scheduler shutdown.

## Acquisition limitations

An acquisition may span multiple physical SRTP
transactions. It is not an atomic PLC snapshot.

Short PLC transitions between polls can be missed.

Polling intervals are desired acquisition
schedules, not guaranteed real-time deadlines.

## Asynchronous subscriptions

Create a subscription through an existing driver:

    async with plc.subscribe(
        "Tank_Level",
        "Pump_Running",
        interval=0.25,
        deadband=0.1,
    ) as subscription:

        async for updates in subscription:
            for result in updates:
                print(result.tag, result.value)

The driver compiles the physical read plan once.
Symbolic resolution, physical transfer splitting
and existing read optimization remain available.

Creation is inactive. Registration occurs on
entering the asynchronous context or explicitly
awaiting subscription.start().

Explicit lifecycle management:

    subscription = plc.subscribe(
        "%R100",
        interval=0.5,
    )

    await subscription.start()

    try:
        updates = await subscription.get()
    finally:
        await subscription.close()

SubscriptionOptions may alternatively be passed
through the options argument. Do not combine an
options object with individual delivery options.

Invalid requests reject the subscription before
acquisition starts.

One coordinated polling scheduler per driver
tracks the due time of each active subscription.

Compatible subscriptions due at the same time
share a combined physical read plan.

Each subscription retains independent delivery
options, change baselines and update buffers.

Only one background acquisition is submitted
at a time. All communication uses the existing
session and logical scheduler.

An overrun does not enqueue a burst of catch-up
acquisitions.

Scheduling uses acquisition start-to-start
intervals. Subscriptions acquired together
with identical intervals remain aligned.

The minimum supported interval is 1 millisecond.
This is a configuration limit, not a performance
or real-time guarantee.

Closing one subscription does not close the driver
or stop another subscription.

Closing the driver cancels and settles all its
subscription tasks before completing shutdown.

A closed subscription cannot be restarted.
Create a new subscription when needed.

Ordinary communication failures appear as failed
read Results. Unexpected acquisition exceptions
terminate that subscription and are reported
to its consumer as GecommError.

The initial manager allows at most 64 active
subscriptions per driver and an aggregate buffer
budget of 65536 logical result positions.

These limits bound task count and result slots.
They are not a strict byte-level memory limit
for large array values.

A subscription uses the driver's existing
operation timeout, reconnect behavior and
logical operation ordering.

## Shared acquisition

Compatible subscriptions that are already due
can share optimized contiguous and overlapping
physical reads.

The manager does not delay acquisition to wait
for a future subscription deadline.

Plans with different physical planning policies
are acquired separately.

A combined acquisition currently supports up to
32 subscriptions and 4096 logical requests.
Additional due work is scheduled separately.

Individual plans are compiled at subscription
creation. Combined plans are cached by group
membership, with at most 32 cached combinations.

Registration and removal invalidate combined
plan cache entries.

The combined acquisition preserves logical
request positions, including duplicate names
and physical aliases.

A consumer receives only its own acquisition
results and never another subscription's values.

Closing one subscription removes its interest
in the shared acquisition. The acquisition
continues if another active subscription needs
its results.

If every interested subscription is removed,
the pending acquisition can be cancelled under
the existing session cancellation policy.

A shared acquisition may still perform physical
reads originally requested by a subscriber that
departed after acquisition began.

Communication errors remain individual failed
Results. Connection recovery uses the existing
session reconnect and retry policies.

## Live value cache

Every active subscription can inspect its current
cached acquisition results without network I/O:

    snapshots = subscription.snapshot()

    for snapshot in snapshots:
        if snapshot.is_fresh(1.0):
            print(snapshot.latest.value)

        elif snapshot.last_good is not None:
            print(
                "Historical value:",
                snapshot.last_good.value,
            )

Each immutable CacheSnapshot contains:

- spec: resolved physical TagSpec.
- latest: most recent Result, or None before acquisition.
- last_good: most recent successful Result, or None.
- age: seconds since the latest acquisition started.
- last_good_age: seconds since the last successful acquisition started.

A failed latest Result has no acquired value.
Last-good data remains explicitly separate.

A snapshot is fresh only when its latest Result
succeeded and its acquisition age is no greater
than the requested threshold.

Freshness uses a monotonic clock, independent
of wall-clock timestamp adjustments.

The acquisition start time is used conservatively.
Age may include scheduler residence and time
spent reading other blocks in the acquisition.

Ages describe the instant snapshot() was called.
Obtain another snapshot to inspect current ages.

Cache inspection is available only while the
subscription is active and on its owning loop.

The cache updates on all acquired results,
including samples suppressed by change filtering
or numeric deadbands.

Exact physical TagSpec definitions share entries.
The datatype and element count are part of the
cache key. Differently sized or interpreted memory
ranges are not interchangeable.

Snapshots preserve the subscription's original
logical labels, order and duplicate positions.

A newly registered subscription can inspect an
existing shared cache entry before its own first
acquisition. This does not suppress its initial
scheduled read.

Removing the final subscription referencing a
physical definition removes that cache entry.

The cache currently observes polling acquisitions,
not ordinary explicit reads or writes.

A successful write does not directly update
or verify a cached polling value. The subsequent
poll must acquire the value again.

## Polling diagnostics

Inspect manager-wide statistics:

    stats = plc.polling_diagnostics

Diagnostics report active subscriptions,
cached definitions, populated cache entries,
compiled shared-plan cache size, acquisition
outcomes, shared acquisitions, logical result
counts, planned transfers and planning savings.

Cycle duration includes logical scheduling,
communication and result reconstruction.

Schedule lag describes the elapsed time beyond
the due time of a selected subscription when
its acquisition was started.

Planned transfers and planning savings are
planner-level counters. They are not measured
wire transaction counts. Retries, cancellation,
failure and session-level coalescing can produce
different actual transaction counts.

The active subscription budget also reserves
up to 1048576 logical value elements across
pending buffers, comparison baselines and cache.

Reservations are conservative and may count
shared values more than once.

The element budget is not a strict byte-level
memory limit. Temporary reconstruction buffers,
compiled plans and snapshots retained by an
application are additional memory consumers.

## Synchronous subscriptions

The synchronous driver exposes the same polling
manager through its existing communication runtime.

    with SrtpDriver(host) as plc:
        with plc.subscribe(
            "%R100",
            "%M5",
            interval=0.25,
        ) as subscription:

            for updates in subscription:
                for result in updates:
                    print(result.tag, result.value)

The same SubscriptionOptions, change filtering,
delivery policies, compiled plans, shared
acquisition scheduling and cache are available.

Creation is inactive until context entry or
an explicit call to start().

For explicit lifecycle management:

    subscription = plc.subscribe(
        "%R100",
        interval=0.25,
    )

    subscription.start()

    try:
        batch = subscription.get(timeout=2.0)
        snapshots = subscription.snapshot()
    finally:
        subscription.close()

get() blocks until an update batch is available.
An optional positive timeout limits the wait for
consumer delivery and raises RequestTimeout
without closing the subscription.

The timeout is independent of the PLC operation
timeout and the configured polling interval.

A closed subscription terminates iteration.
Unexpected acquisition failures are reported
to the consumer rather than silently ignored.

Each synchronous subscription permits only one
waiting consumer at a time. A KeyboardInterrupt
while waiting for delivery cancels the loop-side
consumer and waits for its settlement before the
synchronous consumer lock is released. A batch
consumed concurrently with the interruption might
not be returned. The subscription remains open;
ordinary reads and writes are not cancelled by
this delivery-specific mechanism.

A consumer wait does not consume an ordinary
communication runtime admission slot.

Creation, registration and metadata inspections
use normal bounded runtime admission.

Closing a subscription bypasses normal admission
capacity so a separate thread can stop polling
and release a blocked consumer.

No per-subscription polling threads are created.
All polling tasks run on the existing runtime loop.

The driver and its subscriptions share one SRTP
session and connection.

Closing a driver closes its managed subscriptions.
Closing a shared CommunicationRuntime also
closes subscriptions belonging to all its sessions
and wakes their blocked consumers.

Closing one driver does not close a caller-owned
shared runtime or its other drivers.

If runtime shutdown has already begun,
subscription.close() leaves final cleanup to
that shutdown.

The plan and options properties contain immutable
metadata and remain available after shutdown.

Other synchronous diagnostics and snapshot
operations require an available runtime.

Do not call blocking synchronous methods from
the runtime's own event-loop thread.

Applications using asyncio directly should
prefer AsyncSrtpDriver and AsyncSubscription.
## Remaining polling capabilities

Cached values are not yet used to replace due
network acquisitions.

## Foreground priority and polling fairness

Managed polling acquires logical admission
separately for each physical read block.

An ordinary application read or write retains
its existing exclusive logical operation slot.

Foreground operations retain FIFO ordering.
The polling scheduler never reorders ordinary
reads relative to ordinary writes.

A foreground operation can proceed between
completed polling blocks without waiting for
the entire background acquisition plan.

One separately bounded background slot keeps
foreground logical admission capacity available
while polling is active.

After four foreground grants while a background
block is waiting, that background block receives
the next available logical admission.

This fairness limit counts logical admissions,
not physical transactions. A foreground operation
or coalesced group may contain several transfers.

No scheduler operation interrupts an active
physical SRTP exchange.

The existing physical session actor continues
to own all connection and wire state.

Existing operation deadlines include time spent
waiting for logical admission. If cancellation of
a polling block leaves an abandoned physical read
occupying all session capacity, the next logically
admitted operation waits within its own deadline
for the actor to release that capacity. This does
not interrupt the abandoned read's wire exchange.

A polling acquisition can span foreground writes.
Its logical result is therefore not an atomic
snapshot of PLC memory.

Foreground write verification continues to
retain its exclusive logical ordering barrier.

Loopback SRTP integration tests validate:

- Foreground writes between polling blocks.
- Exclusive write acknowledgment and verification.
- Foreground read/write ordering with coalescing.
- No automatic replay after a lost write acknowledgment.
- Polling recovery following an uncertain write.
- Expiration and cancellation before write transmission.

A successful subsequent polling result does not
retroactively resolve an uncertain write outcome.

Polling priority improves scheduling responsiveness,
but does not guarantee a maximum write latency.

An active transaction, connection initialization,
read retries, earlier foreground operations and
verification can still contribute to latency.
