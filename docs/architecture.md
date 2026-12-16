# gecomm architecture

## Design objectives

gecomm is a standalone, dependency-free Python
communication library for GE SRTP controllers.

The architecture draws inspiration from the public
API and data type design of pycomm3 and the session
ownership, concurrency and subscription concepts
of ciplink.

gecomm implements these concepts independently
using Python's standard library and is designed
specifically for SRTP physical reference memory
and sustained industrial polling.

Primary objectives:

- Simple synchronous public API.
- Native asynchronous public API.
- Thread-safe synchronous operation submission.
- Async-first communication engine.
- Single-owner session actors.
- Shared multi-controller communication runtime.
- Bounded queues and explicit backpressure.
- Native client-managed subscriptions.
- Deterministic cancellation and shutdown.
- Efficient bulk reads.
- Reusable compiled polling plans.
- Predictable connection recovery.
- Explicit typed memory interpretation.
- Priority-aware write execution.
- Independent protocol and transport layers.
- Self-contained standard-library tests.
- No third-party runtime dependencies.
- No compiled extensions.

## Public API

Proposed public objects:

- SrtpDriver
- AsyncSrtpDriver
- CommunicationRuntime
- Subscription
- Reference
- TagSpec
- TagCatalog
- ReadPlan
- Result
- ControllerProfile
- Poller

Not every object is required for the initial release.

A basic operation should require minimal code:

    with SrtpDriver(host) as plc:
        result = plc.read("%R100")
        print(result.value)

Explicit data types:

    plc.read("%R100", dtype="REAL")

Multiple typed references:

    plc.read(
        TagSpec("%R100", "REAL"),
        TagSpec("%R102", "DINT"),
        TagSpec("%M5", "BOOL"),
    )

Contiguous arrays:

    plc.read("%R100", dtype="INT", count=20)

Convenience array notation:

    plc.read("%R100{20}", dtype="INT")

Array notation belongs to the tag request parser,
not the physical address parser.

Compiled polling:

    plan = plc.compile_read(
        TagSpec("%R100", "REAL"),
        TagSpec("%M5", "BOOL"),
    )

    results = plc.execute(plan)

All examples involving the driver are proposed
interfaces until their implementation is complete.

## Concurrency architecture

Native asyncio support and thread safety are
foundational requirements, not optional future
extensions.

The first functional driver must support both
synchronous and asynchronous applications.

### Asynchronous interface

    async with AsyncSrtpDriver(host) as plc:
        result = await plc.read("%R100")

The asynchronous driver uses the caller's event
loop and owns a session actor task.

The driver is bound to its owning event loop.
It must not silently accept operations from a
different event loop.

### Synchronous interface

    with SrtpDriver(host) as plc:
        result = plc.read("%R100")

The synchronous driver submits operations to the
same asynchronous engine through a thread-safe
bridge.

A synchronous driver can be shared by multiple
application threads.

Its blocking methods must not be invoked from the
event-loop thread responsible for executing them.

Use the asynchronous interface from asynchronous
applications to avoid blocking their event loops.

### Shared communication runtime

Synchronous applications may use an explicitly
managed shared communication runtime.

The runtime owns an asyncio event-loop thread
and may host multiple independent PLC sessions.

    with CommunicationRuntime() as runtime:
        with SrtpDriver(host_a, runtime=runtime) as a:
            with SrtpDriver(host_b, runtime=runtime) as b:
                ...

The shared runtime avoids requiring one operating
system thread for every PLC.

An independently constructed synchronous driver
may own a private runtime for convenience.

Runtime ownership and shutdown responsibility
must be explicit.

Closing one driver must not close an externally
owned shared runtime or unrelated PLC sessions.

### Shared runtime implementation contract

CommunicationRuntime hosts multiple independent
asynchronous sessions on one event-loop thread.

The runtime starts when constructed and must be
explicitly closed.

Normal operation admission is bounded across
all sessions hosted by that runtime.

Admission is checked under a thread lock before
posting work to the event loop.

This is separate from each session actor's own
pending-operation capacity.

The synchronous caller waits on an internal
concurrent future.

The future is not exposed to arbitrary application
callbacks.

Operation deadlines begin before cross-thread
submission.

An expired bridge operation must not initiate a
new wire exchange.

Caller timeout does not prematurely release
admission capacity while the admitted bridge
operation is still settling.

Session closure bypasses ordinary queue capacity.

Closing one session does not close other sessions
or stop an externally owned communication runtime.

Concurrent runtime shutdown calls wait for the
same event-loop thread to terminate.

Synchronous methods reject calls from their owning
event-loop thread rather than deadlocking.

The runtime currently exposes internal physical
read operations for regression testing.

The application-facing SrtpDriver will hide the
session object and provide typed logical operations.

The AsyncSrtpDriver will use the application's
own event loop directly, without requiring the
synchronous runtime thread.

The initial bridge supports reads only.

Before enabling writes, implement an explicit
transmission lifecycle and retain uncertain write
outcomes independently of caller timeout or
cancellation.

Runtime shutdown has a bounded caller wait.

A shutdown timeout is reported as an error rather
than being represented as successful termination.

Asynchronous DNS resolution may involve Python's
default executor. Operating-system resolver
operations are not necessarily interruptible.

Use numeric PLC IP addresses for predictable
industrial communication deadlines.
### Session actor

Each SRTP connection has exactly one session actor.

The actor exclusively owns:

- TCP transport.
- Protocol initialization.
- Sequence allocation.
- Connection state.
- Request execution.
- Reconnection state.
- Pending operation scheduling.

Application threads and asyncio tasks submit work
rather than accessing session internals directly.

Do not rely on the Python GIL for thread safety.

Only one wire transaction may be outstanding per
session in the initial implementation.

Independent PLC sessions may execute concurrently.

Multiple concurrent operations from an application
do not imply multiple simultaneous SRTP requests
on one connection.

### Operation lifecycle

Operations move through explicit states:

    SUBMITTED
    QUEUED
    EXECUTING
    COMPLETED

Additional terminal outcomes:

    CANCELLED
    EXPIRED
    REJECTED
    FAILED
    UNCERTAIN

Every submitted operation must reach exactly one
terminal outcome.

An operation deadline includes queue waiting time,
connection recovery and request execution.

Use monotonic time for scheduling and deadlines.

Use timezone-aware wall-clock timestamps for
application-facing acquisition timestamps.

An expired operation must not start another
protocol transfer.

### Cancellation

Cancellation of queued operations prevents their
execution.

Cancellation of an active read must not leave
an unread response that corrupts subsequent
request/response correlation.

The actor must either finish draining the exchange
or discard the affected connection.

Cancellation of an already transmitted write
does not prove that the write was not applied.

Retain and report the actual write outcome,
including uncertainty where appropriate.

A caller timing out while awaiting a write must
not cause an automatic duplicate write.

### Bounded queues

Every session has a finite pending-operation limit.

The synchronous submission bridge must also have
bounded admission; do not create an unbounded
queue of cross-thread submissions before checking
session capacity.

Queue overflow behavior must be explicit.

Support rejecting new operations or waiting for
capacity within the operation deadline.

No operation may remain queued indefinitely.

Expired writes must never execute later following
reconnection.

### Shutdown

Closing a driver must:

1. Reject new operations.
2. Resolve or cancel queued operations.
3. Handle the active exchange appropriately.
4. Close the TCP connection.
5. Terminate the session actor.
6. Release runtime resources owned by that driver.

Pending waiters must not be abandoned.

Shutdown must be bounded and idempotent.

### Immutable shared definitions

The following may be shared across callers:

- Reference definitions.
- TagSpec definitions.
- Data type registry.
- Immutable catalog snapshots.
- Controller profiles.
- Compiled read plans.

Socket state and protocol sequence counters are
never shared mutable application objects.

Diagnostics and value caches expose synchronized
snapshots rather than mutable internal dictionaries.

### Public architecture references

pycomm3:

https://github.com/ottowayi/pycomm3

ciplink:

https://github.com/rowanrama/ciplink

These are design references, not runtime dependencies.
Their reviewed licenses and revisions are recorded in
[the provenance inventory](provenance.md).
Any source incorporation requires independent
license and provenance review.
## Architectural layers

### Public interface

client.py

Provides connection management, read, write,
compile_read and execute.

The public interface hides SRTP wire details.

It must not directly construct protocol frames.

### Addressing and definitions

addressing.py
tags.py
symbols.py

Physical Reference objects are immutable.

TagSpec describes a requested physical reference,
data type and number of elements.

TagCatalog maps optional symbolic names to physical
references, types, descriptions and array definitions.

Symbol resolution occurs before request planning.

Classic controller symbolic access is implemented
locally unless a native symbolic service has been
independently established.

### Data types

datatypes.py

Provides an immutable registry of supported types.

Each type defines:

- Python representation.
- Physical storage footprint.
- Encoding.
- Decoding.
- Numeric range validation.

Data type encoding is independent of SRTP framing.

Register values use explicit little-endian
representations initially.

Packed Boolean encoding is a normalized internal
representation, not an assumption about every
controller's unaligned SRTP wire behavior.

Controller-specific wire conversion belongs in
the protocol adapter or capability profile.

### Request planning

planner.py

Transforms typed references into physical transfers.

Planning resolves:

- Memory area.
- Starting native address.
- Physical footprint.
- Requested data type.
- Requested element count.
- Compatible transfer groups.
- Transfer size limits.
- Response extraction offsets.
- Original request ordering.

ReadPlan objects are immutable and reusable.

A plan contains no socket, sequence numbers,
live values or connection-specific state.

Plans must be validated against the active
controller profile before execution.

### Request execution

executor.py

Executes planned transfers and reconstructs
individual operation results.

Responsibilities:

- Operation deadlines.
- Per-transfer timeout handling.
- Bounded read retries.
- Partial failure reporting.
- Result ordering.
- Acquisition timestamps.
- Execution statistics.

A service error for one transfer must not discard
successful independent transfers unnecessarily.

### Protocol codec

protocol.py

Constructs and validates SRTP messages.

Responsibilities:

- Initialization messages.
- Request and response headers.
- Message sequence fields.
- Service identifiers.
- Memory selectors.
- Selector-specific offsets and counts.
- Short and extended messages.
- PLC error status interpretation.

The codec must not open sockets or depend on the
application's polling schedule.

### TCP transport

transport.py

Provides native asynchronous byte-stream communication
using Python's asyncio networking facilities.

The synchronous public API must not implement a
second independent socket communication stack.

Responsibilities:

- TCP connection establishment.
- Complete frame transmission.
- Exact-length frame reception.
- Bounded payload sizes.
- Socket timeout enforcement.
- TCP fragmentation and coalescing.
- Connection cleanup.

Never assume one recv call returns one message.

### Transport implementation contract

AsyncTransport is an internal, task-confined
asyncio TCP transport.

Its connected property describes local TCP
state, not completed SRTP initialization.

The transport receives complete SRTP frames
using exact-length stream reads.

The transport does not allocate sequence numbers
or interpret service acknowledgments.

Connection establishment, complete wire exchanges
and connection shutdown have bounded deadlines.

A shorter remaining operation budget can be
supplied by the session actor.

Invalid outgoing frames are rejected before
transmission without damaging a healthy socket.

A wire timeout, truncated response, malformed
frame length or active-exchange cancellation
invalidates the connection.

The session actor must additionally invalidate
the connection after a response correlation
or protocol interpretation failure.

A valid PLC service rejection does not by itself
invalidate an otherwise synchronized connection.

Transport failures after transmission may have
started are ambiguous with respect to writes.

The session layer must preserve that distinction.

Transport ownership is intentionally stricter
than the public driver's concurrency contract.

Multiple public callers submit operations to
one actor rather than accessing its transport
directly.

The transport is reusable across reconnects by
its original owning task.
### Session management

session.py

Owns connection-specific protocol state.

Responsibilities:

- Initialization.
- Sequence allocation.
- Session lifecycle.
- Connection health.
- Reconnection.
- Serialized request/response exchanges.

The session actor is the exclusive owner of
connection-specific mutable state.

One outstanding request per session is the
initial operating model.

Pipelined requests require independent protocol
and hardware validation.

### Session actor implementation contract

AsyncSession is the internal concurrent admission
interface above AsyncTransport.

The first asynchronous operation binds the session
to its owning event loop.

The actor task exclusively owns the transport,
SRTP initialization and sequence allocation.

Starting the actor does not establish a network
connection until a read requires one.

A session has a finite pending-operation capacity,
including its active operation.

Direct physical submissions reject new work
immediately when capacity is exhausted.

Cancelled and expired queue entries remain
accounted for until the actor removes them.

A logically admitted foreground operation, coalesced
read group or polling block waits for abandoned read
settlement when those reads occupy all physical
capacity. This wait is bounded by the new operation's
original deadline. It does not increase physical
queue capacity, reserve an extra physical slot, or
cancel the actor. Unrelated direct physical saturation
still produces explicit backpressure.

Each physical read carries an absolute monotonic
deadline covering queue residence, connection
recovery and wire execution.

Caller cancellation does not cancel the actor.

An active abandoned read is drained within its
existing exchange deadline or its connection
is discarded by the transport.

A queued abandoned read is never transmitted.

The actor may retry reads after transport and
protocol failures, subject to bounded retry counts
and the original operation deadline.

Reconnect attempts use bounded exponential backoff.

A new initialized connection starts a fresh
sequence space.

The initial sequence allocation wraps at 256.

A valid service rejection does not require
disconnecting a synchronized connection.

A correlation or protocol failure invalidates
the connection before another wire exchange.

### Exception delivery across task boundaries

Exceptions delivered from the session actor to
application callers must not retain tracebacks
referencing live actor coroutine frames.

Before completing an operation with an exception,
detach traceback references from that exception
and its chained causes and contexts.

Preserve exception types, messages and structured
attributes, including PLC service status codes.

Do not call traceback.clear_frames on a suspended
session actor.

This prevents external exception handling and
test frameworks from inadvertently finalizing
a running session coroutine.

Relevant Python runtime behavior:

https://bugs.python.org/issue35751
https://bugs.python.org/issue29211

Regression tests must demonstrate that repeated
service errors do not terminate the actor and
that communication failures permit reconnection.
The session returns raw physical memory bytes.
Higher layers normalize Boolean ranges and decode
application data types.

Closing the session permanently rejects new work,
settles pending waiters and terminates the actor.

Multiple close callers share one shutdown task.

The session is event-loop safe but not directly
callable from arbitrary application threads.

The future synchronous runtime provides bounded
thread-safe admission into the owning event loop.

Session state is local observed state rather than
proof of continuous remote PLC availability.

The initial implementation schedules FIFO physical
reads. Logical operation scheduling, write barriers,
subscriptions and cross-caller coalescing are
subsequent execution-layer features.
### Controller capabilities

profiles.py

Describes controller and service limitations.

Examples:

- Supported reference memory areas.
- Maximum read payload.
- Maximum write payload.
- Memory capacity, if known.
- Supported selector types.
- Discrete addressing conventions.
- Numeric word order.
- Multi-block services.
- Native symbolic services.

Start with conservative generic capabilities.

Do not advertise model-specific compatibility
before hardware acceptance testing.

## SRTP request optimization

The planner must distinguish application requests
from physical memory blocks and wire transactions.

A single application read can require multiple
physical transfers.

A single wire transaction may eventually carry
multiple physical blocks where supported.

### Level 1 - Contiguous memory

Merge overlapping and adjacent compatible ranges.

For example:

    %R100 REAL
    %R102 DINT
    %R104 INT

The requested values occupy five consecutive words.

One physical read can return all five words.

Decode each value independently.

### Level 2 - Gap-aware merging

Optionally merge nearby compatible ranges,
including small unused gaps.

Merging must respect:

- Configured gap limits.
- Maximum transfer sizes.
- Known memory boundaries.
- Controller capabilities.
- Read permissions and valid address ranges.

Do not merge requests across incompatible areas.

If a merged request fails, a bounded fallback
strategy may isolate the affected references.

Never silently substitute an alternative
addressing convention.

### Level 3 - True multi-block services

Investigate SRTP services that support multiple
independent memory blocks in a single request.

Commercial driver documentation reports multi-block
operations for PACSystems symbolic communication.

This does not establish equivalent support for
physical reference addresses on Series 90 hardware.

Research independently:

- Supported controller families.
- Service identifiers.
- Request block descriptors.
- Response block descriptors.
- Per-block error reporting.
- Maximum block counts.
- Maximum request and response sizes.
- Physical versus symbolic addressing.
- Read versus write support.

The planner architecture must accommodate this
future capability without changing the public API.

Keep multi-block services disabled unless the
selected controller profile explicitly supports
a validated implementation.

### Dynamic request coalescing

In addition to compiling static polling plans,
the session scheduler may optimize independent
read operations already waiting in its queue.

Compatible pending reads may be combined to:

- Eliminate duplicate physical acquisitions.
- Merge overlapping ranges.
- Merge adjacent ranges.
- Merge nearby ranges under the configured policy.
- Share results between callers and subscriptions.

Each caller receives its own ordered results,
with independent error and deadline handling.

Do not introduce an artificial batching delay by
default.

An optional bounded coalescing window may be
introduced following performance measurements.

Coalescing must not cross write ordering barriers.

Do not merge operations when doing so would violate
their deadlines, consistency requirements or
configured controller capabilities.
### Transfer splitting

A large logical array may require several
physical transfers.

Split at validated transfer limits.

Avoid splitting a multiword value across transfers
where practical.

If splitting is unavoidable, reconstruct the
complete value before reporting success.

## Boolean optimization

Public discrete references are one-based bit addresses.

An optimized read may use an aligned byte-oriented
transfer and extract requested bits locally.

Advantages:

- Fewer requests.
- Efficient transfer of dense Boolean groups.
- Reduced dependence on unaligned bit-range behavior.

Wire-specific selector and offset semantics must
be independently validated.

Boolean writes must preserve neighboring bits.

Do not use an unprotected read-modify-write
operation as a transparent substitute for native
bit writes.

## Object lifetimes

| Object | Lifetime |
|--------|----------|
| Reference | Reusable immutable definition |
| TagSpec | Reusable immutable request |
| TagCatalog | Configuration revision |
| ControllerProfile | Capability configuration |
| ReadPlan | Until incompatible configuration changes |
| Result | Individual operation |
| ValueCache | Optional polling lifetime |
| Session | Individual connection |

A reconnect must not invalidate a compatible
compiled polling plan.

Catalog or capability changes may require
recompilation.

## Results

The proposed result interface follows familiar
pycomm3 conventions:

- tag
- value
- type
- error

Additional metadata:

- Resolved physical address.
- Quality.
- Acquisition timestamp.
- Structured status.
- Operation duration.

A result's truth value describes operation success,
not the returned PLC value.

A successful zero or False is a successful result.

Single-request read returns one Result.

Multiple-request read returns an ordered collection
of Results.

Preserve duplicates and original request ordering.

## Connection lifecycle

Initial states:

    DISCONNECTED
    CONNECTING
    INITIALIZING
    READY
    CLOSING

Socket existence alone does not establish a
healthy SRTP session.

On a transport or framing failure, discard the
unusable session before reconnecting.

A complete request must have a bounded deadline.

A multi-transfer operation must also have an
overall deadline.

Automatic read retries must be bounded.

Explicit close must not trigger automatic reconnect.

## Write execution

Reads and writes have different optimization rules.

Reads may include unrequested neighboring memory
when the optimization policy permits.

Writes must never include unrequested memory.

Writes require explicit driver authorization.

Validate addresses, types, values and permissions
before transmitting a write.

Distinguish these outcomes:

- Confirmed: positive PLC acknowledgment.
- Verified: subsequent readback matched.
- Rejected: explicit PLC rejection.
- Uncertain: transmission may have occurred,
  but the final outcome cannot be established.

An uncertain write must not be automatically retried.

Readback verification does not prove that a value
will remain unchanged after PLC logic executes.

Multi-transfer writes are not atomic transactions.

Report partial completion explicitly.

## Optional polling engine

The synchronous driver must remain usable without
explicitly managing an event loop or enabling
managed polling.

It may use an internally owned event-loop thread
or a caller-provided shared communication runtime.

An optional Poller may provide:

- Dynamic polling groups.
- Independent polling intervals.
- Compiled plan reuse.
- Group activation and deactivation.
- Shared reads for simultaneously due groups.
- Live value caching.
- Data freshness tracking.
- Priority-aware writes.

The polling engine owns its session or coordinates
exclusive access through a single executor.

Do not permit unsynchronized concurrent socket
operations.

## Native client-managed subscriptions

Subscriptions provide periodically acquired PLC
values through the shared communication engine.

They are client-managed polling subscriptions,
not unsolicited SRTP services.

Proposed interface:

    async with AsyncSrtpDriver(host) as plc:
        async with plc.subscribe(
            "%R100",
            "%M5",
            interval=0.25
        ) as subscription:
            async for changes in subscription:
                ...

Synchronous consumers may use an equivalent
blocking iterator or subscription handle.

Subscription requirements:

- Independent acquisition intervals.
- Dynamic reference activation.
- Shared acquisitions across subscriptions.
- Reference-counted polling requirements.
- Initial value delivery.
- Value-change detection.
- Quality-change detection.
- Optional numeric deadbands.
- Explicit stale-data behavior.
- Reconnection without recreating definitions.
- Deterministic unsubscribe and shutdown.

An application with multiple consumers should
not read the same physical memory independently
for every consumer when acquisitions can be shared.

### Subscription delivery policies

LATEST:

Keep the newest pending update per reference.

BOUNDED_FIFO:

Retain a bounded queue of acquisition batches,
with an explicit overflow policy.

EVERY_ACQUISITION:

Deliver each acquisition subject to an explicit
bounded-queue overflow policy.

Delivery policies are separate from filters.

Filters may include:

- Every successful sample.
- Value changes.
- Quality changes.
- Numeric deadband.

Quality transitions must not be suppressed merely
because the numeric value has not changed.

The default display-oriented delivery policy
should favor the latest value.

Count consolidated and dropped updates.

Subscription consumers must not block the
session actor or delay unrelated PLC operations.

User callbacks, if supported, execute outside the
session actor.

Subscriptions are not a guaranteed lossless
historian or a substitute for PLC event buffering.
## Scheduling

scheduler.py

Core session execution schedules work at protocol
request boundaries.

The scheduler is shared by synchronous callers,
asyncio callers and managed polling subscriptions.

User-requested writes can receive priority over
remaining polling transfers.

Do not interrupt an in-flight SRTP exchange.

Prevent read starvation during sustained writes.

Bound pending operation queues.

Expired operations must not silently execute later.

Provide explicit cancellation semantics for
operations that have not started.

Cancellation cannot guarantee that a transmitted
write did not reach the controller.

### Logical operation admission

The initial public execution engine uses a
bounded FIFO logical-operation gate.

The gate is separate from the physical session
actor and the synchronous runtime bridge.

Each public read call acquires one logical slot
for the duration of its complete batch.

Individual physical transfers continue to execute
through the session actor.

The logical gate prevents ordinary application
operations from interleaving split transfers.

Logical capacity includes the active operation
and waiting operations.

The initial logical capacity is configured by
the session's max_pending setting.

This is distinct from the physical queue capacity,
which uses the same configuration value.

Queue residence is included in the original
application deadline.

Cancellation and expiration release waiting
logical capacity immediately.

Admission handoff and cancellation races must
not leak a logical operation slot.

Closing the session rejects new logical work
and wakes queued logical waiters.

The physical session actor separately settles
its active exchange and transport.

For reads, cancellation may release logical
admission while an existing physical exchange
finishes draining.

The physical actor still prevents another wire
exchange from starting prematurely.

Writes will require stronger lifecycle handling.

In particular, a transmitted write must retain
its ordering barrier until its outcome and
connection state have been settled.

Do not simply reuse read cancellation semantics
for writes.

### Future scheduling extensions

The FIFO gate is an initial implementation,
not the final optimized scheduler.

The future scheduler may combine compatible
reads within an ordering segment.

It must never move a read across an intervening
explicit write.

Background subscriptions and polling operations
will use a separate scheduling class.

Priority writes may interrupt background polling
at safe physical transfer boundaries.

Independent sessions must not share a logical
operation gate.
### Write transmission lifecycle

Before enabling public write methods, the
execution engine must explicitly distinguish
these internal operation states:

    QUEUED
    PREPARING
    READY_TO_TRANSMIT
    TRANSMISSION_STARTED
    RESPONSE_RECEIVED
    ACKNOWLEDGED
    VERIFIED
    REJECTED
    UNCERTAIN

Transmission state must be recorded before
passing write data to the TCP transport.

Failure before transmission can be classified
as not attempted.

Failure after transmission may have begun
requires conservative uncertain-write handling
unless a valid response resolves the outcome.

A completed socket write or successful drain
does not establish that the PLC accepted the
requested memory change.

A PLC acknowledgment is not independent
verification of the resulting memory contents.

The logical ordering barrier must be retained
until the transmitted operation has settled.

Cancelling a waiting application task must
not release a transmitted write's ordering
barrier prematurely.

A synchronous caller timeout must not cause
an automatic duplicate write or manufacture
a definitive rejection result.

Use an internally owned execution task for
active writes so caller cancellation and
operation completion remain distinguishable.

A rejected write must not be retried through
the automatic physical-read retry mechanism.

No potentially transmitted write is retried
automatically.

Public write methods will require explicit
driver-level write authorization.

The first enabled implementation will restrict
writes to the provisional short R memory
profile.

Additional memory areas and transfer modes
require explicit implementation and validation.
### Internal physical write implementation

AsyncSession accepts internal WordWrite submissions
only when allow_write=True was explicitly configured.

Write authorization defaults to False.

The initial session-level implementation returns
a WriteReceipt for each admitted physical write.

The receipt belongs to the session event loop and
retains the eventual immutable WriteCompletion.

Receipt waiters do not own the physical operation.
Cancelling a waiter does not cancel its receipt.

An unsent write may be explicitly abandoned using
cancel_if_unsent(). The actor will not transmit it.

Cancelled or expired physical queue entries remain
accounted for until the actor settles them.

Transmission state is recorded immediately before
the transport calls StreamWriter.write().

The final transmission hook checks the original
operation deadline and cancellation state.

Once transmission may have begun, a missing or
malformed acknowledgment produces UNCERTAIN.

A correlated PLC service rejection produces
REJECTED and preserves the service status bytes.

A rejection reports the controller's response.
It is not independent proof of unchanged memory.

A valid acknowledgment produces CONFIRMED.

A confirmed write is not independently verified
by the acknowledgment alone.

Failures before transmission produce
NOT_ATTEMPTED.

The initial write executor does not automatically
retry any write, including failures that occur
before transmission.

Shutdown settles transmitted active writes
conservatively and marks unsent queued writes
as not attempted.

The terminal write completion contains structured
status information without transferring live
exception traceback frames.

The internal receipt is not yet a thread-safe
public operation handle.

The future public write executor must own the
logical ordering barrier until all admitted
physical write receipts settle.

Do not expose submit_write() as a substitute for
that logical execution layer.
### Public asynchronous write cancellation contract

Cancellation before physical admission retains
ordinary asyncio cancellation semantics.

After physical admission, the logical executor
must preserve the eventual write outcome.

The executor requests cancellation if the
physical write has not started transmission.

It retains logical admission until settlement,
including during repeated caller cancellation.

After settlement, the executor raises
WriteCancelled with the immutable Result.

WriteCancelled inherits from GecommError rather
than asyncio.CancelledError.

Python task machinery may replace subclasses
of CancelledError with ordinary cancellation
exceptions when delivering task outcomes.

Custom cancellation exception attributes
cannot be treated as a reliable result channel.

An admitted write therefore completes with a
regular exception after cancellation.

This is an intentional public API contract.

Do not infer that a write was not attempted
merely because its application wait was cancelled.

The result must remain retrievable through
direct task awaits and gather with
return_exceptions=True.

No cancellation path authorizes automatic
replay of a potentially transmitted write.
### Independent write verification implementation

Optional verification occurs only after a valid
acknowledgment resolves the physical write.

The immutable prepared write contains both the
encoded payload and verification policy.

A verification read uses the same physical area,
starting address and native word count.

Compare the acquired payload bytes directly with
the original encoded write payload.

Do not decode and compare floating-point values
to establish byte-exact verification.

The public logical operation retains admission
across acknowledgment and verification.

The verification coroutine uses an independent
shielded task to preserve the operation outcome
during application cancellation.

Repeated cancellation does not abandon the
verification ordering barrier.

The original operation deadline applies to
verification. No fresh operation budget is created.

Verification may use the configured ordinary
physical-read retry policy.

The original write is never automatically replayed.

A matching readback upgrades CONFIRMED to VERIFIED.

A mismatch, read failure or deadline expiration
produces VERIFICATION_FAILED while retaining
CONFIRMED as the write outcome.

An uncertain or rejected write is not automatically
followed by verification.

This preserves the distinction between protocol
acknowledgment, observed memory contents and
unresolved transmission outcomes.

Verification is not a PLC transaction and cannot
exclude changes originating outside this session.
### Write ordering barriers

Preserve the admission order of explicitly
submitted application operations around writes.

For example:

    Read A
    Write B
    Read B

The final read must not be coalesced with or
moved ahead of the write.

Background polling has a separate scheduling
policy.

Explicit writes may interrupt a background
polling cycle at a completed transfer boundary.

They must not interrupt an in-flight exchange.

Use fairness controls so sustained writes cannot
starve polling indefinitely.

An individual logical read that spans multiple
transactions is not necessarily a coherent
single-scan PLC snapshot.

Document this limitation in the public API.

### Connection recovery

Reconnect using bounded exponential backoff,
optionally with jitter.

Reconnection must respect operation deadlines
and explicit driver shutdown.

Pending reads may be retried according to a
bounded retry policy.

Writes may only be retried when it is established
that transmission never began, and when the
configured policy permits it.

An acknowledged or potentially transmitted write
must not be retried automatically.

The actor must not silently replay expired writes.

Do not automatically probe alternative memory
addressing conventions after communication errors.

### Connection events

Provide observable lifecycle transitions:

- Connecting.
- Initialized.
- Connection lost.
- Reconnecting.
- Connection restored.
- Closed.

Publish events without executing arbitrary user
callbacks inside the session actor.
## Live value cache

cache.py

Optional cache entries contain:

- Latest successful value.
- Acquisition timestamp.
- Last attempt timestamp.
- Current quality.
- Last communication error.

Keep metadata definitions separate from live values.

A failed read must not make an old value appear
fresh.

An old value may be retained with bad or uncertain
quality according to the configured cache policy.

## Diagnostics

diagnostics.py

Provide inexpensive counters and timing information.

Examples:

- Requests and responses.
- Bytes transmitted and received.
- Successful values decoded.
- Failed operations.
- Timeouts.
- Reconnects.
- Request latency.
- Last successful communication.
- Pending operations.

Use standard Python logging.

Packet logging is optional and disabled by default.

Diagnostic history must be bounded.

Avoid unnecessary per-request allocations
when diagnostics are disabled.

## Concurrency regression requirements

The test suite must include:

- Multiple synchronous threads sharing one driver.
- Multiple asyncio tasks sharing one driver.
- Concurrent independent PLC sessions.
- Multiple synchronous drivers sharing a runtime.
- No duplicate session initialization.
- No concurrent socket exchanges on one session.
- Correct sequence correlation.
- Queue capacity enforcement.
- Cross-thread submission backpressure.
- Operation deadlines including queue residence.
- Cancellation before transmission.
- Cancellation during response reception.
- Uncertain write handling.
- Write ordering across coalesced reads.
- Priority writes during background polling.
- Polling fairness under sustained write load.
- Subscription sharing and reference counting.
- Slow subscription consumers.
- Reconnection with active subscriptions.
- Runtime shutdown with pending operations.
- Repeated open and close cycles.
- No leaked threads, sockets or pending tasks.

Use deterministic synchronization primitives
rather than timing-sensitive sleeps wherever
practical.

Measure synchronous bridge overhead separately
from native asynchronous execution overhead.

The architecture must remain correct without
depending on interpreter-level serialization
of shared mutable Python objects.
## Packaging

Runtime requirements:

- Python 3.10 or newer.
- Python standard library only.

Build tooling is separate from runtime dependencies.

The public repository and all distribution
artifacts must remain independently usable.

Standard regression tests require no hardware,
private software or external services.

Use independently constructed synthetic packet
fixtures and a controlled loopback test endpoint.

## Deferred capabilities

- Native symbolic SRTP communication.
- Multi-block wire requests.
- Request pipelining.
- Controller discovery.
- Online variable database discovery.
- Complex controller-specific data structures.
- Validated multi-session pooling for one PLC.
- Strings and additional numeric types.
- Controller administration.

Introduce these only after establishing applicable
protocol evidence and compatibility requirements.
