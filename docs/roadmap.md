# Development roadmap

Current version: 0.1.0.dev0

Development follows independently testable milestones.

Completion means implementation and regression
validation, not merely creation of source files.

## Phase 0 - Foundation

- [x] Project objectives and initial README.
- [x] MIT license scaffold.
- [x] Public repository requirements.
- [x] Python package metadata.
- [x] Distribution exclusion rules.
- [x] Standard-library test runner.
- [x] Physical reference parser.
- [x] Initial protocol research document.
- [x] Hardware compatibility document.
- [x] Establish async-first architecture specification.
- [x] Record reviewed public source revisions, technical provenance findings and maintainer attestation.
- [x] Finalize copyright holder.
- [ ] Inspect built distribution contents.

Foundation validation:

13 address-parser tests passed.

## Phase 1 - Typed request definitions

- [x] Immutable data type registry.
- [x] BOOL normalization.
- [x] WORD and INT encoding.
- [x] Signed and unsigned 32-bit encoding.
- [x] REAL encoding.
- [x] Array encoding and decoding.
- [x] Immutable TagSpec.
- [x] Physical memory footprint calculation.
- [x] Type and memory-area validation.
- [x] Array-count notation.
- [x] Structured operation results.
- [x] Expanded exception hierarchy.

Defer byte-oriented public data types until their
addressing and storage semantics are explicit.

## Phase 2 - SRTP wire protocol

- [ ] Public protocol source inventory.
- [x] Independent initialization fixtures.
- [x] Short word-read request encoding.
- [x] Short word-read response decoding.
- [x] Short-response sequence correlation.
- [x] Short-response PLC status handling.
- [x] Word memory selectors.
- [x] Bounded base-frame length inspection.
- [x] Published discrete byte-selector inventory.
- [x] Published discrete bit-selector inventory.
- [x] Provisional aligned discrete-byte read encoding.
- [x] Local Boolean-range normalization.
- [x] Provisional extended read-response decoding.
- [ ] Hardware validation of discrete selector behavior.
- [ ] Native bit-selector read and write encoding.
- [ ] Hardware validation of extended response fields.
- [ ] Extended request encoding.
- [ ] Transfer-size validation.
- [ ] Malformed packet regression tests.

Research findings must distinguish public evidence,
synthetic validation and physical hardware evidence.

## Phase 3 - Async transport, sessions and runtime
Concurrency is foundational. The initial driver
must not be implemented as a blocking transport
with an asynchronous wrapper added afterward.

- [x] Native asyncio TCP transport.
- [x] Single-owner asynchronous read-session actor.
- [x] Explicit event-loop ownership.
- [x] Immutable physical read submission descriptors.
- [x] Bounded physical-operation admission.
- [x] Concurrent asynchronous read callers.
- [x] Physical read deadlines including queue residence.
- [x] Queued read expiration and cancellation.
- [x] Safe draining of abandoned active reads.
- [x] Concurrent independent read sessions.
- [x] Deterministic asynchronous session shutdown.
- [x] Safe exception delivery across task boundaries.
- [x] Bounded cross-thread read submission bridge.
- [x] Thread-safe physical-read execution foundation.
- [x] Shared multi-controller communication runtime.
- [x] Explicit runtime and session ownership.
- [x] Independent concurrent PLC sessions.
- [x] Global admission before event-loop submission.
- [x] Deadlines including cross-thread queue residence.
- [x] Session closure independent of queue capacity.
- [x] Concurrent runtime shutdown regression tests.
- [ ] Public synchronous logical-operation facade.
- [ ] Write-aware cross-thread completion semantics.
- [ ] Overall operation deadlines.
- [ ] Operation expiration and cancellation.
- [ ] Safe active-exchange cancellation.
- [x] Bounded reconnect backoff for physical reads.
- [ ] Connection lifecycle notifications.
- [ ] Deterministic driver and runtime shutdown.
- [ ] Concurrent caller stress tests.
- [ ] Thread, socket and task leak tests.

- [x] Configurable host and port.
- [x] Connection timeout.
- [x] Complete frame transmission.
- [x] Exact-length frame reception.
- [x] Complete wire-exchange deadlines.
- [x] Session initialization.
- [x] Session sequence allocation and rollover.
- [x] Initial asynchronous connection lifecycle.
- [ ] Context-manager support.
- [x] Bounded physical read retries.
- [x] Reconnection after transport or correlation failure.
- [ ] Thread-safe session access.
- [x] Fragmentation and coalescing tests.
- [x] Truncated and delayed response tests.
- [x] Active wire cancellation invalidates transport.
- [x] Transport task ownership regression tests.
- [x] Independent concurrent TCP transport tests.
- [ ] Self-contained loopback endpoint.

## Phase 4 - Basic driver
Initial public implementation validated:

- [x] Shared typed-read execution engine.
- [x] Native AsyncSrtpDriver read interface.
- [x] Thread-safe SrtpDriver read interface.
- [x] Synchronous and asynchronous context managers.
- [x] Mixed typed-reference reads.
- [x] Scalar and array result reconstruction.
- [x] Oversized word and discrete transfer splitting.
- [x] Multiword element boundary preservation.
- [x] Original request labels and normalized addresses.
- [x] Independent per-item error results.
- [x] Complete logical-array failure handling.
- [x] Shared read-batch deadlines.
- [x] Sync and async result parity tests.
- [x] Public driver usage documentation.
Both public interfaces must be functional before
this phase is considered complete.

- [ ] AsyncSrtpDriver.
- [ ] Thread-safe SrtpDriver facade.
- [ ] Shared request execution engine.
- [ ] Asynchronous context manager.
- [ ] Synchronous context manager.
- [ ] Concurrent callers sharing one session.
- [ ] Concurrent independent PLC sessions.

- [ ] Single-reference reads.
- [ ] Typed numeric reads.
- [ ] Individual Boolean reads.
- [ ] Contiguous register reads.
- [ ] Packed Boolean reads.
- [ ] Array reads.
- [ ] Public Result objects.
- [ ] Consistent single and multiple read behavior.
- [ ] Local service-error handling.
- [ ] Controller profile configuration.
- [ ] Initial communication statistics.

## Phase 5 - Writes

- [ ] Explicit write authorization.
- [ ] Word writes.
- [ ] Multiword numeric writes.
- [ ] Native bit writes.
- [ ] Neighbor-preserving discrete writes.
- [ ] Extended writes.
- [ ] Acknowledgment validation.
- [ ] Optional readback verification.
- [ ] Explicit uncertain write outcomes.
- [ ] Partial bulk-write results.
- [ ] No automatic uncertain-write retries.

### Short write codec checkpoint

- [x] Public-source short register-write research.
- [x] Immutable physical word-write descriptor.
- [x] Short 16-bit register-write encoding.
- [x] Short 32-bit register-write encoding.
- [x] Provisional short acknowledgment decoding.
- [x] PLC write-service status preservation.
- [x] Invalid and unsupported transfer rejection.
- [x] Independent synthetic write-codec fixtures.
- [x] Write transmission-state tracking.
- [x] Session-level write execution.
- [x] Default-disabled session write authorization.
- [x] Internal write receipts and terminal outcomes.
- [x] Pre-transmission cancellation and deadline checks.
- [x] Uncertain write completion handling.
- [x] No automatic physical write retries.
- [x] Active and queued write shutdown tests.
- [x] Public write authorization and execution interface.
- [x] Public synchronous scalar register writes.
- [x] Public asynchronous scalar register writes.
- [x] Write-aware logical admission.
- [x] Write cancellation with settled result.
- [x] Cancellation outcome preservation across asyncio tasks.
- [x] Cancellation outcome preservation through asyncio.gather.
- [x] Write-aware runtime shutdown.
- [x] Pending synchronous completion handles.
- [x] Optional independent write readback verification.
- [x] Driver-wide and individual verification settings.
- [x] Byte-exact verification including REAL values.
- [x] Preservation of acknowledged but unverified outcomes.
- [x] Verification-aware cancellation and ordering barriers.
- [x] No automatic write replay after verification failure.
- [ ] Hardware write acknowledgment validation.
- [ ] Extended write transfer validation.
- [x] Public-source native marker-bit write research.
- [x] Native single-bit M-memory codec.
- [x] Public synchronous and asynchronous marker writes.
- [x] Shared write lifecycle for word and bit descriptors.
- [x] Requested-bit-only verification.
- [x] Synthetic neighboring-bit preservation tests.
- [x] No implicit byte read-modify-write.
- [ ] Physical-controller native bit-write validation.
- [ ] Additional authorized discrete write areas.
- [ ] Boolean-array write validation.
### Logical scheduling foundation

- [x] Bounded FIFO logical-operation admission.
- [x] Complete public read-batch serialization.
- [x] Logical admission deadlines.
- [x] Immediate cancelled-waiter capacity recovery.
- [x] Cancellation-safe admission handoff.
- [x] Queued logical operation shutdown.
- [x] Synchronous and asynchronous ordering tests.
- [x] Write-aware active-operation lifecycle.
- [x] Write barriers retained until outcome settlement.
- [ ] Dynamic read coalescing within ordering segments.
- [ ] Background polling priority and fairness.
## Phase 6 - Compiled request planner
Initial offline planner checkpoint:

- [x] Immutable reusable read plan representation.
- [x] Complete logical-range validation.
- [x] Adjacent and overlapping range merging.
- [x] Duplicate physical acquisition elimination.
- [x] Configurable gap-aware merging.
- [x] Physical payload limit enforcement.
- [x] Discrete byte alignment.
- [x] Multiword element boundary preservation.
- [x] Mixed-type physical block reconstruction.
- [x] Original application result mappings.
- [x] Expected transfer and payload statistics.
- [x] Offline planner regression tests.
- [x] Public driver compile_read interface.
- [x] Standalone read-plan compilation.
- [x] Public synchronous and asynchronous plan execution.
- [x] Independent acquisition state per execution.
- [x] Merged-block failure propagation.
- [x] Physical payload compatibility checks.
- [x] Incomplete-array result protection.
- [x] Concurrent immutable plan reuse.
- [x] Logical write barriers across compiled reads.
- [x] Optimized ordinary multi-tag read execution.
- [x] Explicit unoptimized diagnostic mode.
- [x] Lightweight single-request execution path.
- [x] Per-call gap merging configuration.
- [x] Per-call bounded failure isolation configuration.
- [x] Optimized and unoptimized result parity tests.
- [x] Optional bounded merged-block failure isolation.
- [x] Explicit eligible PLC service status policy.
- [x] Per-execution fallback submission budget.
- [x] Duplicate fallback footprint elimination.
- [x] Nonrecursive fallback execution.
- [x] Original deadline and write barrier preservation.
- [ ] Hardware-validated fallback status profiles.
- [ ] Controller-profile-aware plan compatibility.
- [x] Offline composition of compatible immutable plans.
- [x] Reuse of normalized application request items.
- [x] Independent caller result partitioning.
- [x] Composition compatibility and size limits.
- [x] Initial measured pre-coalescing baseline.
- [x] Initial opt-in live read grouping.
- [x] FIFO ordering segment admission.
- [x] Identical compiled plan acquisition fast path.
- [x] Independent caller deadlines and cancellation.
- [x] Original caller capacity accounting.
- [x] Initial live write-barrier regression tests.
- [x] Read-group shutdown lifecycle audit.
- [x] Explicit draining of internally owned group tasks.
- [x] Group abandonment and saturation stress tests.
- [x] Group caller and request limit tests.
- [x] Dynamic cross-caller read coalescing, opt-in.
- [x] Standalone synthetic performance benchmark runner.
- [x] Offline compilation overhead measurement.
- [x] Optimized and unoptimized acquisition benchmarks.
- [x] Precompiled plan reuse benchmarks.
- [x] Concurrent caller and shared-runtime benchmarks.
- [x] Observed physical transaction count validation.
- [x] Configurable synthetic response delay.
- [x] Reproducible JSON benchmark output.
- [ ] Hardware throughput and latency benchmarks.
- [x] Synthetic dynamic coalescing performance comparison.
- [x] Evaluate initial grouping overhead and default policy.
- [x] Retain opt-in coalescing based on measured trade-offs.
The planner supports static plans and dynamic
coalescing of independent queued operations.

- [ ] Dynamic read coalescer.
- [ ] Duplicate acquisition sharing across callers.
- [ ] Independent deadline handling.
- [ ] Preservation of write ordering barriers.
- [ ] No artificial batching delay by default.
- [ ] Coalescing stress and throughput benchmarks.

- [ ] Physical footprint planning.
- [ ] Duplicate request elimination.
- [ ] Overlapping range merging.
- [ ] Contiguous range merging.
- [ ] Configurable gap merging.
- [ ] Aligned Boolean block optimization.
- [ ] Maximum transfer-size splitting.
- [ ] Immutable ReadPlan.
- [ ] Precomputed response extraction.
- [ ] Original result ordering.
- [ ] Partial read failure handling.
- [ ] Overall operation deadlines.
- [ ] Plan/profile compatibility validation.
- [ ] Reuse across reconnects.
- [ ] Planning and throughput benchmarks.

## Phase 7 - Symbolic catalogs

- [x] Immutable TagCatalog.
- [x] Portable gecomm CSV import.
- [x] Case-insensitive symbolic name resolution.
- [x] Direct symbolic synchronous and asynchronous reads.
- [x] Direct symbolic scalar writes.
- [x] Symbolic compiled plans.
- [x] Mixed physical and symbolic acquisition.
- [x] Original symbolic result labels.
- [x] Array metadata.
- [x] Physical alias handling.
- [x] Descriptions.
- [x] Ambiguous definition detection.
- [x] Symbolic and physical request collision protection.
- [x] Catalog metadata conflict validation.
- [x] Initial PME 8.60 AllVars.xml variable import.
- [x] Explicit import diagnostics and strict loading.
- [x] Physical reference and datatype validation.
- [x] One-dimensional arrays and explicit nested elements.
- [x] Duplicate definition rejection.
- [x] Offline import inspection utility.
- [ ] Additional PME version and export validation.
- [x] Initial PME 8.60 AllVars.csv variable import.
- [x] Shared XML and CSV definition validation.
- [x] Flat array element and parent validation.
- [x] Explicit legacy CSV encoding selection.
- [x] Unsupported address qualifier rejection.
- [x] Synthetic XML and CSV parity tests.
- [x] Cross-format catalog comparison utility.
- [x] Initial actual export parity check.
- [x] Symbolic array element and slice syntax.
- [x] Explicit element and range derivation.
- [x] Native datatype width-aware array offsets.
- [x] Explicit child conflict detection.
- [x] Incomplete-import derivation restrictions.
- [x] Deterministic catalog definition fingerprints.
- [x] Portable CSV export and round-trip validation.
- [x] Consistent explicit array-element name validation.
- [ ] Additional metadata formats as required.

## Phase 8 - Managed polling and subscriptions
The core session scheduler is already available
from earlier phases. This phase expands its
application-facing polling and subscription services.
Delivery foundation implemented:

- [x] Immutable subscription configuration.
- [x] Initial acquisition delivery policy.
- [x] Independent value and status filtering.
- [x] Absolute numeric and array deadbands.
- [x] Bounded latest and FIFO delivery buffers.
- [x] Explicit drop-oldest and drop-newest policies.
- [x] Delivery and consolidation counters.
- [x] Cancellation-safe single-consumer waiting.
- [x] Slow-consumer and shutdown buffer tests.

The remaining checklist tracks integration of
these primitives with the polling manager,
public driver methods and communication runtime.

- [x] Native asynchronous subscription iterator.
- [x] Explicit asynchronous subscription lifecycle.
- [x] Compiled acquisition plan reuse per subscription.
- [x] Bounded active subscription registration.
- [x] Driver-owned acquisition task shutdown.
- [x] Independent subscription cancellation.
- [x] Synchronous subscription interface.
- [x] Blocking subscription iterator and timed delivery wait.
- [x] Shared runtime ownership and shutdown integration.
- [x] Separate consumer-wait admission.
- [x] Synchronous cache and diagnostics inspection.
- [x] Synchronous loopback SRTP integration tests.
- [x] Shared acquisition membership and interest tracking.
- [x] Initial value delivery.
- [x] Value-change filtering.
- [x] Quality-change filtering.
- [x] Numeric deadbands.
- [x] Latest-value delivery.
- [x] Bounded FIFO delivery.
- [x] Explicit overflow policies.
- [x] Dropped and consolidated update counters.
- [x] Nonblocking subscription delivery.
- [x] Consumer delivery decoupled from acquisition.
- [x] Reconnection with active subscriptions.
- [x] Slow-consumer regression tests.
- [x] Deterministic unsubscribe.

- [x] Dynamic polling groups through subscription lifecycle.
- [ ] Optional standalone Poller facade (deferred).
- [x] Independent group intervals.
- [x] Polling plan reuse.
- [x] Shared acquisition of compatible simultaneously due groups.
- [x] Bounded shared-plan cache.
- [x] Single coordinated polling scheduler per driver.
- [x] Loopback SRTP subscription integration tests.
- [x] Separate bounded background admission slot.
- [x] Block-boundary foreground priority.
- [x] Bounded foreground grants while polling waits.
- [x] Foreground FIFO ordering preserved.
- [x] Background deadline and cancellation tests.
- [x] Loopback foreground-read priority validation.
- [x] Request-boundary write prioritization.
- [x] Bounded polling fairness under foreground load.
- [x] Bounded operation queues.
- [x] Expiration and cancellation.
- [x] Foreground coalescing with active polling.
- [x] Polling deadline expiration before transmission.
- [x] Loopback write-priority validation.
- [x] Write verification ordering with active polling.
- [x] Uncertain-write recovery without replay.
- [x] Expired and cancelled write transmission prevention.
- [x] Reference-counted typed live value cache.
- [x] Separate latest and last-good results.
- [x] Monotonic data freshness snapshots.
- [x] Cache updates independent of delivery filtering.
- [x] Bounded retained-value element reservations.
- [x] Connection recovery.
- [x] Polling acquisition and planning diagnostics.
- [ ] Optional cached acquisition reuse policy (deferred).
- [x] Sustained managed-polling benchmark runner.
- [x] Overlapping subscription workload.
- [x] Concurrent verified-write latency measurement.
- [x] Slow-consumer latest-value workload.
- [x] Independent asynchronous session scaling workload.
- [x] Initial sustained-polling smoke measurements.
- [x] Initial managed-polling results documented.
- [x] Sustained bounded FIFO overflow accounting.
- [x] Repeated synthetic connection-failure recovery workload.
- [x] Dynamic subscription registration churn workload.
- [x] Cache and reservation cleanup validation.
- [x] Benchmark shutdown task retirement validation.
- [x] Optional Python allocation tracing.
- [x] Initial sustained-load and recovery benchmarks.
- [ ] Extended-duration and cross-platform stability measurements.

## Initial alpha release scope

The initial alpha release focuses on conventional
physical-reference SRTP communication.

The implemented subscription interface serves
dynamic polling applications without requiring
an additional standalone Poller abstraction.

The following capabilities are deferred until
a demonstrated requirement or validated protocol
evidence justifies them:

- Standalone Poller facade.
- Optional reuse of previously acquired cached values.
- Extended block and array writes.
- Advanced multi-block protocol services.
- Native controller-side symbolic services.
- Request pipelining.

Release preparation prioritizes documentation,
source provenance, distribution inspection,
clean installation and physical-controller testing.

Synthetic regression success does not imply
hardware acceptance.
## Phase 9 - Advanced SRTP research

This phase is capability-driven.

Its features are not required for classic
Series 90 support.

- [ ] Investigate physical multi-block services.
- [ ] Investigate PACSystems symbolic services.
- [ ] Establish multi-block request layouts.
- [ ] Establish per-block response layouts.
- [ ] Validate per-block error semantics.
- [ ] Determine controller-specific block limits.
- [ ] Investigate multi-block write support.
- [ ] Research request pipelining.
- [ ] Validate multiple outstanding transactions.
- [ ] Research multiple sessions to one PLC.
- [ ] Validate controller connection limits.
- [ ] Research additional data types.
- [ ] Independently validate any implemented services.
- [ ] Add explicit capability-profile support.

Maintain conventional contiguous block reads as
the portable baseline.

Do not assume the existence of a CIP-style
multiple-service request on every SRTP controller.

## Phase 10 - Hardware acceptance
- [x] Explicit read-only hardware acceptance utility.
- [x] Bounded physical reference selection.
- [x] Operator-supplied controller metadata.
- [x] Compiled and ordinary acquisition comparison.
- [x] Optional known-memory expected-value checks.
- [x] Endpoint and memory-value omission from reports.
- [x] Synthetic acceptance utility regression tests.

The acceptance utility is implemented and
synthetically validated. Physical hardware
acceptance remains outstanding.

Acceptance testing may begin earlier as hardware
becomes available.

- [ ] Series 90-30.
- [ ] Series 90-70.
- [ ] VersaMax.
- [ ] PACSystems RX3i.
- [ ] PACSystems RX7i.
- [ ] Validate supported reference areas.
- [ ] Validate transfer limits.
- [ ] Validate numeric representations.
- [ ] Validate discrete transfer conventions.
- [ ] Validate write acknowledgment behavior.
- [ ] Measure physical polling performance.
- [ ] Record controller and firmware profiles.

Use authorized test controllers and designated
test memory.

Synthetic tests do not replace hardware acceptance.

## Phase 11 - Publication
- [x] Explicit public source inventory.
- [x] Package version consistency audit.
- [x] Deterministic source inventory digest.
- [x] Clean staging and distribution audit utility.
- [x] Distribution metadata and content validation logic.
- [x] Source staging and audit regression tests.
- [x] Standard-library source ZIP export.
- [x] Exact exported source inventory validation.
- [x] Deterministic source ZIP member metadata.
- [x] Source export checksum and overwrite protection.
- [x] Desktop build handoff documentation.
- [ ] Execute desktop wheel and source distribution build.
- [ ] Validate actual distribution contents and installation.

- [ ] Complete public API documentation.
- [ ] Complete usage examples.
- [ ] Verify third-party source provenance.
- [x] Finalize copyright notices (subject to any subsequently identified third-party incorporation).
- [ ] Verify public package name availability.
- [ ] Verify clean-source installation.
- [ ] Build universal wheel.
- [ ] Inspect wheel and source distribution.
- [ ] Verify no private or confidential resources.
- [ ] Run tests from a clean checkout.
- [ ] Validate Windows.
- [ ] Validate Linux.
- [ ] Validate macOS.
- [ ] Validate Pythonista.
- [ ] Publish hardware compatibility matrix.
- [ ] Establish release version and changelog.

## Performance measurements
Concurrency measurements must distinguish:

- Native asyncio execution.
- Synchronous bridge overhead.
- Single-session concurrent submission.
- Multi-controller throughput.
- Dynamic coalescing effectiveness.
- Subscription sharing effectiveness.
- Write scheduling latency.
- Queue saturation and recovery.
- Slow-consumer behavior.
- Runtime shutdown overhead.

Measure independently:

- Application values per second.
- SRTP requests per second.
- Single-transfer latency.
- Complete polling-cycle latency.
- Transfer payload throughput.
- Compiled-plan execution overhead.
- Write scheduling latency.
- Reconnection time.
- Memory usage.

Distinguish synthetic, loopback and hardware
measurements.

Do not optimize away correctness checks without
measuring the impact and establishing safety.

## Release principles

Correctness first.

No mandatory native binaries.

No private dependencies.

No unsupported hardware compatibility claims.

No silent write uncertainty.

No unnecessary public API changes.
