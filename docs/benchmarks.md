# Performance benchmarks

The benchmark runner measures gecomm using
independent synthetic loopback TCP endpoints.

Run it separately from the regression tests.

No physical PLC is contacted.

No third-party Python package is required.

## Quick run

    python run_benchmarks.py --tags 64 --iterations 5

## CPU and loopback baseline

    python run_benchmarks.py --tags 256 --iterations 20

## Simulated communication latency

    python run_benchmarks.py --tags 256 --iterations 10 --latency-ms 1

The configured latency is an artificial response
delay at the synthetic peer.

It is not a precise simulation of network RTT
or controller processing behavior.

The actual delay is also affected by the
operating system and asyncio timer resolution.

## Larger acquisition group

    python run_benchmarks.py --tags 2000 --iterations 5 --latency-ms 1

Large unoptimized acquisitions may take
substantially longer than compiled acquisitions.

Use --operation-timeout to adjust the maximum
operation budget if required.

## Shared runtime scaling

    python run_benchmarks.py --tags 256 --callers 8 --iterations 20

The runner compares concurrent callers sharing
one session with independent controller sessions
sharing one synchronous communication runtime.

## JSON output

    python run_benchmarks.py --json benchmark-results.json

Save results from before and after scheduler
changes using the same arguments.

Record the Python version, device, operating
system and benchmark configuration.

## Measured cases

- Contiguous offline compilation.
- Sparse offline compilation without gap merging.
- Sparse offline compilation with gap merging.
- Asynchronous scalar acquisition.
- Asynchronous unoptimized multi-tag acquisition.
- Asynchronous automatic optimization.
- Asynchronous precompiled execution.
- Sparse compiled execution with and without gaps.
- Concurrent asynchronous callers on one session.
- Synchronous scalar acquisition.
- Synchronous precompiled execution.
- Concurrent synchronous callers on one session.
- Independent sessions on a shared runtime.

## Metrics

Median and p95 durations are measured per
complete application acquisition or concurrent
acquisition group.

Physical transaction counts are observed from
the synthetic endpoint, not merely estimated.

The reported value throughput includes duplicate
logical results and is not necessarily the number
of unique physical memory locations acquired.

Offline compilation cases report no acquired
value throughput.

For concurrent cases, duration includes completion
of every caller in the measured group.

The synchronous cases include the benchmark
harness's asyncio.to_thread overhead.

The same harness is used for synchronous
single-session and multi-session comparisons.

The measured interval excludes initial session
warmup and post-acquisition correctness checks.

Every acquisition is checked for successful
results and the expected memory values.

A correctness error causes the benchmark to fail.

The runner also verifies expected physical
transaction counts for the current static
execution architecture.

Dynamic cross-caller coalescing can be enabled with
the --coalesce-reads option.

For example:

    python run_benchmarks.py --tags 256 --iterations 10 --latency-ms 1 --coalesce-reads

Repeat the same configuration without this option
to compare the static and dynamic schedulers.

For grouped identical-plan concurrency cases,
the runner permits the valid range of physical
transaction counts between one acquisition per
group and independent acquisitions per caller.

Other cases retain their exact expected
transaction counts.

All logical results must still match the
expected memory values.

Thread arrival timing may affect grouping
efficiency in synchronous benchmarks.

## Initial measured baseline

Recorded December 15, 2026, before dynamic
cross-caller read coalescing.

Python 3.10.4, iOS 27.2.1, iPhone18,2.

Both configurations used a maximum physical
payload of 1024 bytes and four concurrent callers.

Each configuration had five measured iterations.

Median acquisition durations in milliseconds:

| Benchmark | 64 tags, no delay | 256 tags, 1 ms delay |
|---|---:|---:|
| Compile contiguous | 0.439 | 1.665 |
| Compile sparse, no gap | 0.661 | 1.942 |
| Compile sparse, 2-byte gap | 0.409 | 1.675 |
| Async scalar | 0.189 | 1.396 |
| Async unoptimized | 12.057 | 558.772 |
| Async automatic | 0.988 | 8.275 |
| Async precompiled | 0.547 | 3.627 |
| Async sparse, no gap | 11.833 | 563.843 |
| Async sparse, 2-byte gap | 0.550 | 6.794 |
| Async concurrent, one session | 2.348 | 13.429 |
| Sync scalar | 0.294 | 1.627 |
| Sync precompiled | 0.643 | 3.406 |
| Sync concurrent, one session | 2.608 | 13.268 |
| Sync shared runtime, multiple sessions | 2.228 | 7.678 |

Automatic optimization reduced physical read
counts from 64 or 256 to one for contiguous
register acquisitions.

The four-caller concurrency benchmarks used
four physical transactions per measured group.

Median unoptimized-to-precompiled speed ratios
were 22.04x and 154.07x, respectively.

All benchmark acquisitions returned the expected
values and physical transaction counts.

These are initial synthetic measurements,
not hardware-controller performance claims.

The sample count is insufficient for robust
tail-latency conclusions.
## Initial dynamic coalescing comparison

Recorded December 15, 2026 using the same
synthetic benchmark configurations as the
initial static scheduling baseline.

Median durations in milliseconds:

| Benchmark | 64 tags disabled | 64 tags enabled | 256 tags disabled | 256 tags enabled |
|---|---:|---:|---:|---:|
| Async scalar | 0.189 | 0.344 | 1.396 | 1.606 |
| Async automatic | 0.988 | 1.193 | 8.275 | 10.661 |
| Async precompiled | 0.547 | 0.762 | 3.627 | 4.226 |
| Async concurrent | 2.348 | 1.355 | 13.429 | 6.887 |
| Sync scalar | 0.294 | 0.387 | 1.627 | 1.812 |
| Sync precompiled | 0.643 | 0.876 | 3.406 | 3.953 |
| Sync concurrent | 2.608 | 2.185 | 13.268 | 8.950 |
| Sync independent sessions | 2.228 | 2.889 | 7.678 | 11.381 |

The enabled async concurrency benchmarks used
one physical transaction per four-caller group.

The enabled synchronous concurrency benchmarks
averaged two physical transactions per group.

Static scheduling used four in both cases.

Coalescing reduced concurrent acquisition duration
but increased isolated request overhead.

The default remains disabled.

Enable it when independent consumers frequently
submit compatible concurrent requests to one PLC.

Stable single-consumer polling groups can use
explicit compiled plans without dynamic grouping.

These comparisons use separate benchmark runs
with five measured iterations each.

They are indicative synthetic measurements rather
than controlled statistical performance claims.
## Sustained managed polling

The separate polling benchmark exercises the
complete subscription acquisition scheduler.

    python run_polling_benchmarks.py

Each session maintains three overlapping
subscription groups.

Two groups use the configured polling interval.
The third uses twice that interval and has no
active delivery consumer.

Change-only filtering is disabled so successful
unchanged acquisitions remain measurable.

The third group's bounded latest-value buffer
exercises update consolidation when consumers
do not keep up with acquisition.

By default, concurrent verified scalar writes
are submitted to separate synthetic registers.

No physical controller is contacted.

### Example configurations

Small polling workload:

    python run_polling_benchmarks.py --tags 100

Larger polling workload:

    python run_polling_benchmarks.py --tags 1000 --interval 0.1

Six thousand logical subscription positions:

    python run_polling_benchmarks.py --tags 2000 --interval 0.1

Independent concurrent sessions:

    python run_polling_benchmarks.py --tags 256 --sessions 4

Polling without concurrent writes:

    python run_polling_benchmarks.py --write-interval 0

Longer write-latency measurement:

    python run_polling_benchmarks.py --duration 60 --json polling-results.json

### Measurement semantics

The tag count is per subscription group.
Each session has three groups, with partially
overlapping physical addresses.

All measured values are individual scalar
register results, not array-result positions.

Sessions are connected before timing begins.
Subscription plans are also compiled beforehand.

The measurement includes initial subscription
registration, acquisition scheduling,
communication, result reconstruction, cache
updates and consumer validation overhead.

The measurement interval may exceed the
requested duration while admitted verified
writes finish.

Every delivered value and final cached value
is checked against the independent synthetic
memory implementation.

Every benchmark write must be acknowledged
and successfully verified.

The benchmark reports physical read and write
request counts, including verification reads.

Polling plan savings are separate from observed
wire transaction counts.

One acquisition may still be in progress at
the measurement boundary. Its partial wire
traffic can be counted before its logical
results have been completed.

The synthetic peer retains counters rather than
an expanding request history.

Multiple-session measurements use independent
connections to a shared synthetic endpoint on
the same asyncio loop.

They measure concurrency and client scheduling,
not physical controller isolation or separate
network paths.

Write latency includes admission, transmission,
acknowledgment and verification.

Short runs are smoke tests and initial throughput
measurements, not reliable p99 estimates.

Sustained FIFO overflow, explicit recovery
benchmarks and long-duration memory and resource
measurements are separate workloads.
### Initial managed-polling measurements

Recorded December 16, 2026.

Python 3.10.4, iOS 27.2.1, iPhone18,2.
Maximum payload: 1024 bytes.
Artificial response delay: 1 ms.
Verified write interval: 100 ms per session.

| Logical positions | Sessions | Fast interval | Results/sec | Wire transactions/sec | Median write ms | p95 write ms |
|---:|---:|---:|---:|---:|---:|---:|
| 300 | 1 | 50 ms | 4083.1 | 39.3 | 4.956 | 47.145 |
| 3000 | 1 | 100 ms | 24970.2 | 59.3 | 3.582 | 15.367 |
| 6000 | 1 | 100 ms | 49913.6 | 99.8 | 3.718 | 4.097 |
| 3072 | 4 | 50 ms | 50459.5 | 197.1 | 3.492 | 3.895 |

All four workloads passed correctness validation.

The 6000-position workload completed 150000 logical
results, with 240 polling reads, 30 writes and
30 verification reads.

Both fast subscriptions completed 30 acquisitions.
The slower subscription completed 15 acquisitions.

The unconsumed subscription consolidated 28000
results while retaining 2000 pending results.

The four-session workload completed 151552 logical
results and 120 verified writes.

These measurements represent synthetic loopback
performance, not physical controller throughput.

The runs lasted approximately two or three seconds.
Tail-latency estimates are preliminary, and the
smallest workload exhibited substantial scheduling
jitter.
### Sustained FIFO overflow

    python run_polling_benchmarks.py --duration 5 --slow-fifo-capacity 4

The unconsumed group retains up to four pending
batches using the drop-oldest FIFO policy.

The benchmark checks exact pending, dropped and
consolidated result counts.

A zero FIFO capacity selects the original
latest-value delivery workload.

### Recovery and registration churn

    python run_polling_recovery.py

The recovery workload deliberately closes a
synthetic connection during an acquisition.

It verifies failed-result delivery, retention of
last-good values, reconnection, restored quality
and successful acquisition without subscription
recreation.

Physical read retries are disabled to expose
the failure and subsequent recovery separately.

The churn workload retains a persistent
subscription while repeatedly registering,
acquiring and removing overlapping groups.

Cache reference counts and delivery reservations
must return to their baseline after every removal.

All registrations, cached definitions, plan cache
entries and reservations must be released when
the final subscription is removed.

The runner checks for unfinished benchmark tasks
following driver and endpoint shutdown.

Optional Python allocation tracing:

    python run_polling_recovery.py --cycles 100 --memory

Allocation tracing begins after warmup. Measurements
are taken after garbage collection at periodic
churn boundaries.

These are Python-traced allocations, not total
process resident memory or native socket memory.

Allocation measurements include the test harness.
They are diagnostic rather than strict memory
leak detection thresholds.
### Initial recovery and resource stability measurements

Recorded December 16, 2026 using Python 3.10.4
on iOS 27.2.1, iPhone18,2.

The five-second FIFO workload used three groups
of 256 scalar references.

The unconsumed group completed 45 acquisitions.
Its configured FIFO capacity was four batches.

| FIFO measurement | Observed |
|---|---:|
| Accepted results | 11520 |
| Dropped batches | 41 |
| Dropped results | 10496 |
| Pending batches | 4 |
| Pending results | 1024 |
| Consolidated results | 0 |

All overflow accounting checks passed.

Ten deliberately interrupted synthetic connections
recovered successfully.

Median recovery time was 23.687 ms.
Maximum recovery time was 25.234 ms.

The churn workload created and removed 100 groups
of 256 references while preserving an overlapping
persistent subscription.

Allocation tracing samples after garbage collection:

| Completed churn cycles | Current bytes | Peak bytes |
|---:|---:|---:|
| 25 | 354649 | 910630 |
| 50 | 366296 | 922685 |
| 75 | 418210 | 1218082 |
| 100 | 409082 | 1218082 |

All cache definitions, registration reservations
and benchmark tasks were released at shutdown.

These measurements demonstrate correct bounded
delivery and cleanup behavior in the tested
workload.

The allocation samples do not establish absence
of a long-duration memory leak.
## Interpretation

Performance measurements are not regression
pass/fail timing thresholds.

Absolute durations depend on CPU load, Python
implementation, operating system, timer resolution
and synthetic peer overhead.

A small sample count produces unstable p95
measurements. Use a larger iteration count
for meaningful tail-latency comparisons.

Synthetic peer request logging introduces some
allocation and bookkeeping overhead.

Loopback results do not establish actual GE
controller throughput, supported payload sizes
or communication performance under PLC scan load.

Hardware benchmarks will be maintained separately.

The initial synthetic benchmark runner intentionally
does not exercise live writes.