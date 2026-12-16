# Compiled read planning

The compiled planner transforms immutable typed
application references into physical read blocks.

Compilation requires no active PLC connection.

Compilation and execution are available through
both public drivers.

The standalone compile_read function is also
available from the gecomm package.

## Public API

Synchronous usage:

    from gecomm import SrtpDriver

    with SrtpDriver("192.168.1.10") as plc:
        plan = plc.compile_read(
            "%R100",
            "%R101",
            "%R102",
        )

        results = plc.execute(plan)

Native asynchronous usage:

    plan = plc.compile_read(
        "%R100",
        "%R101",
    )

    results = await plc.execute(plan)

The compiler is synchronous and performs no
network communication.

Driver compilation uses the configured physical
session payload limit.

Standalone compile_read supports an explicit
max_payload option.

Execution checks actual compiled block sizes
against the target session's payload limit.

A plan compiled with a larger maximum can
still execute on a smaller-capacity session
if every actual block fits.

The return shape matches read(): one request
returns Result, multiple requests return a list.

Each execution acquires fresh values.

Inspect plan.statistics to compare expected
optimized and unoptimized physical transfer cost.

Ordinary public multi-tag read() calls use
the compiled optimizer by default.

An explicit optimize=False selects individual
logical acquisition without cross-tag merging.

Single-request calls retain the lightweight
individual execution path when no planner-specific
options are supplied.

Explicit compile_read() and execute() avoid
recompilation on every repeated acquisition.

## Compiled execution failure policy

A failed physical block fails all unresolved
logical items depending on that block.

Completed unrelated results remain successful.

Incomplete arrays never return partial values.

Subsequent blocks are skipped when all their
dependent logical items have already failed.

By default, the executor does not automatically
split and retry a failed merged block.

Optional bounded failure isolation is available.

Normal session read retry rules still apply.

The full compiled execution retains logical
admission, including all physical reads.

The original operation deadline applies to
queue residence and acquisition.

Concurrent executions use independent result
buffers and never mutate the shared plan.
## Optional merged-block failure isolation

A compiled read plan can specify:

- fallback_reads: additional read submission budget.
- fallback_statuses: permitted PLC major/minor pairs.

Fallback is disabled by default.

Both options must be explicitly supplied to enable it.

The budget is limited to 64 additional read
submissions per complete plan execution.

The budget resets on each execution.

Example using a synthetic test status:

    plan = plc.compile_read(
        "%R100",
        "%R102",
        merge_gap_bytes=2,
        fallback_reads=4,
        fallback_statuses=((1, 7),),
    )

The status pair in this example is used in
synthetic tests. It is not a hardware error-code
recommendation.

Select actual eligible status pairs using validated
controller-specific service status documentation.

Only correlated PLCServiceError responses with
explicitly permitted status pairs trigger isolation.

Transport failures, malformed responses,
cancellation and operation deadlines do not
trigger isolation.

The executor reconstructs original application
fragment footprints without optional gap bytes.

Identical physical footprints share a fallback
read even if several application results depend
on those bytes.

A candidate identical to the failed original
physical block is not reissued by isolation.

The fallback policy does not recursively split
a failed original application fragment.

Each fallback read shares the original operation
deadline and logical ordering barrier.

If its budget or deadline prevents a fallback,
the original service error is preserved for
the affected unresolved items.

If a fallback is attempted and fails, its
actual operational error is retained.

Successful unrelated results remain valid.

The fallback budget counts additional session
read submissions, not exact TCP transmissions.

Ordinary configured session read retries may
increase the actual number of wire transactions.

Plan statistics describe the successful path
and exclude fallback attempts.

Fallback never retries or transmits writes.
## Automatic optimization

Ordinary multi-tag reads are optimized by default.

    results = plc.read(
        "%R100",
        "%R101",
        "%R102",
    )

These three adjacent registers can share
one physical acquisition.

To compare against individual reads:

    results = plc.read(
        "%R100",
        "%R101",
        "%R102",
        optimize=False,
    )

Unoptimized execution preserves application
request acquisition order.

Optimized execution may reorder physical reads,
but returned logical results always preserve
the original request order.

The optimizer can cause multiple logical results
to share the same physical acquisition and
therefore the same physical failure.

Optional gap merging and failure isolation
are available directly on read().

They remain disabled by default.

Supplying nondefault gap or isolation options
with optimize=False is a configuration error.

Single-request calls bypass compilation when
planner-specific options are not needed.

This avoids unnecessary sorting and allocation
for ordinary scalar and individual array reads.

For repeated polling, compile the stable request
group once and reuse execute(plan).

Automatic read optimization does not cache
plans or acquired PLC values.

Separate public read calls are not dynamically
coalesced by this implementation.
## Compilation stages

1. Normalize typed application requests.
2. Preserve invalid requests in their original positions.
3. Validate complete logical address ranges.
4. Split oversized individual requests.
5. Align discrete reads to physical byte boundaries.
6. Sort compatible physical memory ranges.
7. Combine eligible ranges within the payload limit.
8. Build immutable application result mappings.

A ReadPlan contains immutable request items,
physical blocks, result fragments and statistics.

It contains no sockets, sequence identifiers,
mutable acquisition buffers or live values.

The same plan may be reused for repeated polling.

## Merging policy

Compatible overlapping and adjacent physical ranges
may share one physical memory transfer.

Duplicate application requests retain independent
result positions but may share the acquired bytes.

Different physical memory areas never merge.

Mixed application data types may share a physical
block when their physical ranges are compatible.

The initial algorithm sorts physical spans and
greedily merges compatible ranges.

It is deterministic and conservative.

It does not guarantee a globally minimal number
of physical transfers.

Existing application fragments are not split merely
to fill the remaining space in a physical block.

This preserves multiword element boundaries,
although overlapping oversized requests may
occasionally require redundant physical reads.

## Gap-aware merging

merge_gap_bytes defaults to zero.

No unrequested gap bytes are added by default.

Discrete acquisitions necessarily read complete
physical bytes, including neighboring bits.

An explicitly configured positive gap threshold
permits nearby ranges to share a transfer.

For word memory, a one-register gap is two bytes.

For discrete memory, gaps are measured between
aligned physical byte ranges.

The gap threshold applies to each successive
physical gap rather than the aggregate number
of unrequested bytes in a block.

The maximum physical payload still applies.

Gap merging can reduce round trips while
increasing transferred payload bytes.

It can also encounter inaccessible intermediate
memory that separate acquisitions would avoid.

Controller-specific memory limits and restricted
ranges will require capability-aware planning.

## Result reconstruction

Each fragment identifies:

- Original application request index.
- Destination application element offset.
- Number of application elements.
- Requested physical range.

An acquired physical block can be interpreted
as several independent application data types.

Discrete reconstruction extracts only the
requested bits from the aligned byte payload.

Multi-transfer arrays can be reconstructed
using fragment destination offsets.

Application result ordering is independent
of physical acquisition order.

The plan itself does not hold acquired values.

Execution must use separate acquisition state
for each invocation.

A failed physical block may affect multiple
logical results.

An incomplete logical array must not be
reported as a successful or partially stale value.

Optional failure isolation may recover original
physical footprints using bounded fallback reads.

Fallback respects the original deadline and
logical operation ordering.

## Statistics

Plan statistics provide expected successful-path
physical transfer counts and memory payload sizes.

The unoptimized baseline is calculated after
individual oversized-request splitting.

The optimized count describes the compiled
physical blocks.

Transfer reduction is a fraction from zero to one.

Payload statistics exclude frame headers,
initialization and acknowledgments.

Actual network cost may differ due to
short responses, connection recovery and retries.

## Concurrency and reuse

Immutable plans may be shared across application
threads or asyncio tasks.

Execution must validate compatibility with the
target session's supported transfer capabilities.

A plan cannot authorize writes or change the
session's operation ordering.

Static plan compilation does not yet implement
dynamic cross-caller read coalescing.

Future coalescing must not cross explicit
write ordering barriers.

## Validation status

The initial planner is tested offline with
synthetic physical memory payloads.

Hardware memory range restrictions and
controller-specific transfer behavior remain
unverified.