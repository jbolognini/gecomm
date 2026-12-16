# gecomm

A dependency-free, pure-Python communication library
for GE Fanuc and Emerson PLCs using the Service Request
Transport Protocol (SRTP) over Ethernet.

gecomm provides native asyncio communication and a
thread-safe synchronous interface backed by the same
communication engine.

## Project status

Pre-alpha development.

The implementation has been validated using independent
synthetic SRTP endpoints and standard-library regression
tests.

Physical PLC interoperability has not yet been verified.

Initial hardware validation targets are GE Series 90-30
and Series 90-70 controllers. VersaMax and PACSystems
controllers are subsequent compatibility targets.

See the [compatibility matrix](docs/compatibility.md)
for current validation status.

## Features

- Synchronous and native asynchronous driver interfaces.
- Persistent TCP connections and lazy initialization.
- Configurable connection and operation deadlines.
- Automatic connection recovery and bounded read retries.
- Typed scalar and array reads.
- Automatic merging of compatible memory ranges.
- Reusable immutable compiled read plans.
- Optional dynamic cross-caller read coalescing.
- Explicitly authorized scalar register and marker writes.
- Optional exact readback verification.
- Explicit uncertain-write outcomes without automatic replay.
- Symbolic variable resolution from local tag catalogs.
- Proficy Machine Edition XML and CSV variable import.
- Symbolic array indexing and slicing.
- Client-managed polling subscriptions.
- Independent polling intervals and shared acquisitions.
- Value and quality change filtering with numeric deadbands.
- Bounded latest-value and FIFO delivery.
- Live value caching and freshness diagnostics.
- Foreground write priority at polling block boundaries.
- Shared multi-controller communication runtimes.
- No third-party runtime dependencies.
- No compiled extensions.

## Installation

Python 3.10 or later is required.

From a local source checkout:

    python -m pip install .

Building the package requires the setuptools build
dependency declared in pyproject.toml.

The runtime library itself requires only Python's
standard library.

Distribution on a public package index is planned
but is not yet established.

## Quick start

### Synchronous reads

    from gecomm import SrtpDriver

    with SrtpDriver("192.168.1.10") as plc:
        result = plc.read("%R100", dtype="INT")

        if result.ok:
            print(result.value)
        else:
            print(result.error)

The standard SRTP TCP port is 18245.

Connections are established lazily when the first
valid physical operation requires communication.

A synchronous driver may be shared by multiple
application threads.

### Multiple references and typed arrays

    from gecomm import SrtpDriver, TagSpec

    with SrtpDriver("192.168.1.10") as plc:
        results = plc.read(
            TagSpec("%R100", "REAL"),
            TagSpec("%R200", "INT", 10),
            "%AI1",
            "%M5",
        )

        for result in results:
            print(result.tag, result.value, result.error)

One request returns a Result. Multiple requests return
a list of Result objects in the original request order.

Arrays containing multiple elements return tuples.

Result truthiness indicates operation success, not
whether the acquired PLC value is nonzero.

### Compiled read plans

Compile stable groups once and reuse them:

    from gecomm import SrtpDriver

    with SrtpDriver("192.168.1.10") as plc:
        plan = plc.compile_read(
            "%R100",
            "%R101",
            "%R102",
            "%M5",
        )

        results = plc.execute(plan)
        results = plc.execute(plan)

Compatible adjacent, overlapping and duplicate memory
ranges can share physical acquisitions.

Optional gap merging and dynamic read coalescing
are documented separately.

### Native asyncio

    import asyncio

    from gecomm import AsyncSrtpDriver


    async def main():
        async with AsyncSrtpDriver("192.168.1.10") as plc:
            result = await plc.read("%R100", dtype="INT")
            print(result.value)


    asyncio.run(main())

Multiple asyncio tasks may share one asynchronous
driver on its owning event loop.

### Symbolic tag catalogs

Associate a locally defined tag catalog with the
driver:

    from gecomm import SrtpDriver, TagCatalog

    catalog = TagCatalog.from_csv("tags.csv")

    with SrtpDriver(
        "192.168.1.10",
        catalog=catalog,
    ) as plc:
        result = plc.read("Tank_Level")
        print(result.tag, result.address, result.value)

Proficy Machine Edition variable exports are also
supported through the PME importer, including
compatible AllVars.xml and AllVars.csv exports.

Symbolic names resolve locally to physical references
and data types. Native controller-side symbolic
communication is not implied.

Catalogs are immutable and provide deterministic
fingerprints and portable CSV persistence.

See [catalog documentation](docs/catalog.md)
for supported PME definitions, importer usage,
portable CSV format and import limitations.

### Managed polling subscriptions

    from gecomm import SrtpDriver

    with SrtpDriver("192.168.1.10") as plc:
        with plc.subscribe(
            "%R100",
            "%M5",
            interval=0.25,
        ) as subscription:
            for updates in subscription:
                for result in updates:
                    print(
                        result.tag,
                        result.value,
                        result.quality,
                    )

The asynchronous equivalent uses async with and
async for:

    async with AsyncSrtpDriver("192.168.1.10") as plc:
        async with plc.subscribe(
            "%R100",
            "%M5",
            interval=0.25,
        ) as subscription:
            async for updates in subscription:
                print(updates)

Subscriptions are client-managed polling services,
not unsolicited SRTP notifications.

Compatible simultaneously due subscriptions can
share physical acquisitions.

Updates are delivered independently of acquisition,
with bounded buffering.

By default, subscriptions deliver initial results
and subsequent value or status changes.

See [subscriptions](docs/subscriptions.md) for
delivery policies, cache snapshots, deadbands and
polling diagnostics.

### Writes

Writes are disabled by default.

Enable them only when authorized to modify designated
test memory on an appropriate isolated controller.

    from gecomm import SrtpDriver

    with SrtpDriver(
        "192.168.1.10",
        allow_write=True,
    ) as plc:
        result = plc.write(
            "%R100",
            123,
            dtype="INT",
            verify=True,
        )

        print(result.write_outcome)

Current write support is restricted to scalar values
occupying one or two R registers and individual
M-memory Boolean values.

A lost acknowledgment can produce an uncertain
write outcome. The driver does not automatically
repeat such a write.

Verification failure does not prove the original
write failed.

See [write semantics](docs/usage.md) before using
the write interface.

## Supported data types

| Type | Representation |
|---|---|
| BOOL | Individual discrete bit |
| WORD | Unsigned 16-bit value |
| UINT | Unsigned 16-bit integer |
| INT | Signed 16-bit integer |
| DWORD | Unsigned 32-bit value |
| UDINT | Unsigned 32-bit integer |
| DINT | Signed 32-bit integer |
| REAL | 32-bit floating-point value |

Physical word references default to WORD.

Discrete references default to BOOL.

A physical address alone does not establish the
application's intended numeric data type.

The implemented representations have synthetic
test coverage but still require physical controller
validation.

## Reference memory

| Reference | Memory area |
|---|---|
| %R | Register memory |
| %AI | Analog input memory |
| %AQ | Analog output memory |
| %I | Discrete input memory |
| %Q | Discrete output memory |
| %M | Internal discrete memory |
| %T | Temporary discrete memory |
| %G | Global discrete memory |
| %S | System status memory |
| %SA | System status area A |
| %SB | System status area B |
| %SC | System status area C |

Public physical addresses use one-based PLC notation.

Controller-specific availability and actual memory
capacity must be established independently.

Not every readable memory area is supported for writes.

## Communication architecture

Each connection is owned by one asynchronous
session actor.

The synchronous driver submits operations through
a persistent communication runtime.

Independent controller sessions may share one
runtime and communicate concurrently.

Explicit foreground reads and writes retain logical
ordering barriers.

Managed polling yields logical admission between
physical read blocks, allowing foreground operations
to execute without waiting for an entire polling cycle.

Bounded fairness gives waiting polling blocks
admission under sustained foreground traffic,
subject to operation deadlines.

The driver does not interrupt an active SRTP exchange
to transmit another request.

Multi-transfer reads are not atomic PLC snapshots.

See [architecture](docs/architecture.md) for details.

## Performance

Initial synthetic loopback measurements using
Python 3.10.4 on an iPhone demonstrated approximately
50,000 logical register results per second.

A single-session workload with 6000 logical
subscription positions maintained two 100 ms
polling groups and one 200 ms group during a
three-second measurement.

Verified writes under that workload had a median
latency of approximately 3.7 ms.

These are synthetic measurements with an artificial
1 ms response delay. They are not physical PLC
performance claims or guaranteed latency bounds.

See [benchmarks](docs/benchmarks.md) for the
complete configurations, methodology and limitations.

## Current limitations

- Physical PLC interoperability remains unverified.
- Transfer limits and several protocol fields are provisional.
- No controller-specific hardware-validated capability profiles.
- No extended block or array writes.
- No physical output or system-memory writes.
- No native controller-side symbolic services.
- No SRTP request pipelining.
- No transactional multi-transfer PLC snapshots.
- No unsolicited controller notifications.
- No PLC programming or firmware management services.

The default local maximum transfer payload is 1024
bytes. It is not a guaranteed controller capability.

## Testing

Run the standard regression suite:

    python run_tests.py

No external services, proprietary software or physical
PLCs are required.

The standard suite uses synthetic reference memory
and independent protocol fixtures.

Optional performance benchmarks:

    python run_benchmarks.py

    python run_polling_benchmarks.py

    python run_polling_recovery.py

These benchmark runners communicate only with
synthetic loopback endpoints.

Hardware acceptance testing is separate and must
use explicitly authorized controllers.

## Documentation

- [Driver usage](docs/usage.md)
- [Architecture](docs/architecture.md)
- [Compiled read planning](docs/planner.md)
- [Dynamic read coalescing](docs/coalescing.md)
- [Symbolic tag catalogs](docs/catalog.md)
- [Managed subscriptions](docs/subscriptions.md)
- [Performance benchmarks](docs/benchmarks.md)
- [Protocol research](docs/protocol.md)
- [Hardware compatibility](docs/compatibility.md)
- [Read-only hardware acceptance](docs/hardware-testing.md)
- [Release preparation](docs/releasing.md)
- [Development roadmap](docs/roadmap.md)
- [Source provenance](docs/provenance.md)
- [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md)
- [Security policy](SECURITY.md)

## Protocol research acknowledgments

Public SRTP implementations and published research
provide reference material for protocol interpretation.

These include:

- [ge-ethernet-SRTP](https://github.com/TheMadHatt3r/ge-ethernet-SRTP)
- [uGESRTP](https://github.com/kkuba91/uGESRTP)
- [jGESRTP](https://github.com/Campajroska/jGESRTP)
- [CISA GE SRTP protocol parser](https://github.com/cisagov/icsnpp-ge-srtp)

Special thanks to Collin Matthews, author of
[ge-ethernet-SRTP](https://github.com/TheMadHatt3r/ge-ethernet-SRTP),
whose published implementation provided valuable reference material
for understanding the GE SRTP protocol.
The upstream project is licensed under MIT; see its repository
and the [source provenance inventory](docs/provenance.md).

Protocol evidence, source provenance and licensing
are tracked in the project documentation.

Reference implementations are not runtime dependencies.

## Operational safety

Use gecomm only with authorized controllers on
appropriately isolated industrial or test networks.

Do not expose legacy PLC communication services
directly to untrusted networks.

Write authorization in this library is an application
safeguard, not an industrial security or safety system.

Do not use the communication library as a substitute
for PLC safety logic or independent protective systems.

## License

MIT. See LICENSE.

The project copyright is attributed to Jesse Bolognini.
See [source provenance](docs/provenance.md) for the remaining
third-party review and publication gates.
