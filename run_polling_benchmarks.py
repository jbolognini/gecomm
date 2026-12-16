"""Sustained synthetic SRTP polling benchmarks.

All communication is confined to a loopback
endpoint. No external controller is contacted.

Run separately from the regression suite.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import platform
import statistics
import sys
import time

from dataclasses import asdict
from pathlib import Path

from gecomm import (
    AsyncSrtpDriver,
    WriteOutcome,
)


ROOT = Path(__file__).resolve().parent

sys.path.insert(
    0,
    str(ROOT / "tests"),
)

from test_session import ScriptedPeer


WRITE_BASE = 60000


class BenchmarkPeer(ScriptedPeer):
    """Independent synthetic register-memory endpoint.

    Supports extended reads and short scalar writes.

    Counters replace per-request logging so request
    history does not grow throughout the benchmark.
    """

    def __init__(self, latency):
        super().__init__()

        self.latency = latency
        self.memory = {}

        self.reset_counters()

    def reset_counters(self):
        self.reads = 0
        self.writes_count = 0
        self.verification_reads = 0

        self.words_read = 0
        self.words_written = 0

        self.request_bytes = 0
        self.response_bytes = 0

    def counters(self):
        return {
            "reads": self.reads,
            "writes": self.writes_count,
            "verification_reads": (
                self.verification_reads
            ),
            "transactions": (
                self.reads
                + self.writes_count
            ),
            "words_read": self.words_read,
            "words_written": (
                self.words_written
            ),
            "request_bytes": (
                self.request_bytes
            ),
            "response_bytes": (
                self.response_bytes
            ),
        }

    async def _serve(
        self,
        reader,
        writer,
        connection,
    ):
        try:
            initial = await reader.readexactly(
                56
            )

            if initial != bytes(56):
                raise AssertionError(
                    "Invalid initialization"
                )

            self.initializations += 1

            writer.write(
                b"\x01" + bytes(55)
            )

            await writer.drain()

            while True:
                request = (
                    await reader.readexactly(56)
                )

                if (
                    request[0] != 2
                    or request[31] != 0xC0
                    or request[43] != 0x08
                ):
                    raise AssertionError(
                        "Unexpected benchmark request"
                    )

                service = request[42]

                start = (
                    int.from_bytes(
                        request[44:46],
                        "little",
                    )
                    + 1
                )

                count = int.from_bytes(
                    request[46:48],
                    "little",
                )

                self.request_bytes += len(
                    request
                )

                if service == 4:
                    if not 1 <= count <= 512:
                        raise AssertionError(
                            "Unexpected read size"
                        )

                    self.reads += 1
                    self.words_read += count

                    reply = bytearray(
                        self.response(request)
                    )

                    if start >= WRITE_BASE:
                        if count != 1:
                            raise AssertionError(
                                "Invalid verification read"
                            )

                        self.verification_reads += 1

                        reply[44:46] = (
                            self.memory.get(
                                start,
                                start.to_bytes(
                                    2, "little"
                                ),
                            )
                        )

                elif service == 7:
                    # Writes are confined to a
                    # designated synthetic range.
                    if (
                        not WRITE_BASE
                        <= start
                        < WRITE_BASE + 8
                        or count != 1
                    ):
                        raise AssertionError(
                            "Invalid benchmark write"
                        )

                    self.writes_count += 1
                    self.words_written += count

                    self.memory[start] = (
                        request[48:50]
                    )

                    reply = bytearray(56)

                    reply[0] = 3
                    reply[2] = request[2]
                    reply[31] = 0xD4
                    reply[40:42] = b"\x01\x01"

                else:
                    raise AssertionError(
                        "Unexpected SRTP service"
                    )

                if self.latency:
                    await asyncio.sleep(
                        self.latency
                    )

                writer.write(reply)

                await writer.drain()

                self.response_bytes += len(
                    reply
                )

        except (
            asyncio.IncompleteReadError,
            ConnectionError,
        ):
            pass

        finally:
            writer.close()

            try:
                await writer.wait_closed()

            except OSError:
                pass


def percentile(values, fraction):
    if not values:
        return None

    ordered = sorted(values)

    position = (
        len(ordered) - 1
    ) * fraction

    lower = math.floor(position)
    upper = math.ceil(position)

    if lower == upper:
        return ordered[lower]

    weight = position - lower

    return (
        ordered[lower] * (1 - weight)
        + ordered[upper] * weight
    )


def latency_summary(values):
    return {
        "samples": len(values),
        "median_ms": (
            statistics.median(values) * 1000
            if values
            else None
        ),
        "p95_ms": (
            percentile(values, 0.95) * 1000
            if values
            else None
        ),
        "p99_ms": (
            percentile(values, 0.99) * 1000
            if values
            else None
        ),
        "max_ms": (
            max(values) * 1000
            if values
            else None
        ),
    }


def tags(start, count):
    return tuple(
        f"%R{address}"
        for address in range(
            start,
            start + count,
        )
    )


def validate_result(result):
    if not result.ok:
        raise AssertionError(
            f"Unexpected failed result: "
            f"{result.tag}: {result.error}"
        )

    expected = int(
        result.tag[2:]
    )

    if result.value != expected:
        raise AssertionError(
            f"Incorrect value for {result.tag}: "
            f"{result.value!r}, "
            f"expected {expected}"
        )


async def consume(
    subscription,
    stats,
):
    """Validate every delivered foreground update."""

    async for batch in subscription:
        for result in batch:
            validate_result(result)

        stats["batches"] += 1
        stats["values"] += len(batch)


async def write_load(
    driver,
    address,
    stop,
    interval,
    latencies,
):
    sequence = 0

    while not stop.is_set():
        sequence += 1

        value = sequence % 65536

        started = time.monotonic()

        result = await driver.write(
            address,
            value,
            verify=True,
        )

        elapsed = (
            time.monotonic() - started
        )

        if (
            not result.ok
            or result.write_outcome
            != WriteOutcome.VERIFIED
            or result.value != value
        ):
            raise AssertionError(
                "Benchmark write failed: "
                f"{result}"
            )

        latencies.append(elapsed)

        remaining = max(
            0.0,
            interval - elapsed,
        )

        try:
            await asyncio.wait_for(
                stop.wait(),
                remaining,
            )

        except asyncio.TimeoutError:
            pass


async def run(args):
    peer = await BenchmarkPeer(
        args.latency_ms / 1000
    ).start()

    drivers = []
    groups = []
    consumer_tasks = []
    writer_tasks = []

    stop = asyncio.Event()

    latencies = []

    consumer_stats = []

    count = args.tags

    try:
        for index in range(args.sessions):
            driver = AsyncSrtpDriver(
                "127.0.0.1",
                peer.port,
                allow_write=(
                    args.write_interval > 0
                ),
                operation_timeout=(
                    args.operation_timeout
                ),
                max_payload=args.max_payload,
            )

            drivers.append(driver)

        # Establish each connection before
        # starting the measurement interval.
        warmup = await asyncio.gather(
            *(
                driver.read("%R1")
                for driver in drivers
            )
        )

        for result in warmup:
            validate_result(result)

        for index, driver in enumerate(
            drivers
        ):
            definitions = (
                (
                    "fast-a",
                    tags(100, count),
                    args.interval,
                    True,
                ),
                (
                    "fast-b",
                    tags(
                        100 + count // 2,
                        count,
                    ),
                    args.interval,
                    True,
                ),
                (
                    "slow-consumer",
                    tags(
                        100 + count,
                        count,
                    ),
                    args.interval * 2,
                    False,
                ),
            )

            for (
                name,
                requests,
                interval,
                consumed,
            ) in definitions:
                subscription = driver.subscribe(
                    *requests,
                    interval=interval,
                    changes_only=False,
                    delivery=(
                        "fifo"
                        if not consumed
                        and args.slow_fifo_capacity
                        else "latest"
                    ),
                    capacity=(
                        args.slow_fifo_capacity
                        if not consumed
                        and args.slow_fifo_capacity
                        else 1
                    ),
                )

                groups.append(
                    (
                        index,
                        name,
                        subscription,
                        consumed,
                    )
                )

        peer.reset_counters()

        started = time.monotonic()

        for (
            index,
            name,
            subscription,
            consumed,
        ) in groups:
            await subscription.start()

            if consumed:
                stats = {
                    "session": index,
                    "group": name,
                    "batches": 0,
                    "values": 0,
                }

                consumer_stats.append(stats)

                consumer_tasks.append(
                    asyncio.create_task(
                        consume(
                            subscription,
                            stats,
                        )
                    )
                )

        if args.write_interval > 0:
            for index, driver in enumerate(
                drivers
            ):
                writer_tasks.append(
                    asyncio.create_task(
                        write_load(
                            driver,
                            f"%R{WRITE_BASE + index}",
                            stop,
                            args.write_interval,
                            latencies,
                        )
                    )
                )

        await asyncio.sleep(
            args.duration
        )

        stop.set()

        # Settle admitted writes instead of
        # cancelling them at the measurement
        # boundary.
        if writer_tasks:
            await asyncio.gather(
                *writer_tasks
            )

        elapsed = (
            time.monotonic() - started
        )

        # Capture a consistent local snapshot
        # without awaiting between observations.
        wire = peer.counters()

        polling = [
            asdict(
                driver.polling_diagnostics
            )
            for driver in drivers
        ]

        delivery = []

        for (
            index,
            name,
            subscription,
            consumed,
        ) in groups:
            diagnostics = (
                subscription.diagnostics
            )

            if subscription.failure:
                raise AssertionError(
                    subscription.failure
                )

            if diagnostics.samples == 0:
                raise AssertionError(
                    "No completed samples for "
                    f"session {index}, {name}"
                )

            if subscription.closed:
                raise AssertionError(
                    "Unexpected subscription closure"
                )

            delivery.append({
                "session": index,
                "group": name,
                "consumer_active": consumed,
                "interval": (
                    subscription.options.interval
                ),
                **asdict(diagnostics),
            })

            if not consumed:
                if args.slow_fifo_capacity:
                    capacity = args.slow_fifo_capacity

                    expected_pending = min(
                        diagnostics.samples,
                        capacity,
                    )

                    expected_dropped = max(
                        0,
                        diagnostics.samples - capacity,
                    )

                    if (
                        diagnostics.pending_batches
                        != expected_pending
                        or diagnostics.pending_results
                        != expected_pending * count
                        or diagnostics.dropped_batches
                        != expected_dropped
                        or diagnostics.dropped_results
                        != expected_dropped * count
                        or diagnostics.consolidated_results
                        != 0
                    ):
                        raise AssertionError(
                            "FIFO overflow accounting mismatch"
                        )

                else:
                    if (
                        diagnostics.pending_batches != 1
                        or diagnostics.pending_results != count
                        or diagnostics.consolidated_results
                        != (diagnostics.samples - 1) * count
                    ):
                        raise AssertionError(
                            "Latest delivery accounting mismatch"
                        )
            # Validate even the group with
            # no active delivery consumer.
            for snapshot in subscription.snapshot():
                if snapshot.latest is None:
                    raise AssertionError(
                        "Missing cached value"
                    )

                validate_result(
                    snapshot.latest
                )

        if any(
            entry["failed_results"]
            or entry["acquisition_exceptions"]
            for entry in polling
        ):
            raise AssertionError(
                "Polling acquisition failed"
            )

        logical_results = sum(
            entry["logical_results"]
            for entry in polling
        )

        planned = sum(
            entry["planned_transfers"]
            for entry in polling
        )

        saved = sum(
            entry["planned_transfers_saved"]
            for entry in polling
        )

        # Close subscriptions to terminate
        # their blocking delivery iterators.
        await asyncio.gather(
            *(
                subscription.close()
                for _, _, subscription, _ in groups
            )
        )

        await asyncio.gather(
            *consumer_tasks
        )

        return {
            "environment": {
                "python": (
                    platform.python_version()
                ),
                "platform": (
                    platform.platform()
                ),
                "machine": platform.machine(),
            },
            "configuration": {
                "tags_per_group": count,
                "sessions": args.sessions,
                "groups_per_session": 3,
                "slow_fifo_capacity": (
                    args.slow_fifo_capacity
                ),
                "interval_seconds": args.interval,
                "duration_seconds": args.duration,
                "latency_ms": args.latency_ms,
                "write_interval_seconds": (
                    args.write_interval
                ),
                "max_payload": args.max_payload,
                "operation_timeout": (
                    args.operation_timeout
                ),
            },
            "elapsed_seconds": elapsed,
            "logical_results": logical_results,
            "logical_results_per_second": (
                logical_results / elapsed
            ),
            "wire": wire,
            "wire_transactions_per_second": (
                wire["transactions"] / elapsed
            ),
            "planned_transfers": planned,
            "planned_transfers_saved": saved,
            "planned_savings_fraction": (
                saved / (planned + saved)
                if planned + saved
                else 0.0
            ),
            "write_latency": (
                latency_summary(latencies)
            ),
            "connections": peer.connections,
            "initializations": (
                peer.initializations
            ),
            "polling": polling,
            "delivery": delivery,
            "consumers": consumer_stats,
        }

    finally:
        stop.set()

        # Closing drivers settles pending
        # operations and wakes consumers.
        await asyncio.gather(
            *(
                driver.close()
                for driver in drivers
            ),
            return_exceptions=True,
        )

        await asyncio.gather(
            *consumer_tasks,
            *writer_tasks,
            return_exceptions=True,
        )

        await peer.close()


def print_results(result):
    config = result["configuration"]

    print("Managed SRTP polling benchmark")
    print(
        "Python:",
        result["environment"]["python"],
    )

    print(
        "Platform:",
        result["environment"]["platform"],
    )

    print(
        "Sessions:",
        config["sessions"],
    )

    print(
        "Tags per group:",
        config["tags_per_group"],
    )

    print(
        "Active logical positions:",
        config["sessions"]
        * config["tags_per_group"]
        * config["groups_per_session"],
    )

    print(
        "Fast polling interval:",
        config["interval_seconds"],
        "seconds",
    )

    print(
        "Artificial response delay:",
        config["latency_ms"],
        "ms",
    )

    print(
        "Measurement duration:",
        f"{result['elapsed_seconds']:.3f}",
        "seconds",
    )

    print()

    print(
        "Logical results:",
        result["logical_results"],
    )

    print(
        "Logical results/sec:",
        f"{result['logical_results_per_second']:.1f}",
    )

    print(
        "Wire transactions:",
        result["wire"]["transactions"],
    )

    print(
        "Wire transactions/sec:",
        f"{result['wire_transactions_per_second']:.1f}",
    )

    print(
        "Wire read requests:",
        result["wire"]["reads"],
    )

    print(
        "Wire write requests:",
        result["wire"]["writes"],
    )

    print(
        "Verification reads:",
        result["wire"]["verification_reads"],
    )

    print(
        "Words read:",
        result["wire"]["words_read"],
    )

    print(
        "Planned transfers saved:",
        result["planned_transfers_saved"],
    )

    print(
        "Planning savings:",
        f"{100 * result['planned_savings_fraction']:.1f}%",
    )

    print(
        "Connections:",
        result["connections"],
    )

    print()

    write = result["write_latency"]

    print(
        "Verified write samples:",
        write["samples"],
    )

    if write["samples"]:
        for name in (
            "median_ms",
            "p95_ms",
            "p99_ms",
            "max_ms",
        ):
            print(
                f"  {name}: "
                f"{write[name]:.3f}"
            )

    print()

    for index, stats in enumerate(
        result["polling"]
    ):
        print(
            f"Session {index} polling:"
        )

        for key in (
            "acquisitions_completed",
            "shared_acquisitions",
            "failed_results",
            "cached_definitions",
            "reserved_value_elements",
        ):
            print(
                f"  {key}: {stats[key]}"
            )

        for key in (
            "last_cycle_duration",
            "max_cycle_duration",
            "last_schedule_lag",
            "max_schedule_lag",
        ):
            print(
                f"  {key}_ms: "
                f"{stats[key] * 1000:.3f}"
            )

    print()

    for group in result["delivery"]:
        print(
            "Delivery:",
            f"session={group['session']}",
            f"group={group['group']}",
        )

        print(
            json.dumps(
                group,
                indent=2,
                default=str,
            )
        )

    print()
    print("Correctness checks: PASSED")


def bounded_number(
    parser,
    value,
    name,
    minimum,
    maximum,
):
    if (
        not math.isfinite(value)
        or not minimum <= value <= maximum
    ):
        parser.error(
            f"{name} must be between "
            f"{minimum} and {maximum}"
        )


def parse_args():
    parser = argparse.ArgumentParser(
        description=__doc__,
    )

    parser.add_argument(
        "--tags",
        type=int,
        default=256,
    )

    parser.add_argument(
        "--sessions",
        type=int,
        default=1,
    )

    parser.add_argument(
        "--duration",
        type=float,
        default=3.0,
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=0.05,
    )

    parser.add_argument(
        "--latency-ms",
        type=float,
        default=1.0,
    )

    parser.add_argument(
        "--write-interval",
        type=float,
        default=0.1,
        help="Zero disables synthetic writes",
    )

    parser.add_argument(
        "--max-payload",
        type=int,
        default=1024,
    )

    parser.add_argument(
        "--operation-timeout",
        type=float,
        default=5.0,
    )

    parser.add_argument(
        "--json",
        type=Path,
        default=None,
    )

    parser.add_argument(
        "--slow-fifo-capacity",
        type=int,
        default=0,
        help=(
            "Use bounded FIFO delivery for the "
            "unconsumed group. Zero uses latest delivery."
        ),
    )
    args = parser.parse_args()

    for value, name, low, high in (
        (args.tags, "tags", 1, 2000),
        (args.sessions, "sessions", 1, 8),
        (args.duration, "duration", 0.25, 300),
        (args.interval, "interval", 0.005, 60),
        (args.latency_ms, "latency-ms", 0, 100),
        (args.max_payload, "max-payload", 2, 1024),
        (
            args.operation_timeout,
            "operation-timeout",
            0.1,
            60,
        ),
    ):
        bounded_number(
            parser,
            value,
            name,
            low,
            high,
        )

    bounded_number(
        parser,
        args.slow_fifo_capacity,
        "slow-fifo-capacity",
        0,
        16,
    )
    if args.write_interval != 0:
        bounded_number(
            parser,
            args.write_interval,
            "write-interval",
            0.005,
            60,
        )

    return args


def main():
    args = parse_args()

    result = asyncio.run(
        run(args)
    )

    print_results(result)

    if args.json is not None:
        args.json.write_text(
            json.dumps(
                result,
                indent=2,
                default=str,
            ) + "\n",
            encoding="utf-8",
        )


if __name__ == "__main__":
    main()