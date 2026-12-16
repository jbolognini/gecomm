"""Synthetic polling recovery and subscription churn.

All communication is confined to loopback.
Allocation tracing is optional and is not used
for the recovery latency measurement.
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import statistics
import sys
import time

from pathlib import Path

from gecomm import AsyncSrtpDriver

sys.path.insert(
    0,
    str(Path(__file__).resolve().parent / "tests"),
)

from test_session import ScriptedPeer


async def receive(subscription):
    batch = await asyncio.wait_for(
        subscription.get(),
        5.0,
    )

    if not batch:
        raise AssertionError("Empty update batch")

    return batch


def check_values(batch):
    for result in batch:
        expected = int(result.tag[2:])

        if not result.ok or result.value != expected:
            raise AssertionError(
                f"Incorrect acquisition: {result}"
            )


async def recovery_trial(plc, fault):
    async with plc.subscribe(
        "%R100",
        interval=0.02,
        delivery="fifo",
        capacity=8,
    ) as subscription:

        initial = (await receive(subscription))[0]

        if not initial.ok or initial.value != 100:
            raise AssertionError(
                "Initial acquisition failed"
            )

        fault["armed"] = True

        failed = (await receive(subscription))[0]

        if failed.ok or failed.value is not None:
            raise AssertionError(
                "Expected failed acquisition"
            )

        cached = subscription.snapshot()[0]

        if (
            cached.latest.ok
            or cached.last_good is None
            or cached.last_good.value != 100
            or cached.is_fresh(10)
        ):
            raise AssertionError(
                "Incorrect cache quality during outage"
            )

        recovered = (await receive(subscription))[0]

        if (
            not recovered.ok
            or recovered.value != 100
        ):
            raise AssertionError(
                "Recovery acquisition failed"
            )

        elapsed = time.monotonic() - fault["dropped_at"]

        cached = subscription.snapshot()[0]

        if (
            not cached.latest.ok
            or cached.latest != cached.last_good
        ):
            raise AssertionError(
                "Cache did not recover"
            )

        return elapsed


async def churn(plc, count, first_address):
    requests = tuple(
        f"%R{address}"
        for address in range(
            first_address,
            first_address + count,
        )
    )

    async with plc.subscribe(
        *requests,
        interval=10,
        changes_only=False,
    ) as subscription:

        check_values(
            await receive(subscription)
        )


def check_registration_cleanup(plc, baseline):
    stats = plc.polling_diagnostics

    expected = (
        baseline.active_subscriptions,
        baseline.cached_definitions,
        baseline.reserved_delivery_positions,
        baseline.reserved_value_elements,
    )

    actual = (
        stats.active_subscriptions,
        stats.cached_definitions,
        stats.reserved_delivery_positions,
        stats.reserved_value_elements,
    )

    if actual != expected:
        raise AssertionError(
            f"Subscription resources retained: "
            f"{actual}, expected {expected}"
        )


async def run(args):
    existing_tasks = set(asyncio.all_tasks())

    fault = {
        "armed": False,
        "dropped_at": None,
    }

    async def behavior(connection, request, reply):
        if fault["armed"]:
            fault["armed"] = False
            fault["dropped_at"] = time.monotonic()

            return None

        return reply

    peer = await ScriptedPeer(behavior).start()

    plc = AsyncSrtpDriver(
        "127.0.0.1",
        peer.port,
        read_retries=0,
        reconnect_min=0.001,
        reconnect_max=0.01,
        operation_timeout=2.0,
    )

    tracing = None

    try:
        recovery_times = []

        for _ in range(args.recoveries):
            recovery_times.append(
                await recovery_trial(plc, fault)
            )

        if peer.connections < args.recoveries + 1:
            raise AssertionError(
                "Expected reconnection after each outage"
            )

        print("Synthetic recovery")
        print("Trials:", len(recovery_times))
        print("Connections:", peer.connections)

        print(
            "Median recovery ms:",
            round(
                statistics.median(recovery_times) * 1000,
                3,
            ),
        )

        print(
            "Maximum recovery ms:",
            round(max(recovery_times) * 1000, 3),
        )

        # A persistent subscription remains active
        # during repeated creation/removal of other
        # overlapping polling groups.
        async with plc.subscribe(
            "%R100",
            "%R101",
            interval=10,
        ) as persistent:

            check_values(
                await receive(persistent)
            )

            baseline = plc.polling_diagnostics

            # Warm allocation paths before tracing.
            for index in range(5):
                await churn(
                    plc,
                    args.tags,
                    100 + index,
                )

                check_registration_cleanup(
                    plc,
                    baseline,
                )

            # The peer fixture logs individual requests.
            # Exclude growing request history from the
            # churn allocation measurements.
            peer.requests.clear()

            if args.memory:
                try:
                    import tracemalloc

                except ImportError:
                    print(
                        "Allocation tracing unavailable"
                    )

                else:
                    tracing = tracemalloc

                    gc.collect()
                    tracing.start()

            for index in range(args.cycles):
                await churn(
                    plc,
                    args.tags,
                    100 + index % 32,
                )

                check_registration_cleanup(
                    plc,
                    baseline,
                )

                peer.requests.clear()

                if (
                    tracing is not None
                    and (
                        (index + 1) % 25 == 0
                        or index + 1 == args.cycles
                    )
                ):
                    gc.collect()

                    current, peak = (
                        tracing.get_traced_memory()
                    )

                    print(
                        "Allocation sample:",
                        "cycle=", index + 1,
                        "current_bytes=", current,
                        "peak_bytes=", peak,
                    )

            if tracing is not None:
                tracing.stop()
                tracing = None

            if persistent.closed:
                raise AssertionError(
                    "Persistent subscription was closed"
                )

            if not all(
                snapshot.latest is not None
                and snapshot.latest.ok
                for snapshot in persistent.snapshot()
            ):
                raise AssertionError(
                    "Persistent cache was lost"
                )

        stats = plc.polling_diagnostics

        if any((
            stats.active_subscriptions,
            stats.cached_definitions,
            stats.reserved_delivery_positions,
            stats.reserved_value_elements,
            stats.cached_plans,
        )):
            raise AssertionError(
                "Polling registration resources remain"
            )

        print("Subscription churn cycles:", args.cycles)
        print("Tags per churn group:", args.tags)
        print("Remaining cache definitions:", stats.cached_definitions)
        print("Remaining registrations:", stats.active_subscriptions)

    finally:
        if tracing is not None:
            tracing.stop()

        try:
            await plc.close()

        finally:
            await peer.close()

    # Let completed task callbacks retire.
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    remaining_tasks = [
        task
        for task in asyncio.all_tasks()
        if task not in existing_tasks
        and not task.done()
    ]

    if remaining_tasks:
        raise AssertionError(
            f"Unretired tasks: {remaining_tasks}"
        )

    print("Remaining benchmark tasks:", len(remaining_tasks))
    print("Correctness checks: PASSED")


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--recoveries",
        type=int,
        default=10,
    )

    parser.add_argument(
        "--cycles",
        type=int,
        default=100,
    )

    parser.add_argument(
        "--tags",
        type=int,
        default=256,
    )

    parser.add_argument(
        "--memory",
        action="store_true",
    )

    args = parser.parse_args()

    for value, name, low, high in (
        (args.recoveries, "recoveries", 1, 100),
        (args.cycles, "cycles", 1, 1000),
        (args.tags, "tags", 1, 2000),
    ):
        if not low <= value <= high:
            parser.error(
                f"{name} must be between "
                f"{low} and {high}"
            )

    asyncio.run(run(args))


if __name__ == "__main__":
    main()