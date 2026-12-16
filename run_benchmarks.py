"""Repeatable gecomm performance benchmarks.

All communication uses synthetic loopback peers.

No external PLC, third-party dependency, or
controller project is required.

Run separately from the regression test suite.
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

from contextlib import AsyncExitStack
from pathlib import Path


ROOT = Path(__file__).resolve().parent

sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))


from gecomm import (
    AsyncSrtpDriver,
    CommunicationRuntime,
    SrtpDriver,
    compile_read,
)

from test_session import ScriptedPeer


def percentile(samples, fraction):
    ordered = sorted(samples)

    index = max(
        0,
        math.ceil(
            len(ordered) * fraction
        ) - 1,
    )

    return ordered[index]


def summarize(
    name,
    samples,
    *,
    transactions=0,
    values=0,
):
    elapsed = sum(samples)

    iterations = len(samples)

    return {
        "benchmark": name,
        "iterations": iterations,
        "mean_ms": (
            statistics.mean(samples)
            * 1000
        ),
        "median_ms": (
            statistics.median(samples)
            * 1000
        ),
        "p95_ms": (
            percentile(samples, 0.95)
            * 1000
        ),
        "min_ms": min(samples) * 1000,
        "max_ms": max(samples) * 1000,
        "transactions_per_iteration": (
            transactions / iterations
        ),
        "values_per_second": (
            values / elapsed
            if elapsed
            else 0.0
        ),
    }


def validate_results(results, expected):
    """Never count an incorrect acquisition as throughput."""

    if not isinstance(results, (tuple, list)):
        results = [results]

    if len(results) != len(expected):
        raise AssertionError(
            "Unexpected logical result count"
        )

    for result, value in zip(
        results, expected
    ):
        if not result:
            raise AssertionError(
                f"Benchmark acquisition failed: "
                f"{result.tag}: {result.error}"
            )

        if result.value != value:
            raise AssertionError(
                f"Unexpected value for {result.tag}: "
                f"{result.value!r} != {value!r}"
            )


def request_count(peers):
    return sum(
        len(peer.requests)
        for peer in peers
    )


def benchmark_compile(
    name,
    requests,
    args,
    **options,
):
    samples = []

    for i in range(
        args.warmup + args.iterations
    ):
        started = time.perf_counter()

        plan = compile_read(
            *requests,
            max_payload=args.max_payload,
            **options,
        )

        duration = (
            time.perf_counter()
            - started
        )

        if (
            plan.statistics.valid_requests
            != len(requests)
        ):
            raise AssertionError(
                "Invalid benchmark plan"
            )

        if i >= args.warmup:
            samples.append(duration)

    row = summarize(
        name,
        samples,
    )

    row["planned_transfers"] = (
        plan.transfer_count
    )

    row["planned_payload_bytes"] = (
        plan.statistics.optimized_payload_bytes
    )

    return row


async def benchmark_io(
    name,
    operation,
    validate,
    peers,
    args,
    *,
    values_per_iteration,
    expected_transactions=None,
):
    # Warm up the session before taking measurements.
    # Initialization is excluded from the measured
    # steady-state acquisition interval.
    for _ in range(args.warmup):
        result = await operation()

        validate(result)

    before = request_count(peers)

    samples = []

    for _ in range(args.iterations):
        started = time.perf_counter()

        result = await operation()

        samples.append(
            time.perf_counter() - started
        )

        # Validate outside the timed interval.
        validate(result)

    transactions = (
        request_count(peers) - before
    )

    if expected_transactions is not None:
        expected = (
            expected_transactions
            * args.iterations
        )

        grouping_case = (
            args.coalesce_reads
            and name in (
                "async_concurrent_one_session",
                "sync_concurrent_one_session",
            )
        )

        if grouping_case:
            # Identical plans may be grouped, but
            # thread arrival timing is nondeterministic.
            minimum = expected // args.callers

            valid_count = (
                minimum <= transactions <= expected
            )

            expected_description = (
                f"{minimum} through {expected}"
            )

        else:
            valid_count = transactions == expected

            expected_description = str(expected)

        if not valid_count:
            raise AssertionError(
                f"{name}: observed {transactions} "
                f"transactions, expected "
                f"{expected_description}"
            )

    return summarize(
        name,
        samples,
        transactions=transactions,
        values=(
            values_per_iteration
            * args.iterations
        ),
    )


async def open_peer(stack, args):
    async def behavior(
        connection,
        request,
        reply,
    ):
        if args.latency_ms:
            await asyncio.sleep(
                args.latency_ms / 1000.0
            )

        return reply

    peer = await ScriptedPeer(
        behavior
    ).start()

    stack.push_async_callback(
        peer.close
    )

    return peer


def session_options(args):
    return {
        "max_payload": args.max_payload,
        "read_retries": 0,
        "coalesce_reads": args.coalesce_reads,
        "operation_timeout": (
            args.operation_timeout
        ),
        "request_timeout": 5.0,
        "max_pending": max(
            256, args.callers * 2
        ),
    }


async def run(args):
    consecutive = tuple(
        f"%R{i}"
        for i in range(
            100, 100 + args.tags
        )
    )

    consecutive_values = tuple(
        range(100, 100 + args.tags)
    )

    sparse_values = tuple(
        100 + i * 2
        for i in range(args.tags)
    )

    sparse = tuple(
        f"%R{i}"
        for i in sparse_values
    )

    rows = [
        benchmark_compile(
            "compile_contiguous",
            consecutive,
            args,
        ),
        benchmark_compile(
            "compile_sparse_no_gap",
            sparse,
            args,
        ),
        benchmark_compile(
            "compile_sparse_gap_2",
            sparse,
            args,
            merge_gap_bytes=2,
        ),
    ]

    async with AsyncExitStack() as stack:
        peer = await open_peer(
            stack, args
        )

        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **session_options(args),
        )

        stack.push_async_callback(
            driver.close
        )

        plan = driver.compile_read(
            *consecutive
        )

        sparse_plan = driver.compile_read(
            *sparse
        )

        gap_plan = driver.compile_read(
            *sparse,
            merge_gap_bytes=2,
        )

        cases = [
            (
                "async_scalar",
                lambda: driver.read("%R100"),
                (100,),
                1,
            ),
            (
                "async_unoptimized",
                lambda: driver.read(
                    *consecutive,
                    optimize=False,
                ),
                consecutive_values,
                args.tags,
            ),
            (
                "async_auto_optimized",
                lambda: driver.read(
                    *consecutive
                ),
                consecutive_values,
                plan.transfer_count,
            ),
            (
                "async_precompiled",
                lambda: driver.execute(plan),
                consecutive_values,
                plan.transfer_count,
            ),
            (
                "async_sparse_no_gap",
                lambda: driver.execute(
                    sparse_plan
                ),
                sparse_values,
                sparse_plan.transfer_count,
            ),
            (
                "async_sparse_gap_2",
                lambda: driver.execute(
                    gap_plan
                ),
                sparse_values,
                gap_plan.transfer_count,
            ),
        ]

        for name, operation, expected, count in cases:
            rows.append(
                await benchmark_io(
                    name,
                    operation,
                    lambda result: validate_results(
                        result, expected
                    ),
                    (peer,),
                    args,
                    values_per_iteration=len(
                        expected
                    ),
                    expected_transactions=count,
                )
            )

        def validate_batches(batches):
            if len(batches) != args.callers:
                raise AssertionError(
                    "Unexpected caller count"
                )

            for batch in batches:
                validate_results(
                    batch,
                    consecutive_values,
                )

        async def concurrent_async():
            return await asyncio.gather(
                *(
                    driver.execute(plan)
                    for _ in range(args.callers)
                )
            )

        rows.append(
            await benchmark_io(
                "async_concurrent_one_session",
                concurrent_async,
                validate_batches,
                (peer,),
                args,
                values_per_iteration=(
                    args.tags * args.callers
                ),
                expected_transactions=(
                    plan.transfer_count
                    * args.callers
                ),
            )
        )

        runtime = CommunicationRuntime(
            max_pending=max(
                256, args.callers * 2
            )
        )

        stack.push_async_callback(
            asyncio.to_thread,
            runtime.close,
        )

        sync_peer = await open_peer(
            stack, args
        )

        sync_driver = SrtpDriver(
            "127.0.0.1",
            sync_peer.port,
            runtime=runtime,
            **session_options(args),
        )

        stack.push_async_callback(
            asyncio.to_thread,
            sync_driver.close,
        )

        rows.append(
            await benchmark_io(
                "sync_scalar",
                lambda: asyncio.to_thread(
                    sync_driver.read,
                    "%R100",
                ),
                lambda result: validate_results(
                    result, (100,)
                ),
                (sync_peer,),
                args,
                values_per_iteration=1,
                expected_transactions=1,
            )
        )

        rows.append(
            await benchmark_io(
                "sync_precompiled",
                lambda: asyncio.to_thread(
                    sync_driver.execute,
                    plan,
                ),
                lambda result: validate_results(
                    result,
                    consecutive_values,
                ),
                (sync_peer,),
                args,
                values_per_iteration=args.tags,
                expected_transactions=(
                    plan.transfer_count
                ),
            )
        )

        async def concurrent_sync():
            return await asyncio.gather(
                *(
                    asyncio.to_thread(
                        sync_driver.execute,
                        plan,
                    )
                    for _ in range(args.callers)
                )
            )

        rows.append(
            await benchmark_io(
                "sync_concurrent_one_session",
                concurrent_sync,
                validate_batches,
                (sync_peer,),
                args,
                values_per_iteration=(
                    args.tags * args.callers
                ),
                expected_transactions=(
                    plan.transfer_count
                    * args.callers
                ),
            )
        )

        peers = []
        drivers = []

        for _ in range(args.callers):
            independent_peer = (
                await open_peer(stack, args)
            )

            independent_driver = SrtpDriver(
                "127.0.0.1",
                independent_peer.port,
                runtime=runtime,
                **session_options(args),
            )

            stack.push_async_callback(
                asyncio.to_thread,
                independent_driver.close,
            )

            peers.append(independent_peer)
            drivers.append(independent_driver)

        async def concurrent_controllers():
            return await asyncio.gather(
                *(
                    asyncio.to_thread(
                        client.execute,
                        plan,
                    )
                    for client in drivers
                )
            )

        rows.append(
            await benchmark_io(
                "sync_shared_runtime_multi_controller",
                concurrent_controllers,
                validate_batches,
                peers,
                args,
                values_per_iteration=(
                    args.tags * args.callers
                ),
                expected_transactions=(
                    plan.transfer_count
                    * args.callers
                ),
            )
        )

    return rows


def print_results(rows, args):
    print()
    print("gecomm performance benchmark")
    print(
        "Dynamic coalescing: "
        + (
            "enabled"
            if args.coalesce_reads
            else "disabled"
        )
    )
    print("============================")
    print(
        f"Python: {platform.python_version()}"
    )
    print(
        f"Platform: {platform.platform()}"
    )
    print(
        f"Tags: {args.tags}"
    )
    print(
        f"Iterations: {args.iterations}"
    )
    print(
        f"Warmup: {args.warmup}"
    )
    print(
        f"Concurrent callers: {args.callers}"
    )
    print(
        f"Maximum payload: {args.max_payload} bytes"
    )
    print(
        f"Injected peer delay: "
        f"{args.latency_ms:g} ms per request"
    )

    print()

    header = (
        f"{'Benchmark':<42}"
        f"{'Median ms':>12}"
        f"{'P95 ms':>12}"
        f"{'Tx/iter':>10}"
        f"{'Values/s':>14}"
    )

    print(header)
    print("-" * len(header))

    for row in rows:
        print(
            f"{row['benchmark']:<42}"
            f"{row['median_ms']:>12.3f}"
            f"{row['p95_ms']:>12.3f}"
            f"{row['transactions_per_iteration']:>10.1f}"
            f"{row['values_per_second']:>14.1f}"
        )

    by_name = {
        row["benchmark"]: row
        for row in rows
    }

    baseline = by_name[
        "async_unoptimized"
    ]["median_ms"]

    automatic = by_name[
        "async_auto_optimized"
    ]["median_ms"]

    compiled = by_name[
        "async_precompiled"
    ]["median_ms"]

    print()
    print("Observed median speed ratios:")

    if automatic > 0:
        print(
            f"  Unoptimized / automatic: "
            f"{baseline / automatic:.2f}x"
        )

    if compiled > 0:
        print(
            f"  Unoptimized / compiled: "
            f"{baseline / compiled:.2f}x"
        )

        print(
            f"  Automatic / compiled: "
            f"{automatic / compiled:.2f}x"
        )

    print()
    print(
        "Synthetic loopback results only. "
        "Not physical PLC performance."
    )

    print(
        "All measured acquisitions returned "
        "the expected values."
    )


def parse_args():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--tags", type=int, default=256
    )

    parser.add_argument(
        "--iterations", type=int, default=10
    )

    parser.add_argument(
        "--warmup", type=int, default=2
    )

    parser.add_argument(
        "--callers", type=int, default=4
    )

    parser.add_argument(
        "--max-payload",
        type=int,
        default=1024,
    )

    parser.add_argument(
        "--latency-ms",
        type=float,
        default=0.0,
    )

    parser.add_argument(
        "--operation-timeout",
        type=float,
        default=120.0,
    )

    parser.add_argument(
        "--json",
        type=Path,
        default=None,
        help="Optional JSON output file",
    )

    parser.add_argument(
        "--coalesce-reads",
        action="store_true",
        help="Enable dynamic cross-caller read grouping",
    )
    args = parser.parse_args()

    if not 1 <= args.tags <= 4096:
        parser.error(
            "--tags must be between 1 and 4096"
        )

    if args.iterations < 1:
        parser.error(
            "--iterations must be positive"
        )

    if args.warmup < 1:
        parser.error(
            "--warmup must be positive"
        )

    if not 1 <= args.callers <= 32:
        parser.error(
            "--callers must be between 1 and 32"
        )

    if not 2 <= args.max_payload <= 1024:
        parser.error(
            "--max-payload must be between 2 and 1024"
        )

    if (
        not math.isfinite(args.latency_ms)
        or args.latency_ms < 0
    ):
        parser.error(
            "--latency-ms must be finite and nonnegative"
        )

    if (
        not math.isfinite(
            args.operation_timeout
        )
        or args.operation_timeout <= 0
    ):
        parser.error(
            "--operation-timeout must be finite "
            "and positive"
        )

    return args


def main():
    args = parse_args()

    rows = asyncio.run(
        run(args)
    )

    print_results(
        rows,
        args,
    )

    if args.json is not None:
        output = {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "configuration": {
                key: value
                for key, value in vars(args).items()
                if key != "json"
            },
            "results": rows,
        }

        args.json.write_text(
            json.dumps(
                output, indent=2
            ) + "\n",
            encoding="utf-8",
        )

        print(
            f"JSON results: {args.json}"
        )


if __name__ == "__main__":
    main()