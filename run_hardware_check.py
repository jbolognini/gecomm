"""Explicit, read-only SRTP hardware acceptance utility.

No controller discovery, address scanning, writes,
programming services or configuration changes.

Reports omit the connection endpoint, reference
addresses and acquired memory values.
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

from datetime import datetime, timezone
from pathlib import Path

from gecomm import (
    AsyncSrtpDriver,
    ConfigurationError,
    GecommError,
    Result,
    TagSpec,
    parse_address,
    __version__,
)


SUPPORTED_TYPES = (
    "BOOL",
    "WORD",
    "UINT",
    "INT",
    "DWORD",
    "UDINT",
    "DINT",
    "REAL",
)

MAX_REQUESTS = 64
MAX_ELEMENTS = 8192


def parse_request(text):
    """Parse an explicit physical reference definition.

    Syntax: %REFERENCE:TYPE[:COUNT]
    """

    parts = text.split(":")

    if len(parts) not in (2, 3):
        raise ValueError(
            "Use %REFERENCE:TYPE[:COUNT]"
        )

    address = parts[0].strip()
    dtype = parts[1].strip().upper()

    if not address.startswith("%"):
        raise ValueError(
            "An explicit percent-prefixed "
            "physical reference is required"
        )

    if dtype not in SUPPORTED_TYPES:
        raise ValueError(
            "Unsupported data type"
        )

    count = 1

    if len(parts) == 3:
        count = int(parts[2])

    if not 1 <= count <= 4096:
        raise ValueError(
            "Element count must be between "
            "1 and 4096"
        )

    reference = parse_address(address)

    spec = TagSpec(
        str(reference),
        dtype,
        count,
    )

    metadata = {
        "area": reference.area,
        "type": dtype,
        "count": count,
    }

    return spec, metadata


def finite_number(value):
    if type(value) is int:
        return True

    if type(value) is float:
        return math.isfinite(value)

    return False


def validate_expected(value, metadata):
    """Validate an optional known-memory expectation."""

    count = metadata["count"]
    dtype = metadata["type"]

    if count == 1:
        values = [value]

    else:
        if (
            not isinstance(value, list)
            or len(value) != count
        ):
            raise ValueError(
                "Expected array length does not "
                "match the reference definition"
            )

        values = value

    for item in values:
        if dtype == "BOOL":
            if type(item) is not bool:
                raise ValueError(
                    "Expected BOOL values must "
                    "be JSON Booleans"
                )

        elif dtype == "REAL":
            if not finite_number(item):
                raise ValueError(
                    "Expected REAL values must "
                    "be finite numbers"
                )

        elif type(item) is not int:
            raise ValueError(
                "Expected integer values must "
                "be JSON integers"
            )


def same_value(left, right):
    """Compare values without conflating BOOL and INT."""

    if isinstance(left, (tuple, list)):
        return (
            isinstance(right, (tuple, list))
            and len(left) == len(right)
            and all(
                same_value(a, b)
                for a, b in zip(left, right)
            )
        )

    if isinstance(right, (tuple, list)):
        return False

    if (
        type(left) is bool
        or type(right) is bool
    ):
        return (
            type(left) is type(right)
            and left == right
        )

    if (
        type(left) is float
        and type(right) is float
        and math.isnan(left)
        and math.isnan(right)
    ):
        return True

    return left == right


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__,
    )

    parser.add_argument(
        "--host",
        required=True,
    )

    parser.add_argument(
        "--port",
        type=int,
        default=18245,
    )

    parser.add_argument(
        "--authorized",
        action="store_true",
        help="Confirm authorization to read this endpoint",
    )

    parser.add_argument(
        "--family",
        default="unspecified",
    )

    parser.add_argument(
        "--cpu",
        default="unspecified",
    )

    parser.add_argument(
        "--ethernet-module",
        default="unspecified",
    )

    parser.add_argument(
        "--cpu-firmware",
        default="unspecified",
    )

    parser.add_argument(
        "--ethernet-firmware",
        default="unspecified",
    )

    parser.add_argument(
        "--read",
        action="append",
        required=True,
        metavar="%REFERENCE:TYPE[:COUNT]",
    )

    parser.add_argument(
        "--expect",
        action="append",
        default=[],
        metavar="ORDINAL=JSON_VALUE",
    )

    parser.add_argument(
        "--repeat",
        type=int,
        default=3,
    )

    parser.add_argument(
        "--max-payload",
        type=int,
        default=1024,
    )

    parser.add_argument(
        "--connect-timeout",
        type=float,
        default=5.0,
    )

    parser.add_argument(
        "--request-timeout",
        type=float,
        default=2.0,
    )

    parser.add_argument(
        "--operation-timeout",
        type=float,
        default=10.0,
    )

    parser.add_argument(
        "--read-retries",
        type=int,
        default=0,
    )

    parser.add_argument(
        "--compare",
        action="store_true",
        help=(
            "Compare compiled, optimized and "
            "unoptimized acquisition modes"
        ),
    )

    parser.add_argument(
        "--stable",
        action="store_true",
        help=(
            "Require identical values across "
            "acquisition modes"
        ),
    )

    parser.add_argument(
        "--json",
        type=Path,
        default=None,
    )

    args = parser.parse_args(argv)

    if not args.authorized:
        parser.error(
            "Explicit --authorized confirmation "
            "is required"
        )

    if not args.host.strip():
        parser.error(
            "An explicit host is required"
        )

    if args.stable and not args.compare:
        parser.error(
            "--stable requires --compare"
        )

    for value, name, low, high in (
        (args.port, "port", 1, 65535),
        (args.repeat, "repeat", 1, 100),
        (args.max_payload, "max-payload", 2, 1024),
        (args.read_retries, "read-retries", 0, 10),
        (args.connect_timeout, "connect-timeout", 0.1, 60),
        (args.request_timeout, "request-timeout", 0.1, 60),
        (args.operation_timeout, "operation-timeout", 0.1, 60),
    ):
        if (
            not math.isfinite(value)
            or not low <= value <= high
        ):
            parser.error(
                f"{name} must be between "
                f"{low} and {high}"
            )

    if not 1 <= len(args.read) <= MAX_REQUESTS:
        parser.error(
            f"At most {MAX_REQUESTS} explicit "
            "references are permitted"
        )

    args.specs = []
    args.metadata = []

    for index, text in enumerate(
        args.read, start=1
    ):
        try:
            spec, metadata = parse_request(text)

        except (
            ValueError,
            GecommError,
            OverflowError,
        ):
            parser.error(
                f"Invalid read definition "
                f"at ordinal {index}"
            )

        metadata["ordinal"] = index

        args.specs.append(spec)
        args.metadata.append(metadata)

    total_elements = sum(
        entry["count"]
        for entry in args.metadata
    )

    if total_elements > MAX_ELEMENTS:
        parser.error(
            f"At most {MAX_ELEMENTS} total "
            "logical elements are permitted"
        )

    args.expected = {}

    for definition in args.expect:
        try:
            ordinal, text = definition.split(
                "=", 1
            )

            ordinal = int(ordinal)

            if not 1 <= ordinal <= len(args.specs):
                raise ValueError(
                    "Invalid expected-value ordinal"
                )

            if ordinal in args.expected:
                raise ValueError(
                    "Duplicate expected-value ordinal"
                )

            expected = json.loads(text)

            validate_expected(
                expected,
                args.metadata[ordinal - 1],
            )

        except (
            ValueError,
            TypeError,
            OverflowError,
        ):
            parser.error(
                "Invalid expected-value definition"
            )

        args.expected[ordinal] = expected

    if (
        args.json is not None
        and args.json.exists()
    ):
        parser.error(
            "Report destination already exists"
        )

    return args


def normalize_results(results, expected_count):
    if isinstance(results, Result):
        results = (results,)

    else:
        results = tuple(results)

    if (
        len(results) != expected_count
        or any(
            not isinstance(result, Result)
            for result in results
        )
    ):
        raise AssertionError(
            "Unexpected public driver result shape"
        )

    return results


def make_mode_stats(metadata):
    return {
        "acquisitions": 0,
        "successful_results": 0,
        "failed_results": 0,
        "expected_value_checks": 0,
        "expected_value_mismatches": 0,
        "durations": [],
        "references": [
            {
                **entry,
                "successful_results": 0,
                "failed_results": 0,
                "expected_value_mismatches": 0,
                "status_counts": {},
                "plc_status_counts": {},
            }
            for entry in metadata
        ],
    }


def record_results(
    stats,
    results,
    elapsed,
    expected,
):
    stats["acquisitions"] += 1

    stats["durations"].append(elapsed)

    for index, result in enumerate(
        results
    ):
        reference = stats["references"][index]

        status = result.status
        code = status.code.value

        counts = reference["status_counts"]

        counts[code] = counts.get(code, 0) + 1

        if status.major is not None:
            key = (
                f"{status.major}:"
                f"{status.minor}"
            )

            counts = reference[
                "plc_status_counts"
            ]

            counts[key] = counts.get(key, 0) + 1

        if not result.ok:
            stats["failed_results"] += 1
            reference["failed_results"] += 1

            continue

        stats["successful_results"] += 1
        reference["successful_results"] += 1

        ordinal = index + 1

        if ordinal in expected:
            stats["expected_value_checks"] += 1

            if not same_value(
                result.value,
                expected[ordinal],
            ):
                stats[
                    "expected_value_mismatches"
                ] += 1

                reference[
                    "expected_value_mismatches"
                ] += 1


def record_comparison(
    stats,
    baseline,
    other,
):
    for index, (left, right) in enumerate(
        zip(baseline, other)
    ):
        reference = stats["references"][index]

        if not left.ok or not right.ok:
            stats["skipped"] += 1
            reference["skipped"] += 1

            continue

        stats["compared"] += 1
        reference["compared"] += 1

        if not same_value(
            left.value,
            right.value,
        ):
            stats["different"] += 1
            reference["different"] += 1


async def run_check(args):
    """Perform only the explicitly selected acquisitions."""

    if not args.authorized:
        raise ConfigurationError(
            "Endpoint authorization is required"
        )

    driver = AsyncSrtpDriver(
        args.host,
        args.port,
        allow_write=False,
        coalesce_reads=False,
        max_payload=args.max_payload,
        connect_timeout=args.connect_timeout,
        request_timeout=args.request_timeout,
        operation_timeout=args.operation_timeout,
        read_retries=args.read_retries,
    )

    specs = tuple(args.specs)

    try:
        # Compile and validate every definition
        # before opening any network connection.
        plan = driver.compile_read(
            *specs
        )

        if any(
            item.error is not None
            for item in plan.items
        ):
            raise ConfigurationError(
                "Acceptance plan contains invalid "
                "or unsupported memory definitions"
            )

        modes = ["compiled"]

        if args.compare:
            modes.extend(
                ("optimized", "unoptimized")
            )

        measurements = {
            mode: make_mode_stats(
                args.metadata
            )
            for mode in modes
        }

        comparisons = {
            mode: {
                "compared": 0,
                "different": 0,
                "skipped": 0,
                "references": [
                    {
                        "ordinal": entry["ordinal"],
                        "compared": 0,
                        "different": 0,
                        "skipped": 0,
                    }
                    for entry in args.metadata
                ],
            }
            for mode in modes[1:]
        }

        started = time.monotonic()

        await driver.open()

        for _ in range(args.repeat):
            baseline = None

            for mode in modes:
                before = time.monotonic()

                if mode == "compiled":
                    results = await driver.execute(
                        plan
                    )

                else:
                    results = await driver.read(
                        *specs,
                        optimize=(
                            mode == "optimized"
                        ),
                    )

                elapsed = (
                    time.monotonic() - before
                )

                results = normalize_results(
                    results,
                    len(specs),
                )

                record_results(
                    measurements[mode],
                    results,
                    elapsed,
                    args.expected,
                )

                if mode == "compiled":
                    baseline = results

                else:
                    record_comparison(
                        comparisons[mode],
                        baseline,
                        results,
                    )

        elapsed = (
            time.monotonic() - started
        )

        passed = True

        for stats in measurements.values():
            durations = stats.pop(
                "durations"
            )

            stats["median_duration_ms"] = (
                statistics.median(durations)
                * 1000
            )

            stats["max_duration_ms"] = (
                max(durations) * 1000
            )

            if (
                stats["failed_results"]
                or stats["expected_value_mismatches"]
            ):
                passed = False

        if args.stable and any(
            comparison["different"]
            for comparison in comparisons.values()
        ):
            passed = False

        return {
            "report_format": 1,
            "test_kind": (
                "operator-configured "
                "read-only SRTP endpoint"
            ),
            "physical_hardware_verified": False,
            "gecomm_version": __version__,
            "timestamp_utc": (
                datetime.now(timezone.utc)
                .isoformat()
            ),
            "environment": {
                "python": (
                    platform.python_version()
                ),
                "system": platform.system(),
            },
            "operator_supplied_controller": {
                "family": args.family,
                "cpu": args.cpu,
                "ethernet_module": (
                    args.ethernet_module
                ),
                "cpu_firmware": (
                    args.cpu_firmware
                ),
                "ethernet_firmware": (
                    args.ethernet_firmware
                ),
            },
            "configuration": {
                "repeat": args.repeat,
                "max_payload": args.max_payload,
                "read_retries": args.read_retries,
                "connect_timeout": (
                    args.connect_timeout
                ),
                "request_timeout": (
                    args.request_timeout
                ),
                "operation_timeout": (
                    args.operation_timeout
                ),
                "write_enabled": False,
                "stable_values_required": (
                    args.stable
                ),
                "expected_value_ordinals": (
                    sorted(args.expected)
                ),
            },
            "compiled_plan": {
                "logical_requests": (
                    plan.request_count
                ),
                "logical_elements": sum(
                    entry["count"]
                    for entry in args.metadata
                ),
                "planned_transfers": (
                    plan.transfer_count
                ),
            },
            "elapsed_seconds": elapsed,
            "measurements": measurements,
            "comparisons": comparisons,
            "passed": passed,
        }

    finally:
        await driver.close()


def main(argv=None):
    args = parse_args(argv)

    try:
        report = asyncio.run(
            run_check(args)
        )

        encoded = json.dumps(
            report,
            indent=2,
            allow_nan=False,
        ) + "\n"

        if args.json is not None:
            # Never overwrite an existing report.
            with args.json.open(
                "x",
                encoding="utf-8",
            ) as handle:
                handle.write(encoded)

        print(
            encoded,
            end="",
        )

        return 0 if report["passed"] else 1

    except (
        GecommError,
        OSError,
    ) as error:
        # Exception messages can contain endpoint
        # addresses or other local details.
        print(
            "Acceptance utility failed: "
            + type(error).__name__,
            file=sys.stderr,
        )

        return 2

    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())