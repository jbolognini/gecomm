"""Offline validation of the hardware acceptance utility."""

import asyncio
import contextlib
import io
import json
import unittest

from gecomm import ConfigurationError

from run_hardware_check import (
    parse_args,
    run_check,
    same_value,
)

from test_session import ScriptedPeer


class HardwareCheckConfigurationTests(
    unittest.TestCase
):

    def args(self, *extra):
        return parse_args([
            "--host", "127.0.0.1",
            "--authorized",
            "--read", "%R100:INT",
            *extra,
        ])

    def reject(self, arguments):
        with contextlib.redirect_stderr(
            io.StringIO()
        ):
            with self.assertRaises(SystemExit):
                parse_args(arguments)

    def test_requires_explicit_authorization(self):
        self.reject([
            "--host", "127.0.0.1",
            "--read", "%R100:INT",
        ])

    def test_requires_physical_address(self):
        self.reject([
            "--host", "127.0.0.1",
            "--authorized",
            "--read", "Tank_Level:INT",
        ])

    def test_array_expected_values(self):
        args = parse_args([
            "--host", "127.0.0.1",
            "--authorized",
            "--read", "%R100:INT:3",
            "--expect", "1=[100,101,102]",
        ])

        self.assertEqual(
            args.expected[1],
            [100, 101, 102],
        )

        self.assertEqual(
            args.metadata[0]["count"],
            3,
        )

    def test_expected_array_length_validation(self):
        self.reject([
            "--host", "127.0.0.1",
            "--authorized",
            "--read", "%R100:INT:3",
            "--expect", "1=[100,101]",
        ])

    def test_duplicate_expected_value_rejected(self):
        self.reject([
            "--host", "127.0.0.1",
            "--authorized",
            "--read", "%R100:INT",
            "--expect", "1=100",
            "--expect", "1=101",
        ])

    def test_boolean_expectation_is_type_checked(self):
        self.reject([
            "--host", "127.0.0.1",
            "--authorized",
            "--read", "%M1:BOOL",
            "--expect", "1=1",
        ])

    def test_nonfinite_expected_real_rejected(self):
        self.reject([
            "--host", "127.0.0.1",
            "--authorized",
            "--read", "%R100:REAL",
            "--expect", "1=NaN",
        ])

    def test_stable_requires_comparison(self):
        self.reject([
            "--host", "127.0.0.1",
            "--authorized",
            "--read", "%R100:INT",
            "--stable",
        ])

    def test_invalid_resource_limits(self):
        for option, value in (
            ("--repeat", "0"),
            ("--repeat", "101"),
            ("--max-payload", "1025"),
            ("--read-retries", "-1"),
            ("--operation-timeout", "inf"),
            ("--port", "65536"),
        ):
            with self.subTest(
                option=option,
                value=value,
            ):
                self.reject([
                    "--host", "127.0.0.1",
                    "--authorized",
                    "--read", "%R100:INT",
                    option, value,
                ])

    def test_value_comparison(self):
        self.assertTrue(
            same_value(
                (100, 101),
                [100, 101],
            )
        )

        self.assertFalse(
            same_value(True, 1)
        )

        self.assertFalse(
            same_value(False, 0)
        )

        self.assertTrue(
            same_value(
                float("nan"),
                float("nan"),
            )
        )


class HardwareCheckIntegrationTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await ScriptedPeer(
            behavior=behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def args(self, peer, *extra):
        return parse_args([
            "--host", "127.0.0.1",
            "--port", str(peer.port),
            "--authorized",
            "--family", "Synthetic test endpoint",
            "--read", "%R100:INT",
            "--repeat", "1",
            *extra,
        ])

    async def test_read_only_report(self):
        peer = await self.peer()

        args = self.args(
            peer,
            "--expect", "1=100",
        )

        report = await run_check(args)

        self.assertTrue(
            report["passed"]
        )

        self.assertFalse(
            report["configuration"][
                "write_enabled"
            ]
        )

        self.assertFalse(
            report["physical_hardware_verified"]
        )

        self.assertEqual(
            report["measurements"]["compiled"][
                "expected_value_checks"
            ],
            1,
        )

        self.assertEqual(
            len(peer.requests),
            1,
        )

        self.assertTrue(
            all(
                request[42] == 4
                for _, request in peer.requests
            )
        )

    async def test_report_omits_endpoint_and_addresses(self):
        peer = await self.peer()

        report = await run_check(
            self.args(peer)
        )

        encoded = json.dumps(report)

        self.assertNotIn(
            "127.0.0.1",
            encoded,
        )

        self.assertNotIn(
            "%R100",
            encoded,
        )

        reference = report[
            "measurements"
        ]["compiled"]["references"][0]

        self.assertNotIn(
            "value",
            reference,
        )

        self.assertNotIn(
            "address",
            reference,
        )

        self.assertEqual(
            reference["ordinal"],
            1,
        )

    async def test_compiled_and_unoptimized_comparison(self):
        peer = await self.peer()

        args = self.args(
            peer,
            "--read", "%R101:INT",
            "--compare",
            "--stable",
            "--expect", "1=100",
            "--expect", "2=101",
        )

        report = await run_check(args)

        self.assertTrue(
            report["passed"]
        )

        self.assertEqual(
            report["compiled_plan"][
                "planned_transfers"
            ],
            1,
        )

        self.assertEqual(
            len(peer.requests),
            4,
        )

        self.assertEqual(
            report["comparisons"]["optimized"][
                "different"
            ],
            0,
        )

        self.assertEqual(
            report["comparisons"]["unoptimized"][
                "compared"
            ],
            2,
        )

    async def test_expected_value_mismatch_fails(self):
        peer = await self.peer()

        report = await run_check(
            self.args(
                peer,
                "--expect", "1=999",
            )
        )

        self.assertFalse(
            report["passed"]
        )

        self.assertEqual(
            report["measurements"]["compiled"][
                "expected_value_mismatches"
            ],
            1,
        )

    async def test_changing_values_are_informational(self):
        counter = 0

        async def behavior(
            connection,
            request,
            reply,
        ):
            nonlocal counter

            counter += 1

            modified = bytearray(reply)

            modified[44:46] = (
                counter.to_bytes(
                    2, "little"
                )
            )

            return bytes(modified)

        peer = await self.peer(behavior)

        report = await run_check(
            self.args(
                peer,
                "--compare",
            )
        )

        self.assertTrue(
            report["passed"]
        )

        self.assertEqual(
            report["comparisons"]["optimized"][
                "different"
            ],
            1,
        )

    async def test_stable_value_mismatch_fails(self):
        counter = 0

        async def behavior(
            connection,
            request,
            reply,
        ):
            nonlocal counter

            counter += 1

            modified = bytearray(reply)

            modified[44:46] = (
                counter.to_bytes(
                    2, "little"
                )
            )

            return bytes(modified)

        peer = await self.peer(behavior)

        report = await run_check(
            self.args(
                peer,
                "--compare",
                "--stable",
            )
        )

        self.assertFalse(
            report["passed"]
        )

    async def test_failed_acquisition_is_reported(self):
        async def behavior(
            connection,
            request,
            reply,
        ):
            return None

        peer = await self.peer(behavior)

        report = await run_check(
            self.args(peer)
        )

        self.assertFalse(
            report["passed"]
        )

        stats = report["measurements"][
            "compiled"
        ]

        self.assertEqual(
            stats["failed_results"],
            1,
        )

        self.assertEqual(
            stats["successful_results"],
            0,
        )

    async def test_invalid_plan_prevents_network_io(self):
        peer = await self.peer()

        args = parse_args([
            "--host", "127.0.0.1",
            "--port", str(peer.port),
            "--authorized",
            "--read", "%R65536:REAL",
        ])

        with self.assertRaises(
            ConfigurationError
        ):
            await run_check(args)

        self.assertEqual(
            peer.connections,
            0,
        )


if __name__ == "__main__":
    unittest.main()