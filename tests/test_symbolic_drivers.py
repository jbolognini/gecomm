"""Symbolic driver and planner integration tests."""

import asyncio
import struct
import unittest

from gecomm import (
    AsyncSrtpDriver,
    CatalogEntry,
    ConfigurationError,
    SrtpDriver,
    StatusCode,
    TagCatalog,
    TagSpec,
    WriteOutcome,
    compile_read,
)

from test_session import ScriptedPeer
from test_write_lifecycle import WritePeer
from test_bit_writes import BitPeer


def make_catalog():
    return TagCatalog([
        CatalogEntry(
            "Tank_Level",
            TagSpec("%R100", "REAL"),
        ),
        CatalogEntry(
            "Pump_Setpoint",
            TagSpec("%R102", "INT"),
        ),
        CatalogEntry(
            "Pump_Running",
            TagSpec("%M5", "BOOL"),
        ),
        CatalogEntry(
            "History",
            TagSpec("%R200", "INT", 2),
        ),
        CatalogEntry(
            "Setpoint_Alias",
            TagSpec("%R102", "UINT"),
        ),
        CatalogEntry(
            "R100",
            TagSpec("%R300", "WORD"),
        ),
    ])


class SymbolicPlannerTests(unittest.TestCase):

    def test_standalone_compiler(self):
        catalog = make_catalog()

        plan = compile_read(
            "Tank_Level",
            "Pump_Setpoint",
            "%R103",
            catalog=catalog,
        )

        self.assertEqual(
            plan.transfer_count, 1
        )

        self.assertEqual(
            [
                item.label
                for item in plan.items
            ],
            [
                "Tank_Level",
                "Pump_Setpoint",
                "%R103",
            ],
        )

        self.assertEqual(
            plan.items[0].spec,
            TagSpec("%R100", "REAL"),
        )

    def test_aliases_share_physical_acquisition(self):
        plan = compile_read(
            "Pump_Setpoint",
            "Setpoint_Alias",
            catalog=make_catalog(),
        )

        self.assertEqual(
            plan.transfer_count, 1
        )

        self.assertEqual(
            plan.items[0].spec.dtype,
            "INT",
        )

        self.assertEqual(
            plan.items[1].spec.dtype,
            "UINT",
        )

    def test_ambiguous_name_rejected(self):
        catalog = make_catalog()

        plan = compile_read(
            "R100",
            "%R100",
            catalog.resolve("R100"),
            catalog=catalog,
        )

        self.assertEqual(
            plan.items[0].error.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            str(plan.items[1].spec.reference),
            "%R100",
        )

        self.assertEqual(
            str(plan.items[2].spec.reference),
            "%R300",
        )

    def test_catalog_type_validation(self):
        with self.assertRaises(
            ConfigurationError
        ):
            compile_read(
                "%R1", catalog={}
            )


class SymbolicDriverTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(
        self,
        peer_type=ScriptedPeer,
    ):
        peer = await peer_type().start()

        self.addAsyncCleanup(peer.close)

        return peer

    def driver(self, peer, **options):
        settings = {
            "catalog": make_catalog(),
        }

        settings.update(options)

        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **settings,
        )

        self.addAsyncCleanup(driver.close)

        return driver

    async def test_scalar_symbolic_read(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.read(
            " pump_setpoint "
        )

        self.assertTrue(result)

        self.assertEqual(
            result.tag,
            " pump_setpoint ",
        )

        self.assertEqual(
            result.address, "%R102"
        )

        self.assertEqual(
            result.type, "INT"
        )

        self.assertEqual(
            result.value, 102
        )

    async def test_mixed_symbolic_and_physical_read(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            "Pump_Setpoint",
            "Tank_Level",
            "%R103",
            "Setpoint_Alias",
        )

        expected_real = struct.unpack(
            "<f",
            struct.pack("<HH", 100, 101),
        )[0]

        self.assertEqual(
            [r.value for r in results],
            [102, expected_real, 103, 102],
        )

        self.assertEqual(
            [r.address for r in results],
            [
                "%R102",
                "%R100",
                "%R103",
                "%R102",
            ],
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_unoptimized_symbolic_reads(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            "Pump_Setpoint",
            "Setpoint_Alias",
            optimize=False,
        )

        self.assertEqual(
            [r.value for r in results],
            [102, 102],
        )

        self.assertEqual(
            len(peer.requests), 2
        )

    async def test_catalog_array_metadata(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.read(
            "History"
        )

        self.assertEqual(
            result.value,
            (200, 201),
        )

        self.assertEqual(
            result.tag, "History"
        )

        self.assertEqual(
            result.type, "INT"
        )

    async def test_conflicting_overrides_rejected(self):
        peer = await self.peer()
        driver = self.driver(peer)

        first = await driver.read(
            "Tank_Level",
            dtype="INT",
        )

        second = await driver.read(
            "History",
            count=1,
        )

        self.assertEqual(
            first.status.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            second.status.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_unknown_and_ambiguous_requests(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            "Missing_Tag",
            "R100",
            "Pump_Setpoint",
        )

        for result in results[:2]:
            self.assertFalse(result)

            self.assertEqual(
                result.status.code,
                StatusCode.INVALID_REQUEST,
            )

        self.assertEqual(
            results[2].value, 102
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_explicit_physical_and_symbolic_resolution(self):
        peer = await self.peer()
        driver = self.driver(peer)

        physical = await driver.read(
            "%R100"
        )

        symbolic = await driver.read(
            driver.catalog.resolve("R100")
        )

        self.assertEqual(
            physical.value, 100
        )

        self.assertEqual(
            symbolic.value, 300
        )

    async def test_compiled_plan_preserves_symbolic_labels(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            "Tank_Level",
            "Pump_Setpoint",
        )

        for _ in range(2):
            results = await driver.execute(
                plan
            )

            self.assertEqual(
                [r.tag for r in results],
                [
                    "Tank_Level",
                    "Pump_Setpoint",
                ],
            )

            self.assertTrue(all(results))

        self.assertEqual(
            len(peer.requests), 2
        )

    async def test_compiled_addresses_not_reresolved(self):
        peer = await self.peer()

        first = self.driver(peer)

        second = self.driver(
            peer,
            catalog=TagCatalog([
                CatalogEntry(
                    "Pump_Setpoint",
                    TagSpec("%R300", "INT"),
                ),
            ]),
        )

        plan = first.compile_read(
            "Pump_Setpoint"
        )

        result = await second.execute(plan)

        self.assertEqual(
            result.tag, "Pump_Setpoint"
        )

        self.assertEqual(
            result.address, "%R102"
        )

        self.assertEqual(
            result.value, 102
        )

        fresh = await second.read(
            "Pump_Setpoint"
        )

        self.assertEqual(
            fresh.value, 300
        )

    async def test_symbolic_verified_register_write(self):
        peer = await self.peer(WritePeer)

        driver = self.driver(
            peer,
            allow_write=True,
        )

        result = await driver.write(
            "Pump_Setpoint",
            -123,
            verify=True,
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.VERIFIED,
        )

        self.assertEqual(
            result.tag,
            "Pump_Setpoint",
        )

        self.assertEqual(
            result.address, "%R102"
        )

        self.assertEqual(
            result.value, -123
        )

        self.assertEqual(
            peer.writes,
            [(102, struct.pack("<h", -123))],
        )

    async def test_symbolic_verified_marker_write(self):
        peer = await self.peer(BitPeer)

        driver = self.driver(
            peer,
            allow_write=True,
        )

        result = await driver.write(
            "Pump_Running",
            True,
            verify=True,
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.VERIFIED,
        )

        self.assertEqual(
            result.tag, "Pump_Running"
        )

        self.assertIs(result.value, True)

        self.assertEqual(
            peer.writes, [(5, True)]
        )

    async def test_symbolic_write_requires_authorization(self):
        peer = await self.peer(WritePeer)

        driver = self.driver(peer)

        result = await driver.write(
            "Pump_Setpoint", 123
        )

        self.assertEqual(
            result.status.code,
            StatusCode.WRITE_DISABLED,
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_invalid_symbolic_writes_never_connect(self):
        peer = await self.peer(WritePeer)

        driver = self.driver(
            peer,
            allow_write=True,
        )

        for name, value, options in (
            ("Missing_Tag", 123, {}),
            ("R100", 123, {}),
            ("History", [1, 2], {}),
            (
                "Pump_Setpoint",
                123,
                {"dtype": "REAL"},
            ),
        ):
            result = await driver.write(
                name, value, **options
            )

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.NOT_ATTEMPTED,
            )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_sync_symbolic_interface(self):
        peer = await self.peer(WritePeer)

        driver = SrtpDriver(
            "127.0.0.1",
            peer.port,
            catalog=make_catalog(),
            allow_write=True,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            driver.close,
        )

        written = await asyncio.to_thread(
            driver.write,
            "Pump_Setpoint",
            567,
            verify=True,
        )

        self.assertEqual(
            written.write_outcome,
            WriteOutcome.VERIFIED,
        )

        result = await asyncio.to_thread(
            driver.read,
            "Pump_Setpoint",
        )

        self.assertEqual(
            result.value, 567
        )

        plan = driver.compile_read(
            "Pump_Setpoint",
            "Setpoint_Alias",
        )

        results = await asyncio.to_thread(
            driver.execute,
            plan,
        )

        self.assertEqual(
            [r.value for r in results],
            [567, 567],
        )

        self.assertEqual(
            [r.tag for r in results],
            [
                "Pump_Setpoint",
                "Setpoint_Alias",
            ],
        )

    async def test_symbolic_coalescing_preserves_labels(self):
        peer = await self.peer()

        driver = self.driver(
            peer,
            coalesce_reads=True,
        )

        first, second = await asyncio.gather(
            driver.read("Pump_Setpoint"),
            driver.read("Setpoint_Alias"),
        )

        self.assertEqual(
            first.tag, "Pump_Setpoint"
        )

        self.assertEqual(
            second.tag, "Setpoint_Alias"
        )

        self.assertEqual(
            first.value, second.value
        )

        self.assertEqual(
            first.type, "INT"
        )

        self.assertEqual(
            second.type, "UINT"
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_invalid_driver_catalog(self):
        for driver_type in (
            AsyncSrtpDriver,
            SrtpDriver,
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                driver_type(
                    "127.0.0.1",
                    catalog={},
                )

    async def test_no_catalog_preserves_physical_access(self):
        peer = await self.peer()

        driver = self.driver(
            peer, catalog=None
        )

        result = await driver.read("R100")

        self.assertEqual(
            result.value, 100
        )

        self.assertIsNone(driver.catalog)


if __name__ == "__main__":
    unittest.main()