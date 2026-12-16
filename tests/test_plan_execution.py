"""Compiled read execution and reuse regression tests."""

import asyncio
import struct
import unittest

from concurrent.futures import ThreadPoolExecutor

from gecomm import (
    AsyncSrtpDriver,
    ConfigurationError,
    ReadPlan,
    Result,
    SrtpDriver,
    StatusCode,
    TagSpec,
    compile_read,
)

from test_session import ScriptedPeer
from test_write_lifecycle import WritePeer


class PlanExecutionTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(
        self,
        behavior=None,
        peer_type=ScriptedPeer,
    ):
        peer = await peer_type(
            behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def driver(self, peer, **options):
        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **options,
        )

        self.addAsyncCleanup(driver.close)

        return driver

    def sync_driver(self, peer, **options):
        driver = SrtpDriver(
            "127.0.0.1",
            peer.port,
            **options,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            driver.close,
        )

        return driver

    async def test_compile_does_not_connect(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            "%R100", "%R101"
        )

        self.assertIsInstance(
            plan, ReadPlan
        )

        self.assertEqual(
            plan.transfer_count, 1
        )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_one_hundred_registers_one_transaction(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            *(
                f"%R{i}"
                for i in range(100, 200)
            )
        )

        results = await driver.execute(plan)

        self.assertEqual(
            len(results), 100
        )

        self.assertTrue(all(results))

        self.assertEqual(
            [r.value for r in results],
            list(range(100, 200)),
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_single_request_result_shape(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            "%R100"
        )

        result = await driver.execute(plan)

        self.assertIsInstance(
            result, Result
        )

        self.assertEqual(
            result.value, 100
        )

    async def test_mixed_types_and_original_order(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            "%R103",
            TagSpec("%R101", "REAL"),
            " r00100 ",
            TagSpec("%R100", "INT"),
        )

        results = await driver.execute(plan)

        expected_real = struct.unpack(
            "<f",
            struct.pack("<HH", 101, 102),
        )[0]

        self.assertEqual(
            [r.value for r in results],
            [103, expected_real, 100, 100],
        )

        self.assertEqual(
            results[2].tag,
            " r00100 ",
        )

        self.assertEqual(
            results[2].address,
            "%R100",
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_split_array_reconstruction(self):
        peer = await self.peer()

        driver = self.driver(
            peer, max_payload=8
        )

        plan = driver.compile_read(
            "%R100{10}"
        )

        result = await driver.execute(plan)

        self.assertEqual(
            result.value,
            tuple(range(100, 110)),
        )

        self.assertEqual(
            len(peer.requests), 3
        )

    async def test_discrete_reconstruction(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            "%M1",
            "%M2",
            "%M7{10}",
        )

        results = await driver.execute(plan)

        expected = tuple(
            bool((byte >> bit) & 1)
            for byte in (0xA5, 0xA6)
            for bit in range(8)
        )

        self.assertEqual(
            [r.value for r in results],
            [
                True,
                False,
                expected[6:16],
            ],
        )

        self.assertTrue(all(results))

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_invalid_items_preserve_positions(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            "%R100",
            "invalid",
            "%R65535{4}",
            "%R101",
        )

        results = await driver.execute(plan)

        self.assertEqual(
            results[0].value, 100
        )

        self.assertEqual(
            results[3].value, 101
        )

        for index in (1, 2):
            self.assertEqual(
                results[index].status.code,
                StatusCode.INVALID_REQUEST,
            )

            self.assertIsNone(
                results[index].value
            )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_all_invalid_plan_never_connects(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            "invalid", "%R0"
        )

        results = await driver.execute(plan)

        self.assertEqual(
            [r.status.code for r in results],
            [
                StatusCode.INVALID_REQUEST,
                StatusCode.INVALID_REQUEST,
            ],
        )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_incompatible_plan_rejected_locally(self):
        peer = await self.peer()

        driver = self.driver(
            peer, max_payload=4
        )

        plan = compile_read(
            "%R100{10}"
        )

        with self.assertRaises(
            ConfigurationError
        ):
            await driver.execute(plan)

        self.assertEqual(
            peer.connections, 0
        )

    async def test_actual_block_size_determines_compatibility(self):
        peer = await self.peer()

        driver = self.driver(
            peer, max_payload=4
        )

        plan = compile_read(
            "%R100{2}",
            max_payload=1024,
        )

        result = await driver.execute(plan)

        self.assertEqual(
            result.value,
            (100, 101),
        )

    async def test_wrong_plan_type_rejected(self):
        peer = await self.peer()
        driver = self.driver(peer)

        with self.assertRaises(
            ConfigurationError
        ):
            await driver.execute(
                "%R100"
            )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_merged_block_error_propagation(self):
        async def behavior(connection, request, reply):
            offset = int.from_bytes(
                request[44:46],
                "little",
            )

            if offset == 99:
                frame = bytearray(reply)

                frame[31] = 0xD1
                frame[42:44] = b"\x01\x07"

                return bytes(frame)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = driver.compile_read(
            "%R100",
            "%R101",
            "%R200",
        )

        results = await driver.execute(plan)

        for result in results[:2]:
            self.assertEqual(
                result.status.code,
                StatusCode.PLC_ERROR,
            )

            self.assertEqual(
                result.status.major, 1
            )

            self.assertEqual(
                result.status.minor, 7
            )

            self.assertIsNone(result.value)

        self.assertEqual(
            results[2].value, 200
        )

        self.assertEqual(
            len(peer.requests), 2
        )

    async def test_incomplete_array_discarded(self):
        async def behavior(connection, request, reply):
            offset = int.from_bytes(
                request[44:46],
                "little",
            )

            if offset == 101:
                frame = bytearray(reply)

                frame[31] = 0xD1
                frame[42:44] = b"\x01\x07"

                return bytes(frame)

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, max_payload=4
        )

        plan = driver.compile_read(
            "%R100{6}",
            "%R200",
        )

        first, second = await driver.execute(
            plan
        )

        self.assertFalse(first)

        self.assertIsNone(first.value)

        self.assertEqual(
            first.status.code,
            StatusCode.PLC_ERROR,
        )

        self.assertEqual(
            second.value, 200
        )

        # The third array block cannot contribute
        # to any successful result after failure.
        self.assertEqual(
            len(peer.requests), 3
        )

    async def test_plan_reuse_acquires_fresh_values(self):
        peer = await self.peer(
            peer_type=WritePeer
        )

        driver = self.driver(
            peer, allow_write=True
        )

        plan = driver.compile_read(
            "%R100", "%R101"
        )

        first = await driver.execute(plan)

        written = await driver.write(
            "%R100", 321
        )

        self.assertTrue(written)

        second = await driver.execute(plan)

        self.assertEqual(
            [r.value for r in first],
            [100, 101],
        )

        self.assertEqual(
            [r.value for r in second],
            [321, 101],
        )

        self.assertIsNot(
            first[0], second[0]
        )

        self.assertEqual(
            plan.transfer_count, 1
        )

    async def test_sync_compiled_execution(self):
        peer = await self.peer()
        driver = self.sync_driver(peer)

        plan = driver.compile_read(
            "%R100",
            "%R101",
            "%R102",
        )

        results = await asyncio.to_thread(
            driver.execute,
            plan,
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 101, 102],
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_concurrent_sync_plan_reuse(self):
        peer = await self.peer()
        driver = self.sync_driver(peer)

        plan = driver.compile_read(
            "%R100", "%R101"
        )

        def run():
            with ThreadPoolExecutor(
                max_workers=4
            ) as pool:
                return list(
                    pool.map(
                        driver.execute,
                        [plan] * 12,
                    )
                )

        batches = await asyncio.to_thread(
            run
        )

        for results in batches:
            self.assertEqual(
                [r.value for r in results],
                [100, 101],
            )

        self.assertEqual(
            len(peer.requests), 12
        )

        self.assertEqual(
            len({id(b[0]) for b in batches}),
            12,
        )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_plan_shared_across_controllers(self):
        first_peer = await self.peer()
        second_peer = await self.peer()

        first = self.driver(first_peer)
        second = self.driver(second_peer)

        plan = compile_read(
            "%R100", "%R101"
        )

        a, b = await asyncio.gather(
            first.execute(plan),
            second.execute(plan),
        )

        self.assertEqual(
            [r.value for r in a],
            [100, 101],
        )

        self.assertEqual(
            [r.value for r in b],
            [100, 101],
        )

        self.assertIsNot(
            a[0], b[0]
        )

        self.assertEqual(
            len(first_peer.requests), 1
        )

        self.assertEqual(
            len(second_peer.requests), 1
        )

    async def test_queued_plan_expires_without_transmission(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()

            await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        active = asyncio.create_task(
            driver.read("%R1")
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            plan = driver.compile_read(
                "%R100",
                "%R101",
            )

            expired = await driver.execute(
                plan,
                timeout=0.05,
            )

            self.assertEqual(
                [r.status.code for r in expired],
                [
                    StatusCode.DEADLINE_EXCEEDED,
                    StatusCode.DEADLINE_EXCEEDED,
                ],
            )

            self.assertEqual(
                len(peer.requests), 1
            )

        finally:
            release.set()

            await asyncio.gather(
                active,
                return_exceptions=True,
            )

    async def test_plan_retains_write_ordering_barrier(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if (
                request[42] == 4
                and request[44:46] == b"\x63\x00"
            ):
                received.set()

                await release.wait()

            return reply

        peer = await self.peer(
            behavior,
            peer_type=WritePeer,
        )

        driver = self.driver(
            peer, allow_write=True
        )

        plan = driver.compile_read(
            "%R100",
            "%R101",
            "%R200",
        )

        active = asyncio.create_task(
            driver.execute(plan)
        )

        write = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            write = asyncio.create_task(
                driver.write("%R200", 999)
            )

            await asyncio.sleep(0)

            self.assertEqual(
                driver._session.logical_pending,
                2,
            )

            self.assertEqual(
                len(peer.requests), 1
            )

            release.set()

            before, written = await asyncio.gather(
                active, write
            )

            self.assertEqual(
                [r.value for r in before],
                [100, 101, 200],
            )

            self.assertTrue(written)

        finally:
            release.set()

            tasks = [active]

            if write is not None:
                tasks.append(write)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(
            [r[42] for _, r in peer.requests],
            [4, 4, 7],
        )


if __name__ == "__main__":
    unittest.main()