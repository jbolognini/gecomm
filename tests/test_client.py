"""End-to-end typed-read driver tests."""

import asyncio
import struct
import unittest

from concurrent.futures import ThreadPoolExecutor

from gecomm import (
    AsyncSrtpDriver,
    CommunicationRuntime,
    ConfigurationError,
    DriverClosed,
    OperationDeadlineExceeded,
    Result,
    SrtpDriver,
    StatusCode,
    TagSpec,
)

from gecomm.execution import (
    plan_transfers,
    prepare_reads,
)

from test_session import ScriptedPeer


class PlanningTests(unittest.TestCase):

    def test_word_transfer_splitting(self):
        spec = TagSpec(
            "%R100", "INT", 10
        )

        transfers = list(
            plan_transfers(spec, 8)
        )

        self.assertEqual(
            [
                (t.start, t.count, n)
                for t, n in transfers
            ],
            [
                (100, 4, 4),
                (104, 4, 4),
                (108, 2, 2),
            ],
        )

    def test_real_elements_not_split(self):
        spec = TagSpec(
            "%R100", "REAL", 5
        )

        transfers = list(
            plan_transfers(spec, 6)
        )

        self.assertEqual(
            [
                (t.start, t.count, n)
                for t, n in transfers
            ],
            [
                (100, 2, 1),
                (102, 2, 1),
                (104, 2, 1),
                (106, 2, 1),
                (108, 2, 1),
            ],
        )

    def test_insufficient_payload(self):
        with self.assertRaises(
            ConfigurationError
        ):
            list(
                plan_transfers(
                    TagSpec("%R1", "REAL"),
                    2,
                )
            )

    def test_unaligned_discrete_splitting(self):
        transfers = list(
            plan_transfers(
                TagSpec("%M7", "BOOL", 12),
                1,
            )
        )

        self.assertEqual(
            [
                (t.start, t.count, n)
                for t, n in transfers
            ],
            [
                (7, 2, 2),
                (9, 8, 8),
                (17, 2, 2),
            ],
        )

    def test_invalid_requests_preserve_positions(self):
        items = prepare_reads(
            (
                "%R1",
                "invalid",
                "%M5",
            )
        )

        self.assertEqual(
            items[0].spec.dtype, "WORD"
        )

        self.assertIsNone(
            items[1].spec
        )

        self.assertEqual(
            items[1].error.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            items[2].spec.dtype, "BOOL"
        )


class DriverTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await ScriptedPeer(
            behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def async_driver(self, peer, **options):
        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **options,
        )

        self.addAsyncCleanup(
            driver.close
        )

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

    async def test_async_single_read(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        async with driver:
            result = await driver.read(
                "%R100",
                dtype="INT",
            )

        self.assertIsInstance(
            result, Result
        )

        self.assertTrue(result)

        self.assertEqual(
            result.value, 100
        )

        self.assertEqual(
            result.type, "INT"
        )

        self.assertEqual(
            result.address, "%R100"
        )

        self.assertIsNotNone(
            result.timestamp
        )

        self.assertIsNotNone(
            result.duration
        )

    async def test_sync_single_read(self):
        peer = await self.peer()
        driver = self.sync_driver(peer)

        result = await asyncio.to_thread(
            driver.read,
            "%R100",
            dtype="INT",
        )

        self.assertTrue(result)

        self.assertEqual(
            result.value, 100
        )

    async def test_multiple_mixed_reads(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        results = await driver.read(
            "%R100",
            TagSpec("%R65536", "INT"),
            "%M1",
            "%M2",
            "%R100",
        )

        self.assertIsInstance(
            results, list
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 0, True, False, 100],
        )

        self.assertTrue(
            all(results)
        )

        self.assertEqual(
            len(results), 5
        )

    async def test_array_notation(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        result = await driver.read(
            "%R100{10}",
            dtype="INT",
        )

        self.assertEqual(
            result.value,
            tuple(range(100, 110)),
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_word_array_split(self):
        peer = await self.peer()

        driver = self.async_driver(
            peer, max_payload=8
        )

        result = await driver.read(
            "%R100{10}"
        )

        self.assertTrue(result)

        self.assertEqual(
            result.value,
            tuple(range(100, 110)),
        )

        self.assertEqual(
            len(peer.requests), 3
        )

    async def test_real_array_split(self):
        peer = await self.peer()

        driver = self.async_driver(
            peer, max_payload=6
        )

        result = await driver.read(
            "%R100{3}",
            dtype="REAL",
        )

        expected = tuple(
            struct.unpack(
                "<f",
                struct.pack(
                    "<HH", i, i + 1
                ),
            )[0]
            for i in (100, 102, 104)
        )

        self.assertEqual(
            result.value, expected
        )

        self.assertEqual(
            len(peer.requests), 3
        )

    async def test_discrete_array_split(self):
        peer = await self.peer()

        driver = self.async_driver(
            peer, max_payload=1
        )

        result = await driver.read(
            "%M7{12}"
        )

        expected = tuple(
            bool(
                (byte >> bit) & 1
            )
            for byte in (0xA5, 0xA6, 0xA7)
            for bit in range(8)
        )[6:18]

        self.assertTrue(result)

        self.assertEqual(
            result.value, expected
        )

        self.assertEqual(
            len(peer.requests), 3
        )

    async def test_large_array(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        result = await driver.read(
            "%R100{1200}"
        )

        self.assertEqual(
            result.value,
            tuple(range(100, 1300)),
        )

        self.assertEqual(
            len(peer.requests), 3
        )

    async def test_partial_batch_failure(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        results = await driver.read(
            "%R1",
            "invalid",
            "%R2",
            optimize=False,
        )

        self.assertTrue(results[0])
        self.assertFalse(results[1])
        self.assertTrue(results[2])

        self.assertEqual(
            results[1].status.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            results[2].value, 2
        )

        self.assertEqual(
            len(peer.requests), 2
        )

    async def test_invalid_range_before_transmission(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        result = await driver.read(
            "%R65535{4}"
        )

        self.assertFalse(result)

        self.assertEqual(
            result.status.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_service_error_result(self):
        async def behavior(
            connection,
            request,
            reply,
        ):
            if request[44:46] == b"\x00\x00":
                error = bytearray(reply)

                error[31] = 0xD1
                error[42:44] = b"\x01\x07"

                return bytes(error)

            return reply

        peer = await self.peer(behavior)
        driver = self.async_driver(peer)

        first, second = await driver.read(
            "%R1", "%R2",
            optimize=False,
        )

        self.assertFalse(first)

        self.assertEqual(
            first.status.code,
            StatusCode.PLC_ERROR,
        )

        self.assertEqual(
            first.status.major, 1
        )

        self.assertEqual(
            first.status.minor, 7
        )

        self.assertTrue(second)

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_incomplete_array_has_no_value(self):
        async def behavior(
            connection,
            request,
            reply,
        ):
            offset = int.from_bytes(
                request[44:46], "little"
            )

            if offset == 2:
                error = bytearray(reply)

                error[31] = 0xD1
                error[42:44] = b"\x01\x07"

                return bytes(error)

            return reply

        peer = await self.peer(behavior)

        driver = self.async_driver(
            peer, max_payload=4
        )

        first, second = await driver.read(
            "%R1{6}", "%R10"
        )

        self.assertFalse(first)

        self.assertIsNone(first.value)

        self.assertEqual(
            first.status.code,
            StatusCode.PLC_ERROR,
        )

        self.assertEqual(
            second.value, 10
        )

        self.assertEqual(
            len(peer.requests), 3
        )

    async def test_original_tag_label(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        result = await driver.read(
            " r00100 "
        )

        self.assertEqual(
            result.tag, " r00100 "
        )

        self.assertEqual(
            result.address, "%R100"
        )

    async def test_async_concurrent_callers(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        results = await asyncio.gather(
            *(
                driver.read(f"%R{i}")
                for i in range(1, 33)
            )
        )

        self.assertEqual(
            [r.value for r in results],
            list(range(1, 33)),
        )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_sync_concurrent_callers(self):
        peer = await self.peer()
        driver = self.sync_driver(peer)

        def run():
            with ThreadPoolExecutor(
                max_workers=8
            ) as executor:
                return list(
                    executor.map(
                        driver.read,
                        (
                            f"%R{i}"
                            for i in range(1, 33)
                        ),
                    )
                )

        results = await asyncio.to_thread(
            run
        )

        self.assertEqual(
            [r.value for r in results],
            list(range(1, 33)),
        )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_sync_mixed_batch(self):
        peer = await self.peer()

        driver = self.sync_driver(
            peer, max_payload=4
        )

        results = await asyncio.to_thread(
            driver.read,
            "%R10{5}",
            "%M1",
            "invalid",
        )

        self.assertEqual(
            results[0].value,
            (10, 11, 12, 13, 14),
        )

        self.assertIs(
            results[1].value, True
        )

        self.assertFalse(results[2])

        self.assertEqual(
            driver._runtime.pending, 0
        )

    async def test_shared_runtime_survives_driver_close(self):
        peer = await self.peer()

        runtime = CommunicationRuntime()

        self.addAsyncCleanup(
            asyncio.to_thread,
            runtime.close,
        )

        first = self.sync_driver(
            peer, runtime=runtime
        )

        second = self.sync_driver(
            peer, runtime=runtime
        )

        await asyncio.to_thread(
            first.read, "%R1"
        )

        await asyncio.to_thread(
            first.close
        )

        self.assertFalse(runtime.closed)

        result = await asyncio.to_thread(
            second.read, "%R2"
        )

        self.assertEqual(
            result.value, 2
        )

    async def test_async_close_is_permanent(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        await driver.close()

        with self.assertRaises(DriverClosed):
            await driver.read("%R1")

    async def test_sync_close_is_permanent(self):
        peer = await self.peer()
        driver = self.sync_driver(peer)

        await asyncio.to_thread(
            driver.close
        )

        with self.assertRaises(DriverClosed):
            await asyncio.to_thread(
                driver.read, "%R1"
            )

    async def test_no_requests_rejected(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        with self.assertRaises(
            ConfigurationError
        ):
            await driver.read()

        self.assertEqual(
            peer.connections, 0
        )

    async def test_lazy_network_connection(self):
        peer = await self.peer()
        driver = self.async_driver(peer)

        await driver.open()

        self.assertEqual(
            peer.connections, 0
        )

    async def test_runtime_batch_admission_limit(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            received.set()

            await release.wait()

            return reply

        peer = await self.peer(behavior)

        runtime = CommunicationRuntime(
            max_pending=1
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            runtime.close,
        )

        driver = self.sync_driver(
            peer, runtime=runtime
        )

        first = asyncio.create_task(
            asyncio.to_thread(
                driver.read,
                "%R1",
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            results = await asyncio.to_thread(
                driver.read,
                "%R2",
                "invalid",
            )

            self.assertEqual(
                results[0].status.code,
                StatusCode.QUEUE_FULL,
            )

            self.assertEqual(
                results[1].status.code,
                StatusCode.INVALID_REQUEST,
            )

        finally:
            release.set()

            await asyncio.gather(
                first,
                return_exceptions=True,
            )

    async def test_sync_batch_deadline(self):
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.sync_driver(peer)

        try:
            # The bridge may expire just before or
            # just after the actor produces its
            # deadline result.
            try:
                result = await asyncio.to_thread(
                    driver.read,
                    "%R1{100}",
                    timeout=0.1,
                )

            except OperationDeadlineExceeded:
                pass

            else:
                self.assertFalse(result)

                self.assertIn(
                    result.status.code,
                    (
                        StatusCode.DEADLINE_EXCEEDED,
                        StatusCode.TIMEOUT,
                    ),
                )

        finally:
            release.set()

    async def test_sync_async_interface_parity(self):
        peer = await self.peer()

        asynchronous = self.async_driver(
            peer
        )

        synchronous = self.sync_driver(
            peer
        )

        requests = (
            "%R100",
            TagSpec("%R200", "INT", 5),
            "%M1{10}",
            "invalid",
        )

        first = await asynchronous.read(
            *requests
        )

        second = await asyncio.to_thread(
            synchronous.read,
            *requests,
        )

        def comparable(results):
            return [
                (
                    r.tag,
                    r.value,
                    r.type,
                    r.address,
                    r.status.code,
                    r.error,
                )
                for r in results
            ]

        self.assertEqual(
            comparable(first),
            comparable(second),
        )


if __name__ == "__main__":
    unittest.main()