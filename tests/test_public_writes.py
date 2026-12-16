"""Public typed-write and ordering regression tests.

All network tests use synthetic loopback peers.
"""

import asyncio
import threading
import unittest

from gecomm import (
    AsyncSrtpDriver,
    CommunicationRuntime,
    SrtpDriver,
    StatusCode,
    TagSpec,
    WriteCancelled,
    WriteOutcome,
    WritePendingError,
)

from test_write_lifecycle import WritePeer


class PublicWriteTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await WritePeer(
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

    async def test_async_write_disabled(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.write(
            "%R100", 123
        )

        self.assertFalse(result)

        self.assertEqual(
            result.status.code,
            StatusCode.WRITE_DISABLED,
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertEqual(peer.connections, 0)

    async def test_sync_write_disabled(self):
        peer = await self.peer()
        driver = self.sync_driver(peer)

        result = await asyncio.to_thread(
            driver.write,
            "%R100",
            123,
        )

        self.assertEqual(
            result.status.code,
            StatusCode.WRITE_DISABLED,
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertEqual(peer.connections, 0)

    async def test_async_typed_write(self):
        peer = await self.peer()

        driver = self.driver(
            peer, allow_write=True
        )

        result = await driver.write(
            " r00100 ",
            -123,
            dtype="INT",
        )

        self.assertTrue(result)

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertEqual(result.tag, " r00100 ")
        self.assertEqual(result.address, "%R100")
        self.assertEqual(result.type, "INT")
        self.assertEqual(result.value, -123)

        readback = await driver.read(
            "%R100", dtype="INT"
        )

        self.assertEqual(readback.value, -123)

    async def test_sync_real_write(self):
        peer = await self.peer()

        driver = self.sync_driver(
            peer, allow_write=True
        )

        result = await asyncio.to_thread(
            driver.write,
            TagSpec("%R100", "REAL"),
            12.5,
        )

        self.assertTrue(result)
        self.assertEqual(result.value, 12.5)

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertEqual(
            peer.writes,
            [(100, bytes.fromhex("00004841"))],
        )

        readback = await asyncio.to_thread(
            driver.read,
            "%R100",
            dtype="REAL",
        )

        self.assertEqual(readback.value, 12.5)

    async def test_zero_write_is_successful(self):
        peer = await self.peer()

        driver = self.driver(
            peer, allow_write=True
        )

        result = await driver.write(
            "%R100", 0
        )

        self.assertTrue(result)
        self.assertEqual(result.value, 0)

    async def test_invalid_values_no_wire_io(self):
        peer = await self.peer()

        driver = self.driver(
            peer, allow_write=True
        )

        for value in (
            -1, 65536, True, "123"
        ):
            result = await driver.write(
                "%R100", value
            )

            self.assertEqual(
                result.status.code,
                StatusCode.INVALID_REQUEST,
            )

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.NOT_ATTEMPTED,
            )

        self.assertEqual(peer.connections, 0)

    async def test_unsupported_write_ranges(self):
        peer = await self.peer()

        driver = self.driver(
            peer, allow_write=True
        )

        for address, value in (
            ("%I1", True),
            ("%AQ1", 123),
            ("%R100{2}", (1, 2)),
        ):
            result = await driver.write(
                address, value
            )

            self.assertEqual(
                result.status.code,
                StatusCode.UNSUPPORTED,
            )

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.NOT_ATTEMPTED,
            )

        self.assertEqual(peer.connections, 0)

    async def test_write_payload_limit(self):
        peer = await self.peer()

        driver = self.driver(
            peer,
            allow_write=True,
            max_payload=2,
        )

        result = await driver.write(
            "%R100",
            12.5,
            dtype="REAL",
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertEqual(
            result.status.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(peer.connections, 0)

    async def test_service_rejection_result(self):
        async def behavior(connection, request, reply):
            if request[42] == 7:
                frame = bytearray(reply)
                frame[31] = 0xD1
                frame[42:44] = b"\x01\x07"
                return bytes(frame)

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, allow_write=True
        )

        result = await driver.write(
            "%R100", 123
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.REJECTED,
        )

        self.assertEqual(
            result.status.code,
            StatusCode.PLC_ERROR,
        )

        self.assertEqual(result.status.major, 1)
        self.assertEqual(result.status.minor, 7)
        self.assertIsNone(result.value)
        self.assertEqual(len(peer.writes), 1)

    async def test_lost_ack_no_automatic_replay(self):
        async def behavior(connection, request, reply):
            if request[42] == 7:
                return None

            return reply

        peer = await self.peer(behavior)

        driver = self.sync_driver(
            peer,
            allow_write=True,
            read_retries=5,
        )

        result = await asyncio.to_thread(
            driver.write,
            "%R100",
            123,
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.UNCERTAIN,
        )

        self.assertEqual(
            result.status.code,
            StatusCode.UNCERTAIN_WRITE,
        )

        self.assertIsNone(result.value)

        readback = await asyncio.to_thread(
            driver.read,
            "%R100",
        )

        self.assertEqual(readback.value, 123)
        self.assertEqual(len(peer.writes), 1)

    async def test_write_barrier_between_reads(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 7:
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, allow_write=True
        )

        before = await driver.read("%R100")

        self.assertEqual(before.value, 100)

        write = asyncio.create_task(
            driver.write("%R100", 321)
        )

        read = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            read = asyncio.create_task(
                driver.read("%R100")
            )

            await asyncio.sleep(0)

            self.assertEqual(
                driver._session.logical_pending,
                2,
            )

            self.assertEqual(len(peer.requests), 2)

            release.set()

            written, after = await asyncio.gather(
                write, read
            )

            self.assertTrue(written)
            self.assertEqual(after.value, 321)

        finally:
            release.set()

            tasks = [write]

            if read is not None:
                tasks.append(read)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(
            [
                request[42]
                for _, request in peer.requests
            ],
            [4, 7, 4],
        )

    async def test_queued_write_expiration(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 4:
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, allow_write=True
        )

        read = asyncio.create_task(
            driver.read("%R1")
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            result = await driver.write(
                "%R100",
                123,
                timeout=0.05,
            )

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.NOT_ATTEMPTED,
            )

            self.assertEqual(
                result.status.code,
                StatusCode.DEADLINE_EXCEEDED,
            )

            self.assertEqual(peer.writes, [])

        finally:
            release.set()

            await asyncio.gather(
                read,
                return_exceptions=True,
            )

    async def test_queued_write_cancellation(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 4:
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, allow_write=True
        )

        read = asyncio.create_task(
            driver.read("%R1")
        )

        write = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            write = asyncio.create_task(
                driver.write("%R100", 123)
            )

            await asyncio.sleep(0)

            write.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await write

            self.assertEqual(peer.writes, [])

        finally:
            release.set()

            tasks = [read]

            if write is not None:
                tasks.append(write)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(
            driver._session.logical_pending,
            0,
        )

    async def test_active_cancel_retains_barrier_and_outcome(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 7:
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, allow_write=True
        )

        write = asyncio.create_task(
            driver.write("%R100", 123)
        )

        read = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            write.cancel()

            await asyncio.sleep(0)

            self.assertFalse(write.done())

            write.cancel()

            read = asyncio.create_task(
                driver.read("%R100")
            )

            await asyncio.sleep(0)

            self.assertEqual(
                driver._session.logical_pending,
                2,
            )

            self.assertEqual(len(peer.requests), 1)

            release.set()

            with self.assertRaises(
                WriteCancelled
            ) as context:
                await write

            outcome = context.exception.result

            self.assertFalse(write.cancelled())

            self.assertTrue(write.done())

            self.assertNotIsInstance(
                context.exception,
                asyncio.CancelledError,
            )

            self.assertEqual(
                outcome.write_outcome,
                WriteOutcome.CONFIRMED,
            )

            result = await read

            self.assertEqual(result.value, 123)

        finally:
            release.set()

            tasks = [write]

            if read is not None:
                tasks.append(read)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(len(peer.writes), 1)

    async def test_cancelled_write_outcome_survives_gather(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 7:
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer,
            allow_write=True,
        )

        write = asyncio.create_task(
            driver.write("%R100", 123)
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            write.cancel()

            await asyncio.sleep(0)

            self.assertFalse(write.done())

            release.set()

            outcomes = await asyncio.gather(
                write,
                return_exceptions=True,
            )

            error = outcomes[0]

            self.assertIsInstance(
                error, WriteCancelled
            )

            self.assertFalse(
                write.cancelled()
            )

            self.assertEqual(
                error.result.write_outcome,
                WriteOutcome.CONFIRMED,
            )

            self.assertEqual(
                error.result.value,
                123,
            )

            # Repeated retrieval must retain the
            # original structured write result.
            with self.assertRaises(
                WriteCancelled
            ) as context:
                await write

            self.assertIs(
                context.exception.result,
                error.result,
            )

            self.assertEqual(
                len(peer.writes), 1
            )

            self.assertEqual(
                driver._session.logical_pending,
                0,
            )

        finally:
            release.set()

            await asyncio.gather(
                write,
                return_exceptions=True,
            )

    async def test_cancelled_write_preserves_uncertain_outcome(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 7:
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer,
            allow_write=True,
        )

        write = asyncio.create_task(
            driver.write("%R100", 123)
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            write.cancel()

            await asyncio.sleep(0)

            self.assertFalse(write.done())

            # Close while the transmitted write
            # remains unacknowledged.
            await asyncio.wait_for(
                driver.close(), 2
            )

            outcomes = await asyncio.gather(
                write,
                return_exceptions=True,
            )

            error = outcomes[0]

            self.assertIsInstance(
                error, WriteCancelled
            )

            self.assertEqual(
                error.result.write_outcome,
                WriteOutcome.UNCERTAIN,
            )

            self.assertEqual(
                error.result.status.code,
                StatusCode.UNCERTAIN_WRITE,
            )

            self.assertIsNone(
                error.result.value
            )

            self.assertFalse(
                write.cancelled()
            )

            self.assertEqual(
                len(peer.writes), 1
            )

            self.assertEqual(
                driver._session.logical_pending,
                0,
            )

        finally:
            release.set()

            await asyncio.gather(
                write,
                return_exceptions=True,
            )
    async def test_runtime_shutdown_preserves_write_outcome(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 7:
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.sync_driver(
            peer, allow_write=True
        )

        write = asyncio.create_task(
            asyncio.to_thread(
                driver.write,
                "%R100",
                123,
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            await asyncio.to_thread(
                driver.close
            )

            result = await write

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.UNCERTAIN,
            )

            self.assertEqual(len(peer.writes), 1)

            self.assertTrue(
                driver._runtime.closed
            )

        finally:
            release.set()

            await asyncio.gather(
                write,
                return_exceptions=True,
            )

    async def test_sync_pending_handle_retains_outcome(self):
        peer = await self.peer()

        runtime = CommunicationRuntime(
            close_timeout=0.2,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            runtime.close,
        )

        driver = self.sync_driver(
            peer,
            runtime=runtime,
            allow_write=True,
        )

        blocked = threading.Event()
        release = threading.Event()

        def block_loop():
            blocked.set()
            release.wait(timeout=3)

        runtime._loop.call_soon_threadsafe(
            block_loop
        )

        pending = None

        try:
            self.assertTrue(
                await asyncio.to_thread(
                    blocked.wait, 2
                )
            )

            with self.assertRaises(
                WritePendingError
            ) as context:
                await asyncio.to_thread(
                    driver.write,
                    "%R100",
                    123,
                    timeout=0.05,
                )

            pending = context.exception.pending

            self.assertFalse(pending.done)
            self.assertEqual(runtime.pending, 1)

        finally:
            release.set()

        result = await asyncio.to_thread(
            pending.result,
            2,
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertEqual(
            result.status.code,
            StatusCode.DEADLINE_EXCEEDED,
        )

        self.assertTrue(pending.done)
        self.assertEqual(peer.writes, [])


if __name__ == "__main__":
    unittest.main()