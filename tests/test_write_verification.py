"""Independent write-readback regression coverage."""

import asyncio
import struct
import unittest

from gecomm import (
    AsyncSrtpDriver,
    ConfigurationError,
    SrtpDriver,
    StatusCode,
    WriteCancelled,
    WriteOutcome,
)

from test_write_lifecycle import WritePeer


class VerificationTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await WritePeer(
            behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def driver(self, peer, **options):
        settings = {
            "allow_write": True,
            "reconnect_min": 0.001,
            "reconnect_max": 0.01,
        }

        settings.update(options)

        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **settings,
        )

        self.addAsyncCleanup(driver.close)

        return driver

    def sync_driver(self, peer, **options):
        settings = {
            "allow_write": True,
        }

        settings.update(options)

        driver = SrtpDriver(
            "127.0.0.1",
            peer.port,
            **settings,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            driver.close,
        )

        return driver

    @staticmethod
    def services(peer):
        return [
            request[42]
            for _, request in peer.requests
        ]

    async def test_verification_disabled_by_default(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.write(
            "%R100", 123
        )

        self.assertTrue(result)

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertEqual(
            self.services(peer),
            [7],
        )

    async def test_async_verified_int(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.write(
            "%R100",
            -123,
            dtype="INT",
            verify=True,
        )

        self.assertTrue(result)

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.VERIFIED,
        )

        self.assertEqual(
            result.value, -123
        )

        self.assertEqual(
            self.services(peer),
            [7, 4],
        )

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_sync_driver_default_and_override(self):
        peer = await self.peer()

        driver = self.sync_driver(
            peer,
            verify_writes=True,
        )

        first = await asyncio.to_thread(
            driver.write,
            "%R100",
            123,
        )

        second = await asyncio.to_thread(
            driver.write,
            "%R101",
            456,
            verify=False,
        )

        self.assertEqual(
            first.write_outcome,
            WriteOutcome.VERIFIED,
        )

        self.assertEqual(
            second.write_outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertEqual(
            self.services(peer),
            [7, 4, 7],
        )

    async def test_async_driver_default_and_override(self):
        peer = await self.peer()

        driver = self.driver(
            peer,
            verify_writes=True,
        )

        first = await driver.write(
            "%R100", 123
        )

        second = await driver.write(
            "%R101",
            456,
            verify=False,
        )

        self.assertEqual(
            first.write_outcome,
            WriteOutcome.VERIFIED,
        )

        self.assertEqual(
            second.write_outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertEqual(
            self.services(peer),
            [7, 4, 7],
        )

    async def test_real_verification_uses_encoded_precision(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.write(
            "%R100",
            0.1,
            dtype="REAL",
            verify=True,
        )

        encoded = struct.pack(
            "<f", 0.1
        )

        rounded = struct.unpack(
            "<f", encoded
        )[0]

        self.assertTrue(result)

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.VERIFIED,
        )

        self.assertEqual(
            result.value, rounded
        )

        self.assertEqual(
            peer.writes,
            [(100, encoded)],
        )

        self.assertEqual(
            self.services(peer),
            [7, 4],
        )

    async def test_signed_zero_byte_mismatch(self):
        async def behavior(connection, request, reply):
            if request[42] == 4:
                frame = bytearray(reply)

                # Positive zero is numerically equal
                # to negative zero but has different
                # encoded bytes.
                frame[44:48] = bytes(4)

                return bytes(frame)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        result = await driver.write(
            "%R100",
            -0.0,
            dtype="REAL",
            verify=True,
        )

        self.assertFalse(result)

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertEqual(
            result.status.code,
            StatusCode.VERIFICATION_FAILED,
        )

        self.assertIsNone(result.value)

        self.assertIn(
            "00000080",
            result.error,
        )

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_readback_service_error_preserves_ack(self):
        async def behavior(connection, request, reply):
            if request[42] == 4:
                frame = bytearray(reply)

                frame[31] = 0xD1
                frame[42:44] = b"\x01\x07"

                return bytes(frame)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        result = await driver.write(
            "%R100",
            123,
            verify=True,
        )

        self.assertFalse(result)

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertEqual(
            result.status.code,
            StatusCode.VERIFICATION_FAILED,
        )

        self.assertEqual(
            result.status.major, 1
        )

        self.assertEqual(
            result.status.minor, 7
        )

        self.assertEqual(
            self.services(peer),
            [7, 4],
        )

    async def test_readback_timeout_preserves_ack(self):
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 4:
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer,
            request_timeout=0.1,
            read_retries=0,
        )

        try:
            result = await driver.write(
                "%R100",
                123,
                verify=True,
                timeout=2,
            )

            self.assertFalse(result)

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.CONFIRMED,
            )

            self.assertEqual(
                result.status.code,
                StatusCode.VERIFICATION_FAILED,
            )

            self.assertEqual(
                len(peer.writes), 1
            )

        finally:
            release.set()

    async def test_uncertain_write_does_not_verify_or_replay(self):
        async def behavior(connection, request, reply):
            if request[42] == 7:
                return None

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer,
            read_retries=5,
        )

        result = await driver.write(
            "%R100",
            123,
            verify=True,
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.UNCERTAIN,
        )

        self.assertEqual(
            self.services(peer),
            [7],
        )

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_verification_retains_ordering_barrier(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 4:
                received.set()

                await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        first = asyncio.create_task(
            driver.write(
                "%R100",
                123,
                verify=True,
            )
        )

        second = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            second = asyncio.create_task(
                driver.write(
                    "%R100",
                    456,
                )
            )

            await asyncio.sleep(0)

            self.assertEqual(
                self.services(peer),
                [7, 4],
            )

            self.assertEqual(
                driver._session.logical_pending,
                2,
            )

            release.set()

            a, b = await asyncio.gather(
                first, second
            )

            self.assertEqual(
                a.write_outcome,
                WriteOutcome.VERIFIED,
            )

            self.assertEqual(
                b.write_outcome,
                WriteOutcome.CONFIRMED,
            )

            self.assertEqual(a.value, 123)
            self.assertEqual(b.value, 456)

        finally:
            release.set()

            tasks = [first]

            if second is not None:
                tasks.append(second)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(
            self.services(peer),
            [7, 4, 7],
        )

    async def test_cancel_during_readback_preserves_verification(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 4:
                received.set()

                await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        write = asyncio.create_task(
            driver.write(
                "%R100",
                123,
                verify=True,
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            write.cancel()

            await asyncio.sleep(0)

            self.assertFalse(write.done())

            self.assertEqual(
                driver._session.logical_pending,
                1,
            )

            write.cancel()

            release.set()

            with self.assertRaises(
                WriteCancelled
            ) as context:
                await write

            result = context.exception.result

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.VERIFIED,
            )

            self.assertEqual(
                result.value, 123
            )

            self.assertEqual(
                driver._session.logical_pending,
                0,
            )

            self.assertEqual(
                len(peer.writes), 1
            )

        finally:
            release.set()

            await asyncio.gather(
                write,
                return_exceptions=True,
            )

    async def test_invalid_verification_options(self):
        peer = await self.peer()

        for driver_type in (
            AsyncSrtpDriver,
            SrtpDriver,
        ):
            for value in (1, "yes", None):
                with self.assertRaises(
                    ConfigurationError
                ):
                    driver_type(
                        "127.0.0.1",
                        peer.port,
                        verify_writes=value,
                    )

        driver = self.driver(peer)

        with self.assertRaises(
            ConfigurationError
        ):
            await driver.write(
                "%R100",
                123,
                verify=1,
            )

        self.assertEqual(
            peer.connections, 0
        )


if __name__ == "__main__":
    unittest.main()