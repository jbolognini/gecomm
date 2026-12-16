"""Real loopback TCP tests for AsyncTransport.

The scripted peer uses independent fixed fixtures.

No external PLC, proprietary software or
production response encoder is required.
"""

import asyncio
import unittest
from unittest.mock import patch

from gecomm import (
    ConcurrencyError,
    ConfigurationError,
    ConnectionFailed,
    NotConnected,
    ProtocolError,
    RequestTimeout,
    TransportError,
)

from gecomm.transport import AsyncTransport


INIT = bytes(56)

INIT_REPLY = (
    b"\x01" + bytes(55)
)

SHORT_REQUEST = bytes.fromhex(
    "0200060000000000"
    "0001000000000000"
    "0001000000000000"
    "00000000000006c0"
    "00000000100e0000"
    "0101040863000100"
    "0000000000000000"
)

SHORT_REPLY = bytes.fromhex(
    "0300060000000000"
    "0000000000000000"
    "0001000000000000"
    "00000000000006d4"
    "100e000000000000"
    "0101000034120000"
    "0000ff0000000000"
)

BLOCK_REQUEST = bytes.fromhex(
    "0200060000000000"
    "0001000000000000"
    "0001000000000000"
    "00000000000006c0"
    "00000000100e0000"
    "0101040863000400"
    "0000000000000000"
)

BLOCK_REPLY = bytes.fromhex(
    "0300060008000000"
    "0000000000000000"
    "0001000000000000"
    "0000000000000694"
    "100e000000000000"
    "0101000000000000"
    "0101040800000000"
    "341278560100ffff"
)


class ConfigurationTests(unittest.TestCase):

    def test_defaults(self):
        transport = AsyncTransport("127.0.0.1")

        self.assertEqual(
            transport.port, 18245
        )

        self.assertEqual(
            transport.max_payload, 1024
        )

        self.assertFalse(transport.connected)

    def test_host_validation(self):
        for host in ("", " ", None, 1):
            with self.subTest(host=host):
                with self.assertRaises(
                    ConfigurationError
                ):
                    AsyncTransport(host)

    def test_port_validation(self):
        for port in (
            0, -1, 65536, True, "18245"
        ):
            with self.subTest(port=port):
                with self.assertRaises(
                    ConfigurationError
                ):
                    AsyncTransport(
                        "127.0.0.1", port
                    )

    def test_timeout_validation(self):
        for name in (
            "connect_timeout",
            "request_timeout",
            "close_timeout",
        ):
            for value in (
                0, -1, True,
                float("nan"),
                float("inf"),
                "2",
            ):
                with self.subTest(
                    name=name, value=value
                ):
                    with self.assertRaises(
                        ConfigurationError
                    ):
                        AsyncTransport(
                            "127.0.0.1",
                            **{name: value},
                        )

    def test_payload_limit_validation(self):
        for value in (
            -1, 1025, True, 1.5
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                AsyncTransport(
                    "127.0.0.1",
                    max_payload=value,
                )


class TransportTests(
    unittest.IsolatedAsyncioTestCase
):

    async def asyncSetUp(self):
        self.server = None
        self.tasks = set()
        self.writers = set()
        self.connections = 0
        self.closing = False

    async def asyncTearDown(self):
        self.closing = True
        if self.server is not None:
            self.server.close()

        # Close clients before waiting for the server to finish.
        writers = tuple(self.writers)
        for writer in writers:
            writer.close()

        for task in tuple(self.tasks):
            if not task.done():
                task.cancel()

        outcomes = await asyncio.gather(
            *self.tasks,
            return_exceptions=True,
        )

        await asyncio.gather(
            *(writer.wait_closed() for writer in writers),
            return_exceptions=True,
        )
        if self.server is not None:
            await self.server.wait_closed()

        for outcome in outcomes:
            if isinstance(
                outcome, asyncio.CancelledError
            ):
                continue

            if isinstance(outcome, BaseException):
                raise outcome

    async def start_peer(self, handler):
        async def serve(reader, writer):
            try:
                await handler(reader, writer)

            finally:
                writer.close()

                try:
                    await writer.wait_closed()
                except OSError:
                    pass

        def accept(reader, writer):
            if self.closing:
                writer.close()
                return
            self.writers.add(writer)
            self.connections += 1

            task = asyncio.create_task(
                serve(reader, writer)
            )

            self.tasks.add(task)
            task.add_done_callback(
                lambda completed: self.writers.discard(writer)
            )

        self.server = await asyncio.start_server(
            accept,
            "127.0.0.1",
            0,
        )

        self.port = (
            self.server.sockets[0]
            .getsockname()[1]
        )

    def transport(self, **options):
        return AsyncTransport(
            "127.0.0.1",
            self.port,
            **options,
        )

    async def test_initialization_exchange(self):
        async def handler(reader, writer):
            self.assertEqual(
                await reader.readexactly(56),
                INIT,
            )

            writer.write(INIT_REPLY)
            await writer.drain()

        await self.start_peer(handler)

        async with self.transport() as transport:
            self.assertTrue(
                transport.connected
            )

            reply = await transport.exchange(
                INIT
            )

            self.assertEqual(
                reply, INIT_REPLY
            )

        self.assertFalse(transport.connected)

    async def test_sequential_exchanges(self):
        async def handler(reader, writer):
            for request, reply in (
                (INIT, INIT_REPLY),
                (SHORT_REQUEST, SHORT_REPLY),
                (BLOCK_REQUEST, BLOCK_REPLY),
            ):
                self.assertEqual(
                    await reader.readexactly(
                        len(request)
                    ),
                    request,
                )

                writer.write(reply)
                await writer.drain()

        await self.start_peer(handler)

        async with self.transport() as transport:
            for request, expected in (
                (INIT, INIT_REPLY),
                (SHORT_REQUEST, SHORT_REPLY),
                (BLOCK_REQUEST, BLOCK_REPLY),
            ):
                self.assertEqual(
                    await transport.exchange(
                        request
                    ),
                    expected,
                )

        self.assertEqual(self.connections, 1)

    async def test_fragmented_short_response(self):
        async def handler(reader, writer):
            await reader.readexactly(56)

            for start in range(0, 56, 7):
                writer.write(
                    SHORT_REPLY[start:start + 7]
                )

                await writer.drain()
                await asyncio.sleep(0)

        await self.start_peer(handler)

        async with self.transport() as transport:
            self.assertEqual(
                await transport.exchange(
                    SHORT_REQUEST
                ),
                SHORT_REPLY,
            )

    async def test_fragmented_extended_response(self):
        async def handler(reader, writer):
            self.assertEqual(
                await reader.readexactly(56),
                BLOCK_REQUEST,
            )

            fragments = (
                BLOCK_REPLY[:3],
                BLOCK_REPLY[3:19],
                BLOCK_REPLY[19:56],
                BLOCK_REPLY[56:59],
                BLOCK_REPLY[59:],
            )

            for fragment in fragments:
                writer.write(fragment)
                await writer.drain()
                await asyncio.sleep(0)

        await self.start_peer(handler)

        async with self.transport() as transport:
            self.assertEqual(
                await transport.exchange(
                    BLOCK_REQUEST
                ),
                BLOCK_REPLY,
            )

    async def test_coalesced_frame_boundaries(self):
        # This deliberately scripted peer sends two
        # frames together to test stream boundaries.
        #
        # This is not evidence that unsolicited
        # responses are valid SRTP behavior.

        async def handler(reader, writer):
            await reader.readexactly(56)

            writer.write(
                SHORT_REPLY + BLOCK_REPLY
            )

            await writer.drain()

            await reader.readexactly(56)

        await self.start_peer(handler)

        async with self.transport() as transport:
            first = await transport.exchange(
                SHORT_REQUEST
            )

            second = await transport.exchange(
                BLOCK_REQUEST
            )

            self.assertEqual(
                first, SHORT_REPLY
            )

            self.assertEqual(
                second, BLOCK_REPLY
            )

    async def test_truncated_header(self):
        async def handler(reader, writer):
            await reader.readexactly(56)

            writer.write(SHORT_REPLY[:10])
            await writer.drain()

        await self.start_peer(handler)

        async with self.transport() as transport:
            with self.assertRaises(
                TransportError
            ):
                await transport.exchange(
                    SHORT_REQUEST
                )

            self.assertFalse(
                transport.connected
            )

    async def test_truncated_extended_payload(self):
        async def handler(reader, writer):
            await reader.readexactly(56)

            writer.write(BLOCK_REPLY[:-3])
            await writer.drain()

        await self.start_peer(handler)

        async with self.transport() as transport:
            with self.assertRaises(
                TransportError
            ):
                await transport.exchange(
                    BLOCK_REQUEST
                )

            self.assertFalse(
                transport.connected
            )

    async def test_oversized_response_header(self):
        release = asyncio.Event()

        async def handler(reader, writer):
            await reader.readexactly(56)

            header = bytearray(
                BLOCK_REPLY[:56]
            )

            header[4:6] = (
                1025
            ).to_bytes(2, "little")

            writer.write(header)
            await writer.drain()

            # Do not supply the oversized payload.
            # The header alone must be rejected.
            await release.wait()

        await self.start_peer(handler)

        try:
            async with self.transport() as transport:
                with self.assertRaises(
                    ProtocolError
                ):
                    await transport.exchange(
                        BLOCK_REQUEST
                    )

                self.assertFalse(
                    transport.connected
                )

        finally:
            release.set()

    async def test_custom_payload_limit(self):
        async def handler(reader, writer):
            await reader.readexactly(56)

            writer.write(BLOCK_REPLY[:56])
            await writer.drain()

        await self.start_peer(handler)

        async with self.transport(
            max_payload=4
        ) as transport:

            with self.assertRaises(
                ProtocolError
            ):
                await transport.exchange(
                    BLOCK_REQUEST
                )

    async def test_response_timeout(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def handler(reader, writer):
            await reader.readexactly(56)

            received.set()

            await release.wait()

        await self.start_peer(handler)

        try:
            async with self.transport(
                request_timeout=0.1
            ) as transport:

                with self.assertRaises(
                    RequestTimeout
                ):
                    await transport.exchange(
                        SHORT_REQUEST
                    )

                self.assertFalse(
                    transport.connected
                )

                self.assertTrue(
                    received.is_set()
                )

        finally:
            release.set()

    async def test_extended_payload_timeout(self):
        release = asyncio.Event()

        async def handler(reader, writer):
            await reader.readexactly(56)

            # Supply the full header and only
            # part of the expected payload.
            writer.write(BLOCK_REPLY[:58])

            await writer.drain()

            await release.wait()

        await self.start_peer(handler)

        try:
            async with self.transport(
                request_timeout=0.1
            ) as transport:

                with self.assertRaises(
                    RequestTimeout
                ):
                    await transport.exchange(
                        BLOCK_REQUEST
                    )

                self.assertFalse(
                    transport.connected
                )

        finally:
            release.set()

    async def test_shorter_operation_timeout(self):
        release = asyncio.Event()

        async def handler(reader, writer):
            await reader.readexactly(56)
            await release.wait()

        await self.start_peer(handler)

        try:
            async with self.transport(
                request_timeout=5
            ) as transport:

                with self.assertRaises(
                    RequestTimeout
                ):
                    await transport.exchange(
                        SHORT_REQUEST,
                        timeout=0.1,
                    )

        finally:
            release.set()

    async def test_cancellation_discards_connection(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def handler(reader, writer):
            await reader.readexactly(56)

            received.set()

            await release.wait()

        await self.start_peer(handler)

        transport = self.transport()

        async def owner():
            async with transport:
                await transport.exchange(
                    SHORT_REQUEST
                )

        task = asyncio.create_task(owner())

        try:
            await asyncio.wait_for(
                received.wait(), timeout=2
            )

            task.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await task

            self.assertFalse(
                transport.connected
            )

        finally:
            release.set()

            if not task.done():
                task.cancel()

                await asyncio.gather(
                    task,
                    return_exceptions=True,
                )

    async def test_foreign_task_rejected(self):
        async def handler(reader, writer):
            self.assertEqual(
                await reader.readexactly(56),
                SHORT_REQUEST,
            )

            writer.write(SHORT_REPLY)
            await writer.drain()

        await self.start_peer(handler)

        async with self.transport() as transport:
            with self.assertRaises(
                ConcurrencyError
            ):
                await asyncio.create_task(
                    transport.exchange(
                        SHORT_REQUEST
                    )
                )

            with self.assertRaises(
                ConcurrencyError
            ):
                await asyncio.create_task(
                    transport.close()
                )

            # Rejected foreign access has not
            # damaged the owning connection.
            self.assertEqual(
                await transport.exchange(
                    SHORT_REQUEST
                ),
                SHORT_REPLY,
            )

    async def test_connect_idempotent(self):
        async def handler(reader, writer):
            await reader.read()

        await self.start_peer(handler)

        async with self.transport() as transport:
            await transport.connect()
            await transport.connect()

            self.assertTrue(
                transport.connected
            )

        self.assertEqual(self.connections, 1)

    async def test_close_idempotent(self):
        async def handler(reader, writer):
            await reader.read()

        await self.start_peer(handler)

        transport = self.transport()

        await transport.connect()
        await transport.close()
        await transport.close()

        self.assertFalse(transport.connected)

    async def test_exchange_without_connection(self):
        transport = AsyncTransport(
            "127.0.0.1"
        )

        with self.assertRaises(NotConnected):
            await transport.exchange(
                SHORT_REQUEST
            )

    async def test_invalid_local_request_preserves_socket(self):
        async def handler(reader, writer):
            self.assertEqual(
                await reader.readexactly(56),
                SHORT_REQUEST,
            )

            writer.write(SHORT_REPLY)
            await writer.drain()

        await self.start_peer(handler)

        async with self.transport() as transport:
            for invalid in (
                b"",
                SHORT_REQUEST[:-1],
                SHORT_REQUEST + b"\x00",
                None,
            ):
                with self.assertRaises(
                    ProtocolError
                ):
                    await transport.exchange(
                        invalid
                    )

                self.assertTrue(
                    transport.connected
                )

            self.assertEqual(
                await transport.exchange(
                    SHORT_REQUEST
                ),
                SHORT_REPLY,
            )

    async def test_reconnect_after_failed_exchange(self):
        connections = 0

        async def handler(reader, writer):
            nonlocal connections

            connections += 1

            await reader.readexactly(56)

            if connections == 1:
                writer.write(SHORT_REPLY[:10])

            else:
                writer.write(SHORT_REPLY)

            await writer.drain()

        await self.start_peer(handler)

        async with self.transport() as transport:
            with self.assertRaises(
                TransportError
            ):
                await transport.exchange(
                    SHORT_REQUEST
                )

            self.assertFalse(
                transport.connected
            )

            await transport.connect()

            self.assertEqual(
                await transport.exchange(
                    SHORT_REQUEST
                ),
                SHORT_REPLY,
            )

        self.assertEqual(connections, 2)

    async def test_connection_failure(self):
        transport = AsyncTransport(
            "127.0.0.1"
        )

        async def fail(*args, **kwargs):
            raise ConnectionRefusedError(
                "Synthetic refusal"
            )

        with patch(
            "gecomm.transport.asyncio.open_connection",
            side_effect=fail,
        ):
            with self.assertRaises(
                ConnectionFailed
            ):
                await transport.connect()

        self.assertFalse(transport.connected)

    async def test_connection_timeout(self):
        transport = AsyncTransport(
            "127.0.0.1",
            connect_timeout=0.1,
        )

        async def stall(*args, **kwargs):
            await asyncio.Event().wait()

        with patch(
            "gecomm.transport.asyncio.open_connection",
            side_effect=stall,
        ):
            with self.assertRaises(
                ConnectionFailed
            ):
                await transport.connect()

        self.assertFalse(transport.connected)

    async def test_independent_concurrent_transports(self):
        both_received = asyncio.Event()
        count = 0

        async def handler(reader, writer):
            nonlocal count

            await reader.readexactly(56)

            count += 1

            if count == 2:
                both_received.set()

            await both_received.wait()

            writer.write(SHORT_REPLY)
            await writer.drain()

        await self.start_peer(handler)

        async def acquire():
            async with self.transport() as transport:
                return await transport.exchange(
                    SHORT_REQUEST
                )

        replies = await asyncio.wait_for(
            asyncio.gather(
                acquire(),
                acquire(),
            ),
            timeout=3,
        )

        self.assertEqual(
            replies,
            [SHORT_REPLY, SHORT_REPLY],
        )

        self.assertEqual(
            self.connections, 2
        )


if __name__ == "__main__":
    unittest.main()
