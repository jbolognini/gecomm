"""Internal write lifecycle tests over loopback TCP.

This endpoint is synthetic and has no external
controller dependencies.
"""

import asyncio
import unittest

from gecomm import (
    ConfigurationError,
    QueueFullError,
    StatusCode,
    WriteOutcome,
    WritePermissionError,
)

from gecomm.protocol import (
    WordRead,
    WordWrite,
)

from gecomm.session import AsyncSession

from gecomm.write_lifecycle import WriteState

from test_session import ScriptedPeer


class WritePeer(ScriptedPeer):

    def __init__(
        self,
        behavior=None,
        *,
        bad_init=False,
        init_release=None,
    ):
        super().__init__(behavior)

        self.bad_init = bad_init
        self.init_release = init_release

        self.init_received = asyncio.Event()

        self.memory = {}
        self.writes = []

    async def _serve(
        self,
        reader,
        writer,
        connection,
    ):
        try:
            initial = await reader.readexactly(56)

            if initial != bytes(56):
                raise AssertionError(
                    "Unexpected initialization request"
                )

            self.initializations += 1

            self.init_received.set()

            if self.init_release is not None:
                await self.init_release.wait()

            writer.write(
                (b"\xff" if self.bad_init else b"\x01")
                + bytes(55)
            )

            await writer.drain()

            while True:
                request = await reader.readexactly(56)

                self.requests.append(
                    (connection, request)
                )

                service = request[42]

                start = int.from_bytes(
                    request[44:46],
                    "little",
                ) + 1

                count = int.from_bytes(
                    request[46:48],
                    "little",
                )

                if request[43] != 0x08:
                    raise AssertionError(
                        "Unexpected memory selector"
                    )

                if service == 7:
                    payload = request[
                        48:48 + count * 2
                    ]

                    self.writes.append(
                        (start, payload)
                    )

                    for i in range(count):
                        self.memory[start + i] = (
                            payload[i * 2:i * 2 + 2]
                        )

                    reply = bytearray(56)

                    reply[0] = 3
                    reply[2] = request[2]
                    reply[31] = 0xD4
                    reply[40:42] = b"\x01\x01"

                elif service == 4:
                    reply = bytearray(
                        self.response(request)
                    )

                    if count > 3:
                        raise AssertionError(
                            "Unexpected test read size"
                        )

                    for i in range(count):
                        if start + i in self.memory:
                            reply[
                                44 + i * 2:46 + i * 2
                            ] = self.memory[start + i]

                else:
                    raise AssertionError(
                        "Unexpected service"
                    )

                if self.behavior is not None:
                    reply = await self.behavior(
                        connection,
                        request,
                        bytes(reply),
                    )

                if reply is None:
                    return

                writer.write(reply)

                await writer.drain()

        except (
            asyncio.IncompleteReadError,
            ConnectionError,
        ):
            pass

        finally:
            writer.close()

            try:
                await writer.wait_closed()
            except OSError:
                pass


class WriteLifecycleTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None, **options):
        peer = await WritePeer(
            behavior,
            **options,
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def session(self, peer, **options):
        settings = {
            "allow_write": True,
            "reconnect_min": 0.001,
            "reconnect_max": 0.01,
        }

        settings.update(options)

        session = AsyncSession(
            "127.0.0.1",
            peer.port,
            **settings,
        )

        self.addAsyncCleanup(session.close)

        return session

    @staticmethod
    def request(start=100, payload=b"\x34\x12"):
        return WordWrite("R", start, payload)

    async def test_write_disabled_by_default(self):
        peer = await self.peer()

        session = AsyncSession(
            "127.0.0.1",
            peer.port,
        )

        self.addAsyncCleanup(session.close)

        self.assertFalse(session.allow_write)

        with self.assertRaises(
            WritePermissionError
        ):
            await session.submit_write(
                self.request()
            )

        self.assertEqual(peer.connections, 0)

    async def test_invalid_write_authorization(self):
        with self.assertRaises(ConfigurationError):
            AsyncSession(
                "127.0.0.1",
                allow_write=1,
            )

    async def test_invalid_descriptor_before_admission(self):
        peer = await self.peer()
        session = self.session(peer)

        with self.assertRaises(ConfigurationError):
            await session.submit_write(
                WordRead("R", 100)
            )

        self.assertEqual(peer.connections, 0)

    async def test_payload_limit_before_admission(self):
        peer = await self.peer()

        session = self.session(
            peer, max_payload=2
        )

        with self.assertRaises(ConfigurationError):
            await session.submit_write(
                self.request(payload=bytes(4))
            )

        self.assertEqual(peer.connections, 0)

    async def test_acknowledged_word_write(self):
        peer = await self.peer()
        session = self.session(peer)

        receipt = await session.submit_write(
            self.request()
        )

        completion = await receipt.wait()

        self.assertTrue(completion)

        self.assertEqual(
            completion.outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertTrue(
            receipt.transmission_started
        )

        self.assertTrue(receipt.done)

        self.assertEqual(
            receipt.state,
            WriteState.SETTLED,
        )

        self.assertEqual(
            peer.writes,
            [(100, b"\x34\x12")],
        )

        self.assertEqual(
            session.pending, 0
        )

        self.assertIs(
            receipt.completion,
            completion,
        )

    async def test_two_word_write_and_readback(self):
        peer = await self.peer()
        session = self.session(peer)

        payload = bytes.fromhex("0000803f")

        receipt = await session.submit_write(
            self.request(payload=payload)
        )

        self.assertTrue(
            await receipt.wait()
        )

        reply = await session.read(
            WordRead("R", 100, 2)
        )

        self.assertEqual(
            reply.payload, payload
        )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_cancel_before_actor_execution(self):
        peer = await self.peer()
        session = self.session(peer)

        receipt = await session.submit_write(
            self.request()
        )

        self.assertTrue(
            receipt.cancel_if_unsent()
        )

        completion = await receipt.wait()

        self.assertEqual(
            completion.outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertEqual(
            completion.status.code,
            StatusCode.CANCELLED,
        )

        self.assertFalse(
            receipt.transmission_started
        )

        self.assertEqual(
            peer.connections, 0
        )

        self.assertEqual(
            peer.writes, []
        )

    async def test_cancel_during_initialization(self):
        release = asyncio.Event()

        peer = await self.peer(
            init_release=release,
        )

        session = self.session(peer)

        receipt = await session.submit_write(
            self.request()
        )

        try:
            await asyncio.wait_for(
                peer.init_received.wait(), 2
            )

            self.assertEqual(
                receipt.state,
                WriteState.PREPARING,
            )

            self.assertTrue(
                receipt.cancel_if_unsent()
            )

        finally:
            release.set()

        completion = await receipt.wait()

        self.assertEqual(
            completion.outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertEqual(
            completion.status.code,
            StatusCode.CANCELLED,
        )

        self.assertEqual(
            peer.writes, []
        )

    async def test_initialization_failure_not_attempted(self):
        peer = await self.peer(
            bad_init=True
        )

        session = self.session(
            peer, read_retries=5
        )

        receipt = await session.submit_write(
            self.request()
        )

        completion = await receipt.wait()

        self.assertEqual(
            completion.outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertEqual(
            completion.status.code,
            StatusCode.PROTOCOL_ERROR,
        )

        self.assertFalse(
            receipt.transmission_started
        )

        self.assertEqual(
            peer.initializations, 1
        )

        self.assertEqual(
            peer.writes, []
        )

    async def test_queued_write_deadline_prevents_send(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 4:
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        read = asyncio.create_task(
            session.read(WordRead("R", 1))
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            receipt = await session.submit_write(
                self.request(),
                timeout=0.05,
            )

            await asyncio.sleep(0.1)

        finally:
            release.set()

            await read

        completion = await receipt.wait()

        self.assertEqual(
            completion.outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertEqual(
            completion.status.code,
            StatusCode.DEADLINE_EXCEEDED,
        )

        self.assertEqual(peer.writes, [])

    async def test_deadline_checked_at_transmission_boundary(self):
        peer = await self.peer()
        session = self.session(peer)

        # Delay immediately before the transport's
        # transmission hook, after request preparation.
        original = session._transport._exchange

        async def delayed(frame, before_send=None):
            if frame[42] == 7:
                await asyncio.sleep(0.1)

            return await original(
                frame, before_send
            )

        session._transport._exchange = delayed

        await session.read(
            WordRead("R", 1)
        )

        receipt = await session.submit_write(
            self.request(),
            timeout=0.05,
        )

        completion = await receipt.wait()

        self.assertEqual(
            completion.outcome,
            WriteOutcome.NOT_ATTEMPTED,
        )

        self.assertFalse(
            receipt.transmission_started
        )

        self.assertEqual(peer.writes, [])

    async def test_service_error_preserved(self):
        async def behavior(connection, request, reply):
            if request[42] == 7:
                frame = bytearray(reply)

                frame[31] = 0xD1
                frame[42:44] = b"\x01\x07"

                return bytes(frame)

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        receipt = await session.submit_write(
            self.request()
        )

        completion = await receipt.wait()

        self.assertEqual(
            completion.outcome,
            WriteOutcome.REJECTED,
        )

        self.assertEqual(
            completion.status.major, 1
        )

        self.assertEqual(
            completion.status.minor, 7
        )

        self.assertFalse(completion)

        self.assertTrue(session.ready)

        await session.read(
            WordRead("R", 1)
        )

        self.assertEqual(
            peer.initializations, 1
        )

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_lost_acknowledgment_is_uncertain(self):
        async def behavior(connection, request, reply):
            if request[42] == 7:
                return None

            return reply

        peer = await self.peer(behavior)

        session = self.session(
            peer, read_retries=5
        )

        receipt = await session.submit_write(
            self.request()
        )

        completion = await receipt.wait()

        self.assertEqual(
            completion.outcome,
            WriteOutcome.UNCERTAIN,
        )

        self.assertEqual(
            completion.status.code,
            StatusCode.UNCERTAIN_WRITE,
        )

        self.assertEqual(
            len(peer.writes), 1
        )

        # The peer applied the write despite
        # deliberately losing its acknowledgment.
        reply = await session.read(
            WordRead("R", 100)
        )

        self.assertEqual(
            reply.payload,
            b"\x34\x12",
        )

        self.assertEqual(
            len(peer.writes), 1
        )

        self.assertEqual(
            peer.initializations, 2
        )

    async def test_wrong_ack_sequence_is_uncertain(self):
        async def behavior(connection, request, reply):
            if request[42] == 7:
                frame = bytearray(reply)

                frame[2] = (
                    frame[2] + 1
                ) & 0xFF

                return bytes(frame)

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        receipt = await session.submit_write(
            self.request()
        )

        completion = await receipt.wait()

        self.assertEqual(
            completion.outcome,
            WriteOutcome.UNCERTAIN,
        )

        self.assertFalse(session.ready)

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_write_response_timeout_is_uncertain(self):
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 7:
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        session = self.session(
            peer,
            request_timeout=0.1,
            read_retries=3,
        )

        try:
            receipt = await session.submit_write(
                self.request()
            )

            completion = await receipt.wait()

            self.assertEqual(
                completion.outcome,
                WriteOutcome.UNCERTAIN,
            )

            self.assertEqual(
                len(peer.writes), 1
            )

        finally:
            release.set()

    async def test_cancelled_waiter_retains_write_receipt(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 7:
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        receipt = await session.submit_write(
            self.request()
        )

        waiter = asyncio.create_task(
            receipt.wait()
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            self.assertEqual(
                receipt.state,
                WriteState.TRANSMISSION_STARTED,
            )

            self.assertFalse(
                receipt.cancel_if_unsent()
            )

            waiter.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await waiter

            self.assertFalse(
                receipt.done
            )

        finally:
            release.set()

            await asyncio.gather(
                waiter,
                return_exceptions=True,
            )

        completion = await receipt.wait()

        self.assertEqual(
            completion.outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_multiple_receipt_waiters(self):
        peer = await self.peer()
        session = self.session(peer)

        receipt = await session.submit_write(
            self.request()
        )

        first, second = await asyncio.gather(
            receipt.wait(),
            receipt.wait(),
        )

        self.assertIs(first, second)

        self.assertTrue(first)

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_write_and_read_preserve_wire_order(self):
        peer = await self.peer()
        session = self.session(peer)

        receipt = await session.submit_write(
            self.request()
        )

        reply = await session.read(
            WordRead("R", 100)
        )

        completion = await receipt.wait()

        self.assertTrue(completion)

        self.assertEqual(
            reply.payload,
            b"\x34\x12",
        )

        self.assertEqual(
            [
                request[42]
                for _, request in peer.requests
            ],
            [7, 4],
        )

    async def test_write_queue_capacity(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()
            await release.wait()

            return reply

        peer = await self.peer(behavior)

        session = self.session(
            peer, max_pending=1
        )

        receipt = await session.submit_write(
            self.request()
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            with self.assertRaises(QueueFullError):
                await session.submit_write(
                    self.request(start=200)
                )

            self.assertEqual(
                session.pending, 1
            )

        finally:
            release.set()

        self.assertTrue(
            await receipt.wait()
        )

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_shutdown_settles_active_and_queued_writes(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()
            await release.wait()

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        active = await session.submit_write(
            self.request()
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            queued = await session.submit_write(
                self.request(start=200)
            )

            await asyncio.wait_for(
                session.close(), 2
            )

            first = await active.wait()

            second = await queued.wait()

            self.assertEqual(
                first.outcome,
                WriteOutcome.UNCERTAIN,
            )

            self.assertEqual(
                second.outcome,
                WriteOutcome.NOT_ATTEMPTED,
            )

            self.assertEqual(
                second.status.code,
                StatusCode.CLOSED,
            )

            self.assertEqual(
                len(peer.writes), 1
            )

            self.assertEqual(
                session.pending, 0
            )

        finally:
            release.set()


if __name__ == "__main__":
    unittest.main()