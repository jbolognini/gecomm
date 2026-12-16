"""Concurrency and lifecycle tests for AsyncSession.

The loopback peer constructs responses independently
of the production protocol codec.

No external controller is required.
"""

import asyncio
import unittest

from gecomm import (
    ConcurrencyError,
    ConfigurationError,
    DriverClosed,
    OperationDeadlineExceeded,
    PLCServiceError,
    ProtocolError,
    QueueFullError,
    TransportError,
)

from gecomm.protocol import (
    DiscreteRead,
    WordRead,
)

from gecomm.session import (
    AsyncSession,
    SessionState,
)


class ScriptedPeer:
    """Independent read-only loopback endpoint."""

    def __init__(self, behavior=None):
        self.behavior = behavior

        self.server = None
        self.tasks = set()
        self.writers = set()
        self.closing = False

        self.connections = 0
        self.initializations = 0

        self.requests = []

    @property
    def port(self):
        return (
            self.server.sockets[0]
            .getsockname()[1]
        )

    async def start(self):
        self.server = await asyncio.start_server(
            self._accept,
            "127.0.0.1",
            0,
        )

        return self

    def _accept(self, reader, writer):
        # Track writers before their handler starts. A task cancelled
        # before its first instruction cannot execute its finally block.
        if self.closing:
            writer.close()
            return
        self.writers.add(writer)
        self.connections += 1

        connection = self.connections

        task = asyncio.create_task(
            self._serve(
                reader,
                writer,
                connection,
            )
        )

        self.tasks.add(task)
        task.add_done_callback(
            lambda completed: self.writers.discard(writer)
        )

    @staticmethod
    def response(request):
        selector = request[43]

        offset = int.from_bytes(
            request[44:46], "little"
        )

        count = int.from_bytes(
            request[46:48], "little"
        )

        if selector in (0x08, 0x0A, 0x0C):
            payload = b"".join(
                ((offset + i + 1) & 0xFFFF)
                .to_bytes(2, "little")
                for i in range(count)
            )

        else:
            payload = bytes(
                (offset + i + 0xA5) & 0xFF
                for i in range(count)
            )

        frame = bytearray(56)

        frame[0] = 3
        frame[2] = request[2]
        frame[17] = 1
        frame[30] = request[30]
        frame[40:42] = b"\x01\x01"

        if len(payload) <= 6:
            frame[31] = 0xD4

            frame[44:44 + len(payload)] = (
                payload
            )

            frame[50] = 0xFF

            return bytes(frame)

        frame[31] = 0x94

        frame[4:6] = len(payload).to_bytes(
            2, "little"
        )

        frame[48:50] = b"\x01\x01"
        frame[50] = 4
        frame[51] = selector

        return bytes(frame) + payload

    async def _serve(
        self,
        reader,
        writer,
        connection,
    ):
        try:
            initial = await reader.readexactly(
                56
            )

            if initial != bytes(56):
                raise AssertionError(
                    "Expected initialization request"
                )

            self.initializations += 1

            writer.write(
                b"\x01" + bytes(55)
            )

            await writer.drain()

            while True:
                request = await reader.readexactly(
                    56
                )

                if (
                    request[0] != 2
                    or request[31] != 0xC0
                    or request[42] != 4
                ):
                    raise AssertionError(
                        "Expected reference-memory read"
                    )

                self.requests.append(
                    (connection, request)
                )

                reply = self.response(request)

                if self.behavior is not None:
                    reply = await self.behavior(
                        connection,
                        request,
                        reply,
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

    async def close(self):
        self.closing = True
        if self.server is not None:
            self.server.close()

        # Python 3.12+ can wait for active client transports in
        # Server.wait_closed(). Stop those transports and handlers
        # first, even when a client runtime has not yet been closed.
        writers = tuple(self.writers)
        tasks = tuple(self.tasks)
        for writer in writers:
            writer.close()
        for task in tasks:
            if not task.done():
                task.cancel()

        results = await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )
        await asyncio.gather(
            *(writer.wait_closed() for writer in writers),
            return_exceptions=True,
        )
        if self.server is not None:
            await self.server.wait_closed()

        for result in results:
            if isinstance(
                result,
                asyncio.CancelledError,
            ):
                continue

            if isinstance(result, BaseException):
                raise result


class SessionConfigurationTests(
    unittest.TestCase
):

    def test_invalid_pending_limit(self):
        for value in (
            0, -1, True, 1.5
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                AsyncSession(
                    "127.0.0.1",
                    max_pending=value,
                )

    def test_invalid_retry_count(self):
        for value in (
            -1, 11, True, 1.5
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                AsyncSession(
                    "127.0.0.1",
                    read_retries=value,
                )

    def test_invalid_backoff_range(self):
        with self.assertRaises(
            ConfigurationError
        ):
            AsyncSession(
                "127.0.0.1",
                reconnect_min=2,
                reconnect_max=1,
            )

    def test_invalid_operation_timeout(self):
        for value in (
            0, -1, True, float("inf")
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                AsyncSession(
                    "127.0.0.1",
                    operation_timeout=value,
                )

    def test_invalid_payload_limit(self):
        with self.assertRaises(
            ConfigurationError
        ):
            AsyncSession(
                "127.0.0.1",
                max_payload=0,
            )


class SessionTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await ScriptedPeer(
            behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def session(self, peer, **options):
        settings = {
            "reconnect_min": 0.001,
            "reconnect_max": 0.01,
        }

        settings.update(options)

        session = AsyncSession(
            "127.0.0.1",
            peer.port,
            **settings,
        )

        self.addAsyncCleanup(
            session.close
        )

        return session

    async def test_lazy_connection(self):
        peer = await self.peer()
        session = self.session(peer)

        await session.start()

        self.assertEqual(
            session.state,
            SessionState.DISCONNECTED,
        )

        self.assertEqual(
            peer.connections, 0
        )

        result = await session.read(
            WordRead("R", 100)
        )

        self.assertEqual(
            result.payload,
            b"\x64\x00",
        )

        self.assertTrue(session.ready)

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_multiple_reads_one_session(self):
        peer = await self.peer()
        session = self.session(peer)

        for index in range(1, 6):
            result = await session.read(
                WordRead("R", index)
            )

            self.assertEqual(
                result.payload,
                index.to_bytes(2, "little"),
            )

        self.assertEqual(
            peer.connections, 1
        )

        self.assertEqual(
            peer.initializations, 1
        )

        self.assertEqual(
            session.pending, 0
        )

    async def test_concurrent_callers(self):
        peer = await self.peer()

        session = self.session(
            peer,
            max_pending=64,
        )

        results = await asyncio.gather(
            *(
                session.read(
                    WordRead("R", i)
                )
                for i in range(1, 51)
            )
        )

        actual = [
            int.from_bytes(
                result.payload,
                "little",
            )
            for result in results
        ]

        self.assertEqual(
            actual,
            list(range(1, 51)),
        )

        self.assertEqual(
            peer.initializations, 1
        )

        self.assertEqual(
            len(peer.requests), 50
        )

        self.assertEqual(
            session.pending, 0
        )

    async def test_extended_register_read(self):
        peer = await self.peer()
        session = self.session(peer)

        reply = await session.read(
            WordRead("R", 100, 100)
        )

        self.assertEqual(
            len(reply.payload), 200
        )

        self.assertEqual(
            reply.payload[:2],
            b"\x64\x00",
        )

        self.assertEqual(
            reply.payload[-2:],
            b"\xc7\x00",
        )

    async def test_discrete_read_returns_raw_bytes(self):
        peer = await self.peer()
        session = self.session(peer)

        request = DiscreteRead(
            "M", 8, 2
        )

        reply = await session.read(
            request
        )

        self.assertEqual(
            reply.payload,
            b"\xa5\xa6",
        )

        self.assertEqual(
            request.normalize(
                reply.payload
            ),
            b"\x01",
        )

    async def test_payload_limit_before_connection(self):
        peer = await self.peer()

        session = self.session(
            peer, max_payload=64
        )

        with self.assertRaises(
            ConfigurationError
        ):
            await session.read(
                WordRead("R", 1, 33)
            )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_sequence_rollover(self):
        peer = await self.peer()
        session = self.session(peer)

        sequences = []

        for _ in range(257):
            reply = await session.read(
                WordRead("R", 1)
            )

            sequences.append(
                reply.sequence
            )

        self.assertEqual(
            sequences,
            list(range(1, 256)) + [0, 1],
        )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_service_error_preserves_session(self):
        count = 0

        async def behavior(
            connection,
            request,
            reply,
        ):
            nonlocal count

            count += 1

            if count == 1:
                error = bytearray(reply)

                error[31] = 0xD1
                error[42:44] = b"\x01\x07"

                return bytes(error)

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        with self.assertRaises(
            PLCServiceError
        ) as context:
            await session.read(
                WordRead("R", 1)
            )

        self.assertEqual(
            context.exception.major, 1
        )

        self.assertEqual(
            context.exception.minor, 7
        )

        result = await session.read(
            WordRead("R", 2)
        )

        self.assertEqual(
            result.payload, b"\x02\x00"
        )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_retry_after_connection_loss(self):
        async def behavior(
            connection,
            request,
            reply,
        ):
            if connection == 1:
                return reply[:10]

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        result = await session.read(
            WordRead("R", 5)
        )

        self.assertEqual(
            result.payload, b"\x05\x00"
        )

        self.assertEqual(
            peer.connections, 2
        )

        self.assertEqual(
            peer.initializations, 2
        )

        # A new initialized connection starts
        # a new sequence space.
        self.assertEqual(
            result.sequence, 1
        )

    async def test_retry_after_sequence_mismatch(self):
        async def behavior(
            connection,
            request,
            reply,
        ):
            if connection == 1:
                wrong = bytearray(reply)

                wrong[2] = (
                    request[2] + 1
                ) & 0xFF

                return bytes(wrong)

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        result = await session.read(
            WordRead("R", 5)
        )

        self.assertEqual(
            result.payload, b"\x05\x00"
        )

        self.assertEqual(
            peer.initializations, 2
        )

    async def test_protocol_error_without_retry(self):
        async def behavior(
            connection,
            request,
            reply,
        ):
            wrong = bytearray(reply)
            wrong[0] = 0xFF

            return bytes(wrong)

        peer = await self.peer(behavior)

        session = self.session(
            peer,
            read_retries=0,
        )

        with self.assertRaises(
            ProtocolError
        ):
            await session.read(
                WordRead("R", 1)
            )

        self.assertEqual(
            session.state,
            SessionState.DISCONNECTED,
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_bounded_read_retries(self):
        async def behavior(
            connection,
            request,
            reply,
        ):
            return None

        peer = await self.peer(behavior)

        session = self.session(
            peer,
            read_retries=2,
        )

        with self.assertRaises(
            TransportError
        ):
            await session.read(
                WordRead("R", 1)
            )

        self.assertEqual(
            peer.initializations, 3
        )

        self.assertEqual(
            len(peer.requests), 3
        )

    async def test_queue_capacity_includes_active(self):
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

        session = self.session(
            peer,
            max_pending=1,
        )

        first = asyncio.create_task(
            session.read(
                WordRead("R", 1)
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            self.assertEqual(
                session.pending, 1
            )

            with self.assertRaises(
                QueueFullError
            ):
                await session.read(
                    WordRead("R", 2)
                )

            release.set()

            result = await first

            self.assertEqual(
                result.payload,
                b"\x01\x00",
            )

        finally:
            release.set()

            await asyncio.gather(
                first,
                return_exceptions=True,
            )

        self.assertEqual(
            session.pending, 0
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_queued_deadline_prevents_transmission(self):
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
        session = self.session(peer)

        first = asyncio.create_task(
            session.read(
                WordRead("R", 1)
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            with self.assertRaises(
                OperationDeadlineExceeded
            ):
                await session.read(
                    WordRead("R", 2),
                    timeout=0.05,
                )

            release.set()

            await first

            result = await session.read(
                WordRead("R", 3)
            )

            self.assertEqual(
                result.payload, b"\x03\x00"
            )

        finally:
            release.set()

            await asyncio.gather(
                first,
                return_exceptions=True,
            )

        transmitted = [
            int.from_bytes(
                request[44:46],
                "little",
            ) + 1
            for _, request in peer.requests
        ]

        self.assertEqual(
            transmitted, [1, 3]
        )

    async def test_cancelled_queued_read_is_skipped(self):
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
        session = self.session(peer)

        first = asyncio.create_task(
            session.read(
                WordRead("R", 1)
            )
        )

        second = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            second = asyncio.create_task(
                session.read(
                    WordRead("R", 2)
                )
            )

            # Allow admission while the actor is
            # blocked on the first wire response.
            await asyncio.sleep(0)

            self.assertEqual(
                session.pending, 2
            )

            second.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await second

            release.set()

            await first

            await session.read(
                WordRead("R", 3)
            )

        finally:
            release.set()

            tasks = [first]

            if second is not None:
                tasks.append(second)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        transmitted = [
            int.from_bytes(
                request[44:46],
                "little",
            ) + 1
            for _, request in peer.requests
        ]

        self.assertEqual(
            transmitted, [1, 3]
        )

    async def test_cancelled_active_read_is_drained(self):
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
        session = self.session(peer)

        first = asyncio.create_task(
            session.read(
                WordRead("R", 1)
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            first.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await first

            release.set()

            result = await session.read(
                WordRead("R", 2)
            )

            self.assertEqual(
                result.payload, b"\x02\x00"
            )

        finally:
            release.set()

            await asyncio.gather(
                first,
                return_exceptions=True,
            )

        self.assertEqual(
            peer.initializations, 1
        )

        self.assertEqual(
            len(peer.requests), 2
        )

    async def test_independent_concurrent_sessions(self):
        both_received = asyncio.Event()
        count = 0

        async def behavior(
            connection,
            request,
            reply,
        ):
            nonlocal count

            count += 1

            if count == 2:
                both_received.set()

            await both_received.wait()

            return reply

        peer = await self.peer(behavior)

        first = self.session(peer)
        second = self.session(peer)

        results = await asyncio.wait_for(
            asyncio.gather(
                first.read(
                    WordRead("R", 1)
                ),
                second.read(
                    WordRead("R", 2)
                ),
            ),
            timeout=3,
        )

        self.assertEqual(
            [r.payload for r in results],
            [b"\x01\x00", b"\x02\x00"],
        )

        self.assertEqual(
            peer.initializations, 2
        )

    async def test_close_resolves_active_and_queued(self):
        received = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            received.set()

            await asyncio.Event().wait()

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        first = asyncio.create_task(
            session.read(
                WordRead("R", 1)
            )
        )

        await asyncio.wait_for(
            received.wait(), 2
        )

        second = asyncio.create_task(
            session.read(
                WordRead("R", 2)
            )
        )

        await asyncio.sleep(0)

        self.assertEqual(
            session.pending, 2
        )

        await asyncio.wait_for(
            session.close(), 2
        )

        results = await asyncio.gather(
            first,
            second,
            return_exceptions=True,
        )

        for result in results:
            self.assertIsInstance(
                result, DriverClosed
            )

        self.assertEqual(
            session.state,
            SessionState.CLOSED,
        )

        self.assertEqual(
            session.pending, 0
        )

        self.assertFalse(session.ready)

    async def test_concurrent_close(self):
        peer = await self.peer()
        session = self.session(peer)

        await session.read(
            WordRead("R", 1)
        )

        await asyncio.gather(
            session.close(),
            session.close(),
            session.close(),
        )

        self.assertEqual(
            session.state,
            SessionState.CLOSED,
        )

    async def test_close_before_start(self):
        peer = await self.peer()
        session = self.session(peer)

        await session.close()

        self.assertEqual(
            session.state,
            SessionState.CLOSED,
        )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_read_after_close(self):
        peer = await self.peer()
        session = self.session(peer)

        await session.close()

        with self.assertRaises(
            DriverClosed
        ):
            await session.read(
                WordRead("R", 1)
            )

    async def test_foreign_event_loop_rejected(self):
        peer = await self.peer()
        session = self.session(peer)

        await session.start()

        def foreign_thread():
            async def attempt():
                await session.read(
                    WordRead("R", 1)
                )

            asyncio.run(attempt())

        with self.assertRaises(
            ConcurrencyError
        ):
            await asyncio.to_thread(
                foreign_thread
            )

        result = await session.read(
            WordRead("R", 2)
        )

        self.assertEqual(
            result.payload,
            b"\x02\x00",
        )

    async def test_exception_delivery_preserves_actor(self):
        async def behavior(
            connection,
            request,
            reply,
        ):
            offset = int.from_bytes(
                request[44:46],
                "little",
            )

            if offset == 0:
                error = bytearray(reply)

                error[31] = 0xD1
                error[42:44] = b"\x01\x07"

                return bytes(error)

            return reply

        peer = await self.peer(behavior)
        session = self.session(peer)

        for _ in range(5):
            with self.assertRaises(
                PLCServiceError
            ) as context:
                await session.read(
                    WordRead("R", 1)
                )

            self.assertEqual(
                context.exception.major, 1
            )

            self.assertEqual(
                context.exception.minor, 7
            )

            self.assertFalse(
                session._worker.done()
            )

            self.assertTrue(session.ready)

            result = await session.read(
                WordRead("R", 2)
            )

            self.assertEqual(
                result.payload, b"\x02\x00"
            )

        self.assertEqual(
            peer.initializations, 1
        )

        self.assertEqual(
            len(peer.requests), 10
        )

        self.assertEqual(
            session.pending, 0
        )

    async def test_delivered_exception_has_no_actor_frames(self):
        async def behavior(
            connection,
            request,
            reply,
        ):
            if connection == 1:
                return reply[:10]

            return reply

        peer = await self.peer(behavior)

        session = self.session(
            peer,
            read_retries=0,
        )

        caught = None

        try:
            await session.read(
                WordRead("R", 1)
            )

        except TransportError as error:
            caught = error

        self.assertIsNotNone(caught)

        # Inspect the complete exception chain.
        # None of its tracebacks may reference
        # the live session actor.
        pending = [caught]
        visited = set()

        while pending:
            current = pending.pop()

            if id(current) in visited:
                continue

            visited.add(id(current))

            traceback = current.__traceback__

            while traceback is not None:
                frame_name = (
                    traceback.tb_frame
                    .f_code.co_name
                )

                self.assertNotIn(
                    frame_name,
                    (
                        "_run",
                        "_execute_read",
                        "_ensure_ready",
                        "_exchange",
                        "_receive_frame",
                    ),
                )

                traceback = traceback.tb_next

            if current.__cause__ is not None:
                pending.append(
                    current.__cause__
                )

            if current.__context__ is not None:
                pending.append(
                    current.__context__
                )

        self.assertFalse(
            session._worker.done()
        )

        self.assertEqual(
            session.state,
            SessionState.DISCONNECTED,
        )

        result = await session.read(
            WordRead("R", 2)
        )

        self.assertEqual(
            result.payload, b"\x02\x00"
        )

        self.assertTrue(session.ready)

        self.assertEqual(
            peer.initializations, 2
        )
    async def test_context_manager_shutdown(self):
        peer = await self.peer()
        session = self.session(peer)

        async with session:
            result = await session.read(
                WordRead("R", 1)
            )

            self.assertEqual(
                result.payload,
                b"\x01\x00",
            )

        self.assertEqual(
            session.state,
            SessionState.CLOSED,
        )

        self.assertTrue(
            session._worker.done()
        )


if __name__ == "__main__":
    unittest.main()
