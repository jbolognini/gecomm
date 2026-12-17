"""Cross-thread communication runtime tests.

The independently scripted TCP endpoint is
shared with the asynchronous session test suite.
"""

import asyncio
import threading
import unittest

from concurrent.futures import (
    Future,
    ThreadPoolExecutor,
)

from gecomm import (
    CommunicationRuntime,
    ConcurrencyError,
    ConfigurationError,
    DriverClosed,
    OperationDeadlineExceeded,
    PLCServiceError,
    QueueFullError,
)

from gecomm.protocol import WordRead

from test_session import ScriptedPeer


class RuntimeConfigurationTests(unittest.TestCase):

    def test_invalid_pending_capacity(self):
        for value in (
            0, -1, True, 1.5
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                CommunicationRuntime(
                    max_pending=value
                )

    def test_invalid_shutdown_timeout(self):
        for value in (
            0, -1, True, float("inf")
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                CommunicationRuntime(
                    close_timeout=value
                )

    def test_context_manager_shutdown(self):
        with CommunicationRuntime() as runtime:
            self.assertFalse(runtime.closed)

            self.assertEqual(
                runtime.pending, 0
            )

        self.assertTrue(runtime.closed)

        self.assertEqual(
            runtime.session_count, 0
        )

    def test_idempotent_shutdown(self):
        runtime = CommunicationRuntime()

        runtime.close()
        runtime.close()

        self.assertTrue(runtime.closed)

    def test_repeated_runtime_lifecycle(self):
        for _ in range(5):
            with CommunicationRuntime() as runtime:
                thread = runtime._thread

                self.assertTrue(
                    thread.is_alive()
                )

            self.assertFalse(
                thread.is_alive()
            )

    def test_open_after_shutdown(self):
        runtime = CommunicationRuntime()

        runtime.close()

        with self.assertRaises(DriverClosed):
            runtime.open_session(
                "127.0.0.1"
            )

    def test_blocking_call_rejected_on_owner(self):
        with CommunicationRuntime() as runtime:
            outcome = Future()

            def attempt():
                try:
                    runtime.close()

                except BaseException as error:
                    outcome.set_exception(
                        error
                    )

                else:
                    outcome.set_result(None)

            runtime._loop.call_soon_threadsafe(
                attempt
            )

            with self.assertRaises(
                ConcurrencyError
            ):
                outcome.result(timeout=2)


class RuntimeTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await ScriptedPeer(
            behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def runtime(self, **options):
        runtime = CommunicationRuntime(
            **options
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            runtime.close,
        )

        return runtime

    def session(
        self,
        runtime,
        peer,
        **options,
    ):
        settings = {
            "reconnect_min": 0.001,
            "reconnect_max": 0.01,
        }

        settings.update(options)

        return runtime.open_session(
            "127.0.0.1",
            peer.port,
            **settings,
        )

    async def read(
        self,
        runtime,
        session,
        index,
        **options,
    ):
        return await asyncio.to_thread(
            runtime.read,
            session,
            WordRead("R", index),
            **options,
        )

    async def test_basic_synchronous_read(self):
        peer = await self.peer()
        runtime = self.runtime()

        session = self.session(
            runtime, peer
        )

        reply = await self.read(
            runtime, session, 100
        )

        self.assertEqual(
            reply.payload,
            b"\x64\x00",
        )

        self.assertEqual(
            peer.initializations, 1
        )

        self.assertEqual(
            runtime.pending, 0
        )

    async def test_multiple_threads_share_session(self):
        peer = await self.peer()
        runtime = self.runtime()

        session = self.session(
            runtime, peer
        )

        def run_threads():
            def read(index):
                reply = runtime.read(
                    session,
                    WordRead("R", index),
                )

                return int.from_bytes(
                    reply.payload,
                    "little",
                )

            with ThreadPoolExecutor(
                max_workers=8
            ) as executor:

                return list(
                    executor.map(
                        read,
                        range(1, 65),
                    )
                )

        results = await asyncio.to_thread(
            run_threads
        )

        self.assertEqual(
            results,
            list(range(1, 65)),
        )

        self.assertEqual(
            peer.initializations, 1
        )

        self.assertEqual(
            len(peer.requests), 64
        )

        self.assertEqual(
            runtime.pending, 0
        )

    async def test_independent_sessions_overlap(self):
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

        peer = await self.peer(
            behavior
        )

        runtime = self.runtime()

        first = self.session(
            runtime, peer
        )

        second = self.session(
            runtime, peer
        )

        replies = await asyncio.wait_for(
            asyncio.gather(
                self.read(
                    runtime, first, 1
                ),
                self.read(
                    runtime, second, 2
                ),
            ),
            timeout=3,
        )

        self.assertEqual(
            [r.payload for r in replies],
            [b"\x01\x00", b"\x02\x00"],
        )

        self.assertEqual(
            peer.initializations, 2
        )

        self.assertEqual(
            runtime.session_count, 2
        )

        self.assertEqual(
            runtime.pending, 0
        )

    async def test_runtime_capacity_is_global(self):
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

        peer = await self.peer(
            behavior
        )

        runtime = self.runtime(
            max_pending=1
        )

        first = self.session(
            runtime, peer
        )

        second = self.session(
            runtime, peer
        )

        task = asyncio.create_task(
            self.read(
                runtime, first, 1
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            self.assertEqual(
                runtime.pending, 1
            )

            with self.assertRaises(
                QueueFullError
            ):
                await self.read(
                    runtime, second, 2
                )

            release.set()

            reply = await task

            self.assertEqual(
                reply.payload,
                b"\x01\x00",
            )

        finally:
            release.set()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

        self.assertEqual(
            runtime.pending, 0
        )

    async def test_peer_cleanup_before_runtime_shutdown(self):
        # Deliberately register the peer after the runtime so LIFO
        # cleanup closes the server first, as in the admission test.
        runtime = self.runtime()
        peer = await self.peer()
        session = self.session(runtime, peer)
        reply = await self.read(runtime, session, 1)
        self.assertEqual(reply.payload, b"\x01\x00")
        self.assertFalse(runtime.closed)
        # A server with a live client must close independently.
        await asyncio.wait_for(peer.close(), timeout=2)
        self.assertFalse(runtime.closed)
        self.assertTrue(all(task.done() for task in peer.tasks))

    async def test_admission_before_loop_submission(self):
        runtime = self.runtime(
            max_pending=1
        )

        peer = await self.peer()

        session = self.session(
            runtime, peer
        )

        blocked = threading.Event()
        release = threading.Event()
        submitted = threading.Event()

        def block_loop():
            blocked.set()

            release.wait(timeout=3)

        runtime._loop.call_soon_threadsafe(
            block_loop
        )

        self.assertTrue(
            await asyncio.to_thread(
                blocked.wait, 2
            )
        )

        # Signal after admission, while the owning
        # event loop cannot process the submission.
        original = runtime._schedule_locked

        def observed(*args, **kwargs):
            future = original(
                *args, **kwargs
            )

            submitted.set()

            return future

        runtime._schedule_locked = observed

        task = asyncio.create_task(
            self.read(
                runtime, session, 1
            )
        )

        try:
            self.assertTrue(
                await asyncio.to_thread(
                    submitted.wait, 2
                )
            )

            self.assertEqual(
                runtime.pending, 1
            )

            with self.assertRaises(
                QueueFullError
            ):
                await self.read(
                    runtime, session, 2
                )

        finally:
            release.set()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

            runtime._schedule_locked = (
                original
            )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_deadline_includes_bridge_wait(self):
        runtime = self.runtime()

        peer = await self.peer()

        session = self.session(
            runtime, peer
        )

        blocked = threading.Event()
        release = threading.Event()

        def block_loop():
            blocked.set()
            release.wait(timeout=3)

        runtime._loop.call_soon_threadsafe(
            block_loop
        )

        self.assertTrue(
            await asyncio.to_thread(
                blocked.wait, 2
            )
        )

        try:
            with self.assertRaises(
                OperationDeadlineExceeded
            ):
                await self.read(
                    runtime,
                    session,
                    1,
                    timeout=0.1,
                )

            # The caller has returned, but capacity
            # remains occupied until the bridge job
            # reaches its terminal outcome.
            self.assertEqual(
                runtime.pending, 1
            )

        finally:
            release.set()

        reply = await self.read(
            runtime, session, 2
        )

        self.assertEqual(
            reply.payload,
            b"\x02\x00",
        )

        transmitted = [
            int.from_bytes(
                request[44:46], "little"
            ) + 1
            for _, request in peer.requests
        ]

        self.assertEqual(
            transmitted, [2]
        )

    async def test_close_one_session_preserves_others(self):
        peer = await self.peer()
        runtime = self.runtime()

        first = self.session(
            runtime, peer
        )

        second = self.session(
            runtime, peer
        )

        await self.read(
            runtime, first, 1
        )

        await self.read(
            runtime, second, 2
        )

        await asyncio.to_thread(
            runtime.close_session,
            first,
        )

        self.assertFalse(runtime.closed)

        self.assertEqual(
            runtime.session_count, 1
        )

        reply = await self.read(
            runtime, second, 3
        )

        self.assertEqual(
            reply.payload,
            b"\x03\x00",
        )

        self.assertEqual(
            peer.initializations, 2
        )

    async def test_close_bypasses_saturated_queue(self):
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

        peer = await self.peer(
            behavior
        )

        runtime = self.runtime(
            max_pending=1
        )

        session = self.session(
            runtime, peer
        )

        task = asyncio.create_task(
            self.read(
                runtime, session, 1
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            self.assertEqual(
                runtime.pending, 1
            )

            await asyncio.to_thread(
                runtime.close_session,
                session,
            )

            outcomes = await asyncio.gather(
                task,
                return_exceptions=True,
            )

            self.assertIsInstance(
                outcomes[0],
                DriverClosed,
            )

            self.assertEqual(
                runtime.session_count, 0
            )

            self.assertEqual(
                runtime.pending, 0
            )

        finally:
            release.set()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

    async def test_service_errors_cross_thread_boundary(self):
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

        peer = await self.peer(
            behavior
        )

        runtime = self.runtime()

        session = self.session(
            runtime, peer
        )

        for _ in range(3):
            with self.assertRaises(
                PLCServiceError
            ) as context:
                await self.read(
                    runtime, session, 1
                )

            self.assertEqual(
                context.exception.major, 1
            )

            self.assertEqual(
                context.exception.minor, 7
            )

            reply = await self.read(
                runtime, session, 2
            )

            self.assertEqual(
                reply.payload,
                b"\x02\x00",
            )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_foreign_session_rejected(self):
        peer = await self.peer()

        first = self.runtime()
        second = self.runtime()

        session = self.session(
            first, peer
        )

        with self.assertRaises(
            ConfigurationError
        ):
            await self.read(
                second, session, 1
            )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_shutdown_resolves_pending_reads(self):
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

        peer = await self.peer(
            behavior
        )

        runtime = self.runtime()

        session = self.session(
            runtime, peer
        )

        task = asyncio.create_task(
            self.read(
                runtime, session, 1
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            await asyncio.to_thread(
                runtime.close
            )

            result = await asyncio.gather(
                task,
                return_exceptions=True,
            )

            self.assertIsInstance(
                result[0], DriverClosed
            )

            self.assertTrue(runtime.closed)

            self.assertEqual(
                runtime.pending, 0
            )

            self.assertEqual(
                runtime.session_count, 0
            )

        finally:
            release.set()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

    async def test_concurrent_runtime_shutdown(self):
        peer = await self.peer()
        runtime = self.runtime()

        session = self.session(
            runtime, peer
        )

        await self.read(
            runtime, session, 1
        )

        await asyncio.gather(
            asyncio.to_thread(
                runtime.close
            ),
            asyncio.to_thread(
                runtime.close
            ),
            asyncio.to_thread(
                runtime.close
            ),
        )

        self.assertTrue(runtime.closed)

        self.assertEqual(
            runtime.session_count, 0
        )

    async def test_close_unconnected_session(self):
        peer = await self.peer()
        runtime = self.runtime()

        session = self.session(
            runtime, peer
        )

        await asyncio.to_thread(
            runtime.close_session,
            session,
        )

        await asyncio.to_thread(
            runtime.close_session,
            session,
        )

        self.assertEqual(
            peer.connections, 0
        )

        self.assertEqual(
            runtime.session_count, 0
        )


if __name__ == "__main__":
    unittest.main()
