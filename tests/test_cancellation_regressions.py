"""Regression targets for cancellation at polling and sync delivery boundaries.

All wire exchanges use an independent loopback peer. No real PLC is used.
"""

import asyncio
import threading
import unittest
from concurrent.futures import Future
from unittest.mock import patch

from gecomm import (
    AsyncSrtpDriver, QueueFullError, RequestTimeout, SrtpDriver,
    StatusCode, WriteOutcome,
)
from gecomm.protocol import WordRead
from test_session import ScriptedPeer
from test_write_lifecycle import WritePeer


class CancellationRegressionTests(unittest.IsolatedAsyncioTestCase):

    async def test_cancelled_poll_does_not_reject_foreground_at_capacity_one(self):
        await self.check_cancelled_poll()

    async def test_cancelled_poll_does_not_reject_coalesced_foreground(self):
        await self.check_cancelled_poll(coalesce_reads=True)

    async def test_cancelled_poll_does_not_reject_verified_write(self):
        await self.check_cancelled_poll(write=True)

    async def test_abandoned_poll_respects_foreground_deadline(self):
        await self.check_cancelled_poll(expire=True)

    async def test_abandoned_poll_expired_write_is_not_attempted(self):
        await self.check_cancelled_poll(write=True, expire=True)

    async def check_cancelled_poll(
        self, *, coalesce_reads=False, write=False, expire=False,
    ):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if int.from_bytes(request[44:46], "little") == 99:
                entered.set()
                await release.wait()
            return reply

        peer_type = WritePeer if write else ScriptedPeer
        peer = await peer_type(behavior=behavior).start()
        self.addAsyncCleanup(peer.close)
        plc = AsyncSrtpDriver(
            "127.0.0.1", peer.port, max_pending=1,
            operation_timeout=10, request_timeout=8,
            allow_write=write, coalesce_reads=coalesce_reads,
        )
        self.addAsyncCleanup(plc.close)

        poll = asyncio.create_task(
            plc._execute_poll(plc.compile_read("%R100"))
        )
        foreground = None
        try:
            await asyncio.wait_for(entered.wait(), 2)
            poll.cancel()
            # Poll cancellation returns promptly even while the
            # actor is still draining the physical exchange.
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(poll, 2)
            self.assertEqual(plc._session.pending, 1)

            # Direct physical submissions cannot bypass the bound.
            with self.assertRaises(QueueFullError):
                await plc._session.read(WordRead("R", 700))

            if write:
                foreground = asyncio.create_task(
                    plc.write(
                        "%R500", 321, dtype="INT", verify=True,
                        timeout=0.1 if expire else None,
                    )
                )
            elif expire:
                foreground = asyncio.create_task(
                    plc.read("%R500", timeout=0.1)
                )
            else:
                foreground = asyncio.create_task(plc.read("%R500"))

            async def admitted_or_completed():
                while not plc._session.logical_pending and not foreground.done():
                    await asyncio.sleep(0)

            await asyncio.wait_for(admitted_or_completed(), 2)
            self.assertEqual(len(peer.requests), 1)
            self.assertEqual(plc._session.pending, 1)

            if expire:
                result = await asyncio.wait_for(foreground, 2)
                self.assertFalse(result.ok)
                self.assertEqual(result.status.code, StatusCode.DEADLINE_EXCEEDED)
                if write:
                    self.assertEqual(result.write_outcome, WriteOutcome.NOT_ATTEMPTED)
                    self.assertEqual(peer.writes, [])
                self.assertEqual(len(peer.requests), 1)
                self.assertEqual(plc._session.logical_pending, 0)
                return

            self.assertFalse(foreground.done())
            release.set()
            result = await asyncio.wait_for(foreground, 3)
            self.assertTrue(result.ok, str(result.error))
            self.assertEqual(result.value, 321 if write else 500)
            self.assertEqual(
                [(req[42], int.from_bytes(req[44:46], "little"))
                 for _, req in peer.requests],
                [(4, 99), (7, 499), (4, 499)] if write
                else [(4, 99), (4, 499)],
            )
            if write:
                self.assertEqual(result.write_outcome, WriteOutcome.VERIFIED)
                self.assertEqual(len(peer.writes), 1)
            self.assertEqual(peer.connections, 1)
            self.assertEqual(plc._session.pending, 0)
        finally:
            release.set()
            tasks = [t for t in (poll, foreground) if t is not None]
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def test_interrupted_sync_wait_does_not_leave_hidden_consumer(self):
        peer = await ScriptedPeer().start()
        self.addAsyncCleanup(peer.close)
        plc = SrtpDriver("127.0.0.1", peer.port)
        self.addAsyncCleanup(asyncio.to_thread, plc.close)
        subscription = await asyncio.to_thread(
            plc.subscribe, "%R100", interval=60,
        )
        self.addAsyncCleanup(asyncio.to_thread, subscription.close)
        await asyncio.to_thread(subscription.start)
        await asyncio.to_thread(subscription.get, timeout=2)

        entered = threading.Event()
        original_get = subscription._get

        async def observed_get(timeout):
            entered.set()
            return await original_get(timeout)

        class InterruptedFuture(Future):
            """Inject interruption at the actual thread-side bridge wait."""

            def result(self, timeout=None):
                if not getattr(self, "_injected", False):
                    self._injected = True
                    if not entered.wait(2):
                        raise AssertionError("Async consumer did not start")
                    raise KeyboardInterrupt
                return super().result(timeout)

        def interrupted_get():
            # Catch in the worker thread, not the asyncio test runner.
            with self.assertRaises(KeyboardInterrupt):
                subscription.get()

        with patch.object(subscription, "_get", observed_get):
            with patch("gecomm.runtime.Future", InterruptedFuture):
                await asyncio.wait_for(
                    asyncio.to_thread(interrupted_get), 4,
                )

        # The first waiter was abandoned. A second legitimate consumer must
        # be able to wait normally, rather than encountering ConcurrencyError.
        with self.assertRaises(RequestTimeout):
            await asyncio.wait_for(
                asyncio.to_thread(subscription.get, timeout=0.05), 3,
            )
