"""Foreground priority and bounded polling fairness."""

import asyncio
import time
import unittest

from gecomm import (
    AsyncSrtpDriver,
    DriverClosed,
    OperationDeadlineExceeded,
    QueueFullError,
)

from gecomm.scheduler import LogicalGate

from test_session import ScriptedPeer


class BackgroundGateTests(
    unittest.IsolatedAsyncioTestCase
):

    def deadline(self, seconds=2.0):
        return time.monotonic() + seconds

    async def wait_for_pending(
        self,
        gate,
        count,
    ):
        async def wait():
            while gate.pending < count:
                await asyncio.sleep(0)

        await asyncio.wait_for(
            wait(),
            1.0,
        )

    async def test_background_has_separate_capacity(self):
        gate = LogicalGate(1)

        entered = asyncio.Event()

        async def foreground():
            async with gate.hold(
                self.deadline()
            ):
                entered.set()

        async with gate.hold_background(
            self.deadline()
        ):
            task = asyncio.create_task(
                foreground()
            )

            await self.wait_for_pending(
                gate,
                2,
            )

            self.assertFalse(
                entered.is_set()
            )

            self.assertEqual(
                gate.pending,
                2,
            )

            with self.assertRaises(
                QueueFullError
            ):
                async with gate.hold(
                    self.deadline()
                ):
                    self.fail(
                        "Excess foreground admission"
                    )

        await asyncio.wait_for(
            task,
            1,
        )

        self.assertTrue(
            entered.is_set()
        )

        self.assertEqual(
            gate.pending,
            0,
        )

    async def test_one_background_slot(self):
        gate = LogicalGate(8)

        async with gate.hold_background(
            self.deadline()
        ):
            with self.assertRaises(
                QueueFullError
            ):
                async with gate.hold_background(
                    self.deadline()
                ):
                    self.fail(
                        "Excess background admission"
                    )

        self.assertEqual(
            gate.pending,
            0,
        )

    async def test_foreground_fifo_order_preserved(self):
        gate = LogicalGate(8)

        order = []

        async def foreground(number):
            async with gate.hold(
                self.deadline()
            ):
                order.append(number)

        async with gate.hold_background(
            self.deadline()
        ):
            tasks = [
                asyncio.create_task(
                    foreground(index)
                )
                for index in range(3)
            ]

            await self.wait_for_pending(
                gate,
                4,
            )

            self.assertEqual(
                order,
                [],
            )

        await asyncio.wait_for(
            asyncio.gather(*tasks),
            1,
        )

        self.assertEqual(
            order,
            [0, 1, 2],
        )

    async def test_foreground_priority_over_waiting_background(self):
        gate = LogicalGate(8)

        order = []

        async def foreground():
            async with gate.hold(
                self.deadline()
            ):
                order.append("foreground")

        async def background():
            async with gate.hold_background(
                self.deadline()
            ):
                order.append("background")

        async with gate.hold(
            self.deadline()
        ):
            poll = asyncio.create_task(
                background()
            )

            await self.wait_for_pending(
                gate,
                2,
            )

            explicit = asyncio.create_task(
                foreground()
            )

            await self.wait_for_pending(
                gate,
                3,
            )

        await asyncio.wait_for(
            asyncio.gather(
                poll,
                explicit,
            ),
            1,
        )

        self.assertEqual(
            order,
            [
                "foreground",
                "background",
            ],
        )

    async def test_waiting_background_receives_bounded_fairness(self):
        gate = LogicalGate(16)

        order = []

        async def foreground(number):
            async with gate.hold(
                self.deadline()
            ):
                order.append(number)

        async def background():
            async with gate.hold_background(
                self.deadline()
            ):
                order.append("poll")

        async with gate.hold(
            self.deadline()
        ):
            poll = asyncio.create_task(
                background()
            )

            await self.wait_for_pending(
                gate,
                2,
            )

            foreground_tasks = [
                asyncio.create_task(
                    foreground(index)
                )
                for index in range(8)
            ]

            await self.wait_for_pending(
                gate,
                10,
            )

        await asyncio.wait_for(
            asyncio.gather(
                poll,
                *foreground_tasks,
            ),
            1,
        )

        self.assertEqual(
            order,
            [
                0, 1, 2, 3,
                "poll",
                4, 5, 6, 7,
            ],
        )

        self.assertEqual(
            gate.pending,
            0,
        )

    async def test_background_expiration_releases_slot(self):
        gate = LogicalGate(8)

        async def background():
            async with gate.hold_background(
                self.deadline(0.02)
            ):
                self.fail(
                    "Expired background admitted"
                )

        async with gate.hold(
            self.deadline()
        ):
            task = asyncio.create_task(
                background()
            )

            with self.assertRaises(
                OperationDeadlineExceeded
            ):
                await task

            self.assertEqual(
                gate.pending,
                1,
            )

        async with gate.hold_background(
            self.deadline()
        ):
            self.assertEqual(
                gate.pending,
                1,
            )

        self.assertEqual(
            gate.pending,
            0,
        )

    async def test_background_cancellation_releases_slot(self):
        gate = LogicalGate(8)

        async def background():
            async with gate.hold_background(
                self.deadline()
            ):
                self.fail(
                    "Cancelled background admitted"
                )

        async with gate.hold(
            self.deadline()
        ):
            task = asyncio.create_task(
                background()
            )

            await self.wait_for_pending(
                gate,
                2,
            )

            task.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await task

            self.assertEqual(
                gate.pending,
                1,
            )

        async with gate.hold_background(
            self.deadline()
        ):
            pass

        self.assertEqual(
            gate.pending,
            0,
        )

    async def test_active_background_cancellation_releases_foreground(self):
        gate = LogicalGate(1)

        entered = asyncio.Event()
        released = asyncio.Event()

        async def background():
            async with gate.hold_background(
                self.deadline()
            ):
                entered.set()

                await asyncio.Event().wait()

        async def foreground():
            async with gate.hold(
                self.deadline()
            ):
                released.set()

        poll = asyncio.create_task(
            background()
        )

        await asyncio.wait_for(
            entered.wait(),
            1,
        )

        explicit = asyncio.create_task(
            foreground()
        )

        await self.wait_for_pending(
            gate,
            2,
        )

        poll.cancel()

        with self.assertRaises(
            asyncio.CancelledError
        ):
            await poll

        await asyncio.wait_for(
            explicit,
            1,
        )

        self.assertTrue(
            released.is_set()
        )

        self.assertEqual(
            gate.pending,
            0,
        )

    async def test_close_wakes_background_waiter(self):
        gate = LogicalGate(8)

        async def background():
            async with gate.hold_background(
                self.deadline()
            ):
                self.fail(
                    "Closed background admitted"
                )

        async with gate.hold(
            self.deadline()
        ):
            task = asyncio.create_task(
                background()
            )

            await self.wait_for_pending(
                gate,
                2,
            )

            gate.close()

            with self.assertRaises(
                DriverClosed
            ):
                await task

        self.assertEqual(
            gate.pending,
            0,
        )

        with self.assertRaises(
            DriverClosed
        ):
            async with gate.hold_background(
                self.deadline()
            ):
                self.fail(
                    "Closed scheduler admitted work"
                )


class WirePollingPriorityTests(
    unittest.IsolatedAsyncioTestCase
):

    async def test_explicit_read_interrupts_poll_at_block_boundary(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            offset = int.from_bytes(
                request[44:46],
                "little",
            )

            if offset == 99:
                entered.set()

                await release.wait()

            return reply

        peer = await ScriptedPeer(
            behavior=behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        plc = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            max_payload=8,
            max_pending=1,
        )

        self.addAsyncCleanup(plc.close)

        subscription = plc.subscribe(
            "%R100{12}",
            interval=10,
        )

        await subscription.start()

        explicit = None

        try:
            await asyncio.wait_for(
                entered.wait(),
                2,
            )

            explicit = asyncio.create_task(
                plc.read("%R500")
            )

            async def wait_for_admission():
                while (
                    plc._session.logical_pending < 2
                ):
                    if explicit.done():
                        self.fail(
                            "Foreground read completed "
                            "before active block released"
                        )

                    await asyncio.sleep(0)

            await asyncio.wait_for(
                wait_for_admission(),
                1,
            )

            # The first polling block is still
            # in flight. No second transaction
            # may have been transmitted.
            self.assertEqual(
                len(peer.requests),
                1,
            )

            release.set()

            foreground = await asyncio.wait_for(
                explicit,
                2,
            )

            self.assertTrue(foreground.ok)

            self.assertEqual(
                foreground.value,
                500,
            )

            updates = await asyncio.wait_for(
                subscription.get(),
                2,
            )

            self.assertEqual(
                updates[0].value,
                tuple(range(100, 112)),
            )

            offsets = [
                int.from_bytes(
                    request[44:46],
                    "little",
                )
                for _, request in peer.requests
            ]

            self.assertEqual(
                offsets,
                [
                    99,
                    499,
                    103,
                    107,
                ],
            )

            self.assertEqual(
                peer.connections,
                1,
            )

        finally:
            release.set()

            if (
                explicit is not None
                and not explicit.done()
            ):
                explicit.cancel()

                await asyncio.gather(
                    explicit,
                    return_exceptions=True,
                )

            await subscription.close()

    async def test_polling_does_not_enter_foreground_split_read(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            offset = int.from_bytes(
                request[44:46],
                "little",
            )

            if offset == 99:
                entered.set()

                await release.wait()

            return reply

        peer = await ScriptedPeer(
            behavior=behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        plc = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            max_payload=8,
        )

        self.addAsyncCleanup(plc.close)

        foreground = asyncio.create_task(
            plc.read("%R100{12}")
        )

        subscription = plc.subscribe(
            "%R500",
            interval=10,
        )

        try:
            await asyncio.wait_for(
                entered.wait(),
                2,
            )

            await subscription.start()

            async def wait_for_poll():
                while (
                    plc._session.logical_pending < 2
                ):
                    await asyncio.sleep(0)

            await asyncio.wait_for(
                wait_for_poll(),
                1,
            )

            release.set()

            result = await asyncio.wait_for(
                foreground,
                2,
            )

            self.assertEqual(
                result.value,
                tuple(range(100, 112)),
            )

            updates = await asyncio.wait_for(
                subscription.get(),
                2,
            )

            self.assertEqual(
                updates[0].value,
                500,
            )

            offsets = [
                int.from_bytes(
                    request[44:46],
                    "little",
                )
                for _, request in peer.requests
            ]

            self.assertEqual(
                offsets,
                [
                    99,
                    103,
                    107,
                    499,
                ],
            )

        finally:
            release.set()

            if not foreground.done():
                foreground.cancel()

                await asyncio.gather(
                    foreground,
                    return_exceptions=True,
                )

            await subscription.close()


if __name__ == "__main__":
    unittest.main()