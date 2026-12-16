"""Logical operation admission regression tests."""

import asyncio
import time
import unittest

from gecomm import (
    DriverClosed,
    OperationDeadlineExceeded,
    QueueFullError,
)

from gecomm.scheduler import LogicalGate


class SchedulerTests(
    unittest.IsolatedAsyncioTestCase
):

    async def test_fifo_admission(self):
        gate = LogicalGate(4)

        release = asyncio.Event()
        entered = asyncio.Event()

        order = []

        async def first():
            async with gate.hold(
                time.monotonic() + 5
            ):
                order.append(1)
                entered.set()

                await release.wait()

        async def next_operation(index):
            async with gate.hold(
                time.monotonic() + 5
            ):
                order.append(index)

        active = asyncio.create_task(first())

        await asyncio.wait_for(
            entered.wait(), 2
        )

        tasks = []

        try:
            for index in (2, 3, 4):
                task = asyncio.create_task(
                    next_operation(index)
                )

                tasks.append(task)

                await asyncio.sleep(0)

            self.assertEqual(
                gate.pending, 4
            )

            self.assertEqual(order, [1])

        finally:
            release.set()

            await asyncio.gather(
                active, *tasks
            )

        self.assertEqual(
            order, [1, 2, 3, 4]
        )

        self.assertEqual(
            gate.pending, 0
        )

    async def test_capacity_includes_active(self):
        gate = LogicalGate(1)

        async with gate.hold(
            time.monotonic() + 5
        ):
            with self.assertRaises(
                QueueFullError
            ):
                async with gate.hold(
                    time.monotonic() + 5
                ):
                    self.fail(
                        "Unexpected admission"
                    )

        self.assertEqual(
            gate.pending, 0
        )

    async def test_queue_deadline_releases_capacity(self):
        gate = LogicalGate(2)

        async with gate.hold(
            time.monotonic() + 5
        ):
            with self.assertRaises(
                OperationDeadlineExceeded
            ):
                async with gate.hold(
                    time.monotonic() + 0.05
                ):
                    self.fail(
                        "Expired work executed"
                    )

            self.assertEqual(
                gate.pending, 1
            )

        self.assertEqual(
            gate.pending, 0
        )

    async def test_cancelled_waiter_releases_capacity(self):
        gate = LogicalGate(2)

        async def waiting():
            async with gate.hold(
                time.monotonic() + 5
            ):
                self.fail(
                    "Cancelled work executed"
                )

        async with gate.hold(
            time.monotonic() + 5
        ):
            task = asyncio.create_task(
                waiting()
            )

            await asyncio.sleep(0)

            self.assertEqual(
                gate.pending, 2
            )

            task.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await task

            self.assertEqual(
                gate.pending, 1
            )

        self.assertEqual(
            gate.pending, 0
        )

    async def test_cancellation_during_handoff(self):
        gate = LogicalGate(2)

        async def waiting():
            async with gate.hold(
                time.monotonic() + 5
            ):
                self.fail(
                    "Cancelled work executed"
                )

        async with gate.hold(
            time.monotonic() + 5
        ):
            task = asyncio.create_task(
                waiting()
            )

            await asyncio.sleep(0)

            self.assertEqual(
                gate.pending, 2
            )

        # The active slot has been granted to
        # the next task, which has not resumed.
        task.cancel()

        with self.assertRaises(
            asyncio.CancelledError
        ):
            await task

        self.assertEqual(
            gate.pending, 0
        )

        async with gate.hold(
            time.monotonic() + 5
        ):
            self.assertEqual(
                gate.pending, 1
            )

    async def test_active_exception_releases_slot(self):
        gate = LogicalGate(1)

        with self.assertRaises(ValueError):
            async with gate.hold(
                time.monotonic() + 5
            ):
                raise ValueError(
                    "Synthetic operation error"
                )

        self.assertEqual(
            gate.pending, 0
        )

    async def test_close_releases_waiting_operations(self):
        gate = LogicalGate(3)

        async def waiting():
            async with gate.hold(
                time.monotonic() + 5
            ):
                self.fail(
                    "Closed work executed"
                )

        async with gate.hold(
            time.monotonic() + 5
        ):
            tasks = [
                asyncio.create_task(waiting())
                for _ in range(2)
            ]

            await asyncio.sleep(0)

            self.assertEqual(
                gate.pending, 3
            )

            gate.close()

            results = await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

            for result in results:
                self.assertIsInstance(
                    result, DriverClosed
                )

            self.assertEqual(
                gate.pending, 1
            )

            self.assertTrue(gate.closed)

        self.assertEqual(
            gate.pending, 0
        )

        with self.assertRaises(DriverClosed):
            async with gate.hold(
                time.monotonic() + 5
            ):
                self.fail(
                    "Closed scheduler admitted work"
                )

    async def test_expired_operation_not_admitted(self):
        gate = LogicalGate(1)

        with self.assertRaises(
            OperationDeadlineExceeded
        ):
            async with gate.hold(
                time.monotonic() - 1
            ):
                self.fail(
                    "Expired operation admitted"
                )

        self.assertEqual(
            gate.pending, 0
        )

    async def test_foreign_event_loop_rejected(self):
        gate = LogicalGate(1)

        async with gate.hold(
            time.monotonic() + 5
        ):
            pass

        def foreign():
            async def attempt():
                async with gate.hold(
                    time.monotonic() + 5
                ):
                    pass

            asyncio.run(attempt())

        from gecomm import ConcurrencyError

        with self.assertRaises(
            ConcurrencyError
        ):
            await asyncio.to_thread(foreign)


if __name__ == "__main__":
    unittest.main()