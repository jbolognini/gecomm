"""Async subscription lifecycle and driver integration."""

import asyncio
import unittest

from gecomm import (
    AsyncSrtpDriver,
    AsyncSubscription,
    ConfigurationError,
    DriverClosed,
    GecommError,
    QueueFullError,
    Result,
    Status,
    StatusCode,
    SubscriptionOptions,
)

from gecomm.subscription_manager import (
    MAX_SUBSCRIPTIONS,
)


class TestDriver(AsyncSrtpDriver):
    """Exercise public lifecycle without network timing."""

    def __init__(self):
        self.acquisitions = []
        self.values = {}
        self.status = Status()

        self.block = None
        self.entered = asyncio.Event()
        self.cancelled = asyncio.Event()

        self.unexpected_error = None

        super().__init__("127.0.0.1")

    async def _execute_poll(self, plan):
        # Keep lifecycle tests independent of
        # transport and physical scheduling.
        return await self.execute(plan)
    async def execute(
        self,
        plan,
        *,
        timeout=None,
    ):
        self.acquisitions.append(plan)

        self.entered.set()

        if self.block is not None:
            try:
                await self.block.wait()

            except asyncio.CancelledError:
                self.cancelled.set()
                raise

        if self.unexpected_error is not None:
            raise self.unexpected_error

        results = [
            Result(
                tag=item.label,
                value=(
                    self.values.get(
                        str(item.spec.reference),
                        0,
                    )
                    if self.status.ok
                    else None
                ),
                address=str(
                    item.spec.reference
                ),
                type=item.spec.dtype,
                status=self.status,
            )
            for item in plan.items
        ]

        if len(results) == 1:
            return results[0]

        return results


class SubscriptionManagerTests(
    unittest.IsolatedAsyncioTestCase
):

    async def asyncSetUp(self):
        self.plc = TestDriver()

        self.addAsyncCleanup(
            self.plc.close
        )

    async def next_batch(
        self,
        subscription,
    ):
        return await asyncio.wait_for(
            subscription.get(),
            1.0,
        )

    async def test_creation_is_inactive(self):
        subscription = self.plc.subscribe(
            "%R100"
        )

        self.assertIsInstance(
            subscription,
            AsyncSubscription,
        )

        self.assertEqual(
            self.plc.subscription_count,
            0,
        )

        await asyncio.sleep(0)

        self.assertEqual(
            self.plc.acquisitions,
            [],
        )

        with self.assertRaises(
            ConfigurationError
        ):
            await subscription.get()

        await subscription.close()

    async def test_context_manager_initial_delivery(self):
        async with self.plc.subscribe(
            "%R100",
            interval=0.01,
        ) as subscription:

            self.assertEqual(
                self.plc.subscription_count,
                1,
            )

            batch = await self.next_batch(
                subscription
            )

            self.assertEqual(
                batch[0].value,
                0,
            )

        self.assertTrue(
            subscription.closed
        )

        self.assertEqual(
            self.plc.subscription_count,
            0,
        )

    async def test_compiled_plan_reused(self):
        async with self.plc.subscribe(
            "%R100",
            "%R101",
            interval=0.01,
            changes_only=False,
        ) as subscription:

            for _ in range(3):
                batch = await self.next_batch(
                    subscription
                )

                self.assertEqual(
                    len(batch),
                    2,
                )

            self.assertGreaterEqual(
                len(self.plc.acquisitions),
                3,
            )

            self.assertTrue(
                all(
                    plan is subscription.plan
                    for plan in self.plc.acquisitions
                )
            )

    async def test_changes_only_delivery(self):
        async with self.plc.subscribe(
            "%R100",
            "%R101",
            interval=0.01,
        ) as subscription:

            await self.next_batch(
                subscription
            )

            self.plc.values["%R101"] = 25

            batch = await self.next_batch(
                subscription
            )

            self.assertEqual(
                [
                    (r.tag, r.value)
                    for r in batch
                ],
                [("%R101", 25)],
            )

    async def test_quality_loss_and_recovery(self):
        async with self.plc.subscribe(
            "%R100",
            interval=0.01,
        ) as subscription:

            await self.next_batch(
                subscription
            )

            self.plc.status = Status(
                StatusCode.TIMEOUT,
                "Synthetic timeout",
            )

            failed = await self.next_batch(
                subscription
            )

            self.assertFalse(
                failed[0].ok
            )

            self.assertIsNone(
                failed[0].value
            )

            self.plc.status = Status()

            recovered = await self.next_batch(
                subscription
            )

            self.assertTrue(
                recovered[0].ok
            )

            self.assertEqual(
                recovered[0].value,
                0,
            )

    async def test_independent_subscriptions(self):
        async with self.plc.subscribe(
            "%R100",
            interval=0.01,
        ) as first:

            async with self.plc.subscribe(
                "%R101",
                interval=0.02,
            ) as second:

                await self.next_batch(first)
                await self.next_batch(second)

                self.assertEqual(
                    self.plc.subscription_count,
                    2,
                )

                await first.close()

                self.assertFalse(
                    second.closed
                )

                self.plc.values["%R101"] = 99

                batch = await self.next_batch(
                    second
                )

                self.assertEqual(
                    batch[0].value,
                    99,
                )

                self.assertEqual(
                    self.plc.subscription_count,
                    1,
                )

    async def test_close_stops_future_acquisitions(self):
        subscription = self.plc.subscribe(
            "%R100",
            interval=0.005,
        )

        await subscription.start()

        await self.next_batch(
            subscription
        )

        await subscription.close()

        acquired = len(
            self.plc.acquisitions
        )

        await asyncio.sleep(0.03)

        self.assertEqual(
            len(self.plc.acquisitions),
            acquired,
        )

    async def test_close_cancels_active_acquisition(self):
        self.plc.block = asyncio.Event()

        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()

        await asyncio.wait_for(
            self.plc.entered.wait(),
            1.0,
        )

        await asyncio.wait_for(
            subscription.close(),
            1.0,
        )

        self.assertTrue(
            self.plc.cancelled.is_set()
        )

        self.assertEqual(
            self.plc.subscription_count,
            0,
        )

    async def test_close_before_task_first_runs(self):
        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()
        await subscription.close()

        self.assertEqual(
            self.plc.acquisitions,
            [],
        )

        self.assertEqual(
            self.plc.subscription_count,
            0,
        )

    async def test_driver_close_wakes_consumers(self):
        self.plc.block = asyncio.Event()

        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()

        consumer = asyncio.create_task(
            subscription.get()
        )

        await asyncio.sleep(0)

        await self.plc.close()

        with self.assertRaises(
            StopAsyncIteration
        ):
            await asyncio.wait_for(
                consumer,
                1.0,
            )

        self.assertTrue(
            subscription.closed
        )

        self.assertEqual(
            self.plc.subscription_count,
            0,
        )

    async def test_concurrent_driver_close(self):
        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()

        await asyncio.gather(
            self.plc.close(),
            self.plc.close(),
        )

        self.assertTrue(
            subscription.closed
        )

        self.assertEqual(
            self.plc.subscription_count,
            0,
        )

    async def test_closed_subscription_not_restartable(self):
        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()
        await subscription.close()

        with self.assertRaises(
            DriverClosed
        ):
            await subscription.start()

    async def test_closed_driver_rejects_subscription(self):
        pending = self.plc.subscribe(
            "%R100"
        )

        await self.plc.close()

        with self.assertRaises(
            DriverClosed
        ):
            self.plc.subscribe(
                "%R101"
            )

        with self.assertRaises(
            DriverClosed
        ):
            await pending.start()

    async def test_start_is_idempotent(self):
        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()
        await subscription.start()

        self.assertEqual(
            self.plc.subscription_count,
            1,
        )

        await subscription.close()

    async def test_invalid_subscription_rejected(self):
        for requests, kwargs in (
            ((), {}),
            (("not_a_tag",), {}),
            (("%R100",), {"interval": 0}),
            (("%R100",), {"interval": 0.0001}),
            (("%R100",), {"options": object()}),
            (
                ("%R100",),
                {
                    "options": SubscriptionOptions(),
                    "interval": 1.0,
                },
            ),
        ):
            with self.subTest(
                requests=requests,
                kwargs=kwargs,
            ):
                with self.assertRaises(
                    ConfigurationError
                ):
                    self.plc.subscribe(
                        *requests,
                        **kwargs,
                    )

        self.assertEqual(
            self.plc.subscription_count,
            0,
        )

    async def test_options_object(self):
        options = SubscriptionOptions(
            interval=0.02,
            deadband=0.5,
        )

        subscription = self.plc.subscribe(
            "%R100",
            options=options,
        )

        self.assertIs(
            subscription.options,
            options,
        )

        await subscription.close()

    async def test_subscription_limit(self):
        self.plc.block = asyncio.Event()

        active = []

        try:
            for _ in range(MAX_SUBSCRIPTIONS):
                subscription = self.plc.subscribe(
                    "%R100"
                )

                await subscription.start()

                active.append(subscription)

            excess = self.plc.subscribe(
                "%R101"
            )

            with self.assertRaises(
                QueueFullError
            ):
                await excess.start()

            await active.pop().close()

            await excess.start()

            active.append(excess)

            self.assertEqual(
                self.plc.subscription_count,
                MAX_SUBSCRIPTIONS,
            )

        finally:
            for subscription in active:
                await subscription.close()

    async def test_delivery_budget_limit(self):
        subscription = self.plc.subscribe(
            *("%R100",) * 17,
            delivery="fifo",
            capacity=4096,
        )

        with self.assertRaises(
            QueueFullError
        ):
            await subscription.start()

        self.assertEqual(
            self.plc.subscription_count,
            0,
        )

    async def test_unexpected_failure_reaches_consumer(self):
        self.plc.unexpected_error = (
            RuntimeError(
                "Synthetic programming error"
            )
        )

        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()

        with self.assertRaisesRegex(
            GecommError,
            "Synthetic programming error",
        ):
            await self.next_batch(
                subscription
            )

        self.assertTrue(
            subscription.closed
        )

        self.assertEqual(
            self.plc.subscription_count,
            0,
        )

    async def test_consumer_cancellation_preserves_subscription(self):
        self.plc.block = asyncio.Event()

        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()

        waiter = asyncio.create_task(
            subscription.get()
        )

        await asyncio.sleep(0)

        waiter.cancel()

        with self.assertRaises(
            asyncio.CancelledError
        ):
            await waiter

        self.assertFalse(
            subscription.closed
        )

        self.plc.block.set()

        result = await self.next_batch(
            subscription
        )

        self.assertEqual(
            result[0].value,
            0,
        )

    async def test_async_iteration(self):
        async with self.plc.subscribe(
            "%R100",
            interval=0.01,
            changes_only=False,
        ) as subscription:

            batches = []

            async def consume():
                async for batch in subscription:
                    batches.append(batch)

                    if len(batches) == 3:
                        break

            await asyncio.wait_for(
                consume(),
                1.0,
            )

            self.assertEqual(
                len(batches),
                3,
            )

    async def test_slow_consumer_does_not_block_acquisition(self):
        async with self.plc.subscribe(
            "%R100",
            interval=0.005,
            changes_only=False,
        ) as subscription:

            async def wait_for_samples():
                while (
                    subscription.diagnostics.samples
                    < 10
                ):
                    await asyncio.sleep(0.005)

            await asyncio.wait_for(
                wait_for_samples(),
                1.0,
            )

            self.assertEqual(
                subscription.diagnostics.pending_batches,
                1,
            )

            self.assertGreaterEqual(
                subscription.diagnostics.consolidated_results,
                9,
            )

            self.assertEqual(
                (await self.next_batch(
                    subscription
                ))[0].value,
                0,
            )


if __name__ == "__main__":
    unittest.main()