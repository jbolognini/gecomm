"""Subscription cache and polling diagnostics tests."""

import asyncio
import unittest

from gecomm import (
    AsyncSrtpDriver,
    CacheSnapshot,
    CatalogEntry,
    ConfigurationError,
    DriverClosed,
    PollingDiagnostics,
    QueueFullError,
    Result,
    Status,
    StatusCode,
    TagCatalog,
    TagSpec,
)

from test_session import ScriptedPeer
from test_subscription_manager import TestDriver


class SnapshotTests(unittest.TestCase):

    def test_freshness_threshold(self):
        spec = TagSpec("%R100")

        result = Result(
            tag="Value",
            value=0,
            type="WORD",
            address="%R100",
        )

        snapshot = CacheSnapshot(
            spec=spec,
            latest=result,
            last_good=result,
            age=0.25,
            last_good_age=0.25,
        )

        self.assertTrue(
            snapshot.is_fresh(0.25)
        )

        self.assertFalse(
            snapshot.is_fresh(0.249)
        )

    def test_failed_result_never_fresh(self):
        spec = TagSpec("%R100")

        snapshot = CacheSnapshot(
            spec=spec,
            latest=Result(
                tag="Value",
                status=Status(
                    StatusCode.TIMEOUT
                ),
            ),
            last_good=Result(
                tag="Value",
                value=7,
            ),
            age=0.0,
            last_good_age=0.5,
        )

        self.assertFalse(
            snapshot.is_fresh(10)
        )

    def test_invalid_freshness_threshold(self):
        snapshot = CacheSnapshot(
            TagSpec("%R100")
        )

        for value in (
            -1, True, "1",
            float("nan"),
            float("inf"),
        ):
            with self.subTest(value=value):
                with self.assertRaises(
                    ConfigurationError
                ):
                    snapshot.is_fresh(value)


class SubscriptionCacheTests(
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
            2.0,
        )

    async def wait_for_samples(
        self,
        subscription,
        target,
    ):
        async def wait():
            while (
                subscription.diagnostics.samples
                < target
            ):
                await asyncio.sleep(0.001)

        await asyncio.wait_for(
            wait(),
            2.0,
        )

    async def test_empty_cache_before_acquisition(self):
        self.plc.block = asyncio.Event()

        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()

        snapshot = subscription.snapshot()[0]

        self.assertIsNone(snapshot.latest)
        self.assertIsNone(snapshot.last_good)
        self.assertIsNone(snapshot.age)

        self.assertFalse(
            snapshot.is_fresh(1.0)
        )

        self.assertEqual(
            self.plc.polling_diagnostics
            .cached_definitions,
            1,
        )

        self.assertEqual(
            self.plc.polling_diagnostics
            .populated_definitions,
            0,
        )

    async def test_successful_cache_population(self):
        self.plc.values["%R100"] = 42

        async with self.plc.subscribe(
            "%R100",
            interval=10,
        ) as subscription:

            delivered = (
                await self.next_batch(
                    subscription
                )
            )[0]

            snapshot = (
                subscription.snapshot()[0]
            )

            self.assertEqual(
                snapshot.latest,
                delivered,
            )

            self.assertEqual(
                snapshot.last_good,
                delivered,
            )

            self.assertTrue(
                snapshot.is_fresh(2)
            )

            self.assertGreaterEqual(
                snapshot.age,
                0,
            )

            self.assertEqual(
                snapshot.age,
                snapshot.last_good_age,
            )

    async def test_failure_retains_last_good(self):
        self.plc.values["%R100"] = 42

        async with self.plc.subscribe(
            "%R100",
            interval=0.01,
        ) as subscription:

            await self.next_batch(
                subscription
            )

            good = subscription.snapshot()[0]

            self.plc.status = Status(
                StatusCode.TIMEOUT,
                "Acquisition failed",
            )

            await self.next_batch(
                subscription
            )

            failed = subscription.snapshot()[0]

            self.assertFalse(
                failed.latest.ok
            )

            self.assertIsNone(
                failed.latest.value
            )

            self.assertEqual(
                failed.last_good,
                good.latest,
            )

            self.assertFalse(
                failed.is_fresh(100)
            )

            self.assertGreater(
                failed.last_good_age,
                failed.age,
            )

            self.plc.status = Status()

            await self.next_batch(
                subscription
            )

            recovered = (
                subscription.snapshot()[0]
            )

            self.assertTrue(
                recovered.latest.ok
            )

            self.assertEqual(
                recovered.latest.value,
                42,
            )

            self.assertEqual(
                recovered.latest,
                recovered.last_good,
            )

    async def test_filtered_sample_updates_cache(self):
        self.plc.values["%R100"] = 100

        async with self.plc.subscribe(
            "%R100",
            interval=0.01,
            deadband=10,
        ) as subscription:

            await self.next_batch(
                subscription
            )

            first_count = (
                subscription.diagnostics.samples
            )

            self.plc.values["%R100"] = 105

            await self.wait_for_samples(
                subscription,
                first_count + 1,
            )

            self.assertEqual(
                subscription.diagnostics
                .pending_results,
                0,
            )

            snapshot = (
                subscription.snapshot()[0]
            )

            self.assertEqual(
                snapshot.latest.value,
                105,
            )

            self.assertEqual(
                snapshot.last_good.value,
                105,
            )

    async def test_initial_failure_has_no_last_good(self):
        self.plc.status = Status(
            StatusCode.NOT_CONNECTED
        )

        async with self.plc.subscribe(
            "%R100",
            interval=10,
        ) as subscription:

            await self.next_batch(
                subscription
            )

            snapshot = (
                subscription.snapshot()[0]
            )

            self.assertFalse(
                snapshot.latest.ok
            )

            self.assertIsNone(
                snapshot.last_good
            )

            self.assertIsNone(
                snapshot.last_good_age
            )

    async def test_shared_cache_reference_counting(self):
        first = self.plc.subscribe(
            "%R100",
            "%R100",
            interval=10,
        )

        second = self.plc.subscribe(
            "%R100",
            interval=10,
        )

        await first.start()
        await second.start()

        await self.next_batch(first)
        await self.next_batch(second)

        self.assertEqual(
            self.plc.polling_diagnostics
            .cached_definitions,
            1,
        )

        self.assertEqual(
            len(first.snapshot()),
            2,
        )

        await first.close()

        self.assertEqual(
            self.plc.polling_diagnostics
            .cached_definitions,
            1,
        )

        self.assertTrue(
            second.snapshot()[0].latest.ok
        )

        await second.close()

        self.assertEqual(
            self.plc.polling_diagnostics
            .cached_definitions,
            0,
        )

    async def test_inactive_snapshot_rejected(self):
        subscription = self.plc.subscribe(
            "%R100"
        )

        with self.assertRaises(
            ConfigurationError
        ):
            subscription.snapshot()

        await subscription.close()

        with self.assertRaises(
            DriverClosed
        ):
            subscription.snapshot()

    async def test_distinct_types_have_distinct_cache_entries(self):
        first = self.plc.subscribe(
            TagSpec("%R100", "WORD"),
            interval=10,
        )

        second = self.plc.subscribe(
            TagSpec("%R100", "INT"),
            interval=10,
        )

        await first.start()
        await second.start()

        await self.next_batch(first)
        await self.next_batch(second)

        self.assertEqual(
            self.plc.polling_diagnostics
            .cached_definitions,
            2,
        )

        self.assertEqual(
            first.snapshot()[0].latest.type,
            "WORD",
        )

        self.assertEqual(
            second.snapshot()[0].latest.type,
            "INT",
        )

    async def test_new_subscription_can_inspect_existing_cache(self):
        first = self.plc.subscribe(
            "%R100",
            interval=10,
        )

        await first.start()
        await self.next_batch(first)

        second = self.plc.subscribe(
            "%R100",
            interval=10,
        )

        await second.start()

        snapshot = second.snapshot()[0]

        self.assertEqual(
            snapshot.latest.value,
            0,
        )

        # Cache inspection does not replace the
        # subscription's required initial read.
        self.assertEqual(
            second.diagnostics.samples,
            0,
        )

        await self.next_batch(second)

        self.assertEqual(
            second.diagnostics.samples,
            1,
        )

    async def test_array_element_budget(self):
        subscription = self.plc.subscribe(
            "%R1{65536}",
            delivery="fifo",
            capacity=32,
        )

        with self.assertRaisesRegex(
            QueueFullError,
            "value element budget",
        ):
            await subscription.start()

        diagnostics = (
            self.plc.polling_diagnostics
        )

        self.assertEqual(
            diagnostics.active_subscriptions,
            0,
        )

        self.assertEqual(
            diagnostics.cached_definitions,
            0,
        )

    async def test_polling_failure_diagnostics(self):
        self.plc.status = Status(
            StatusCode.TIMEOUT
        )

        async with self.plc.subscribe(
            "%R100",
            "%R101",
            interval=10,
        ) as subscription:

            await self.next_batch(
                subscription
            )

            diagnostics = (
                self.plc.polling_diagnostics
            )

            self.assertIsInstance(
                diagnostics,
                PollingDiagnostics,
            )

            self.assertEqual(
                diagnostics.acquisitions_started,
                1,
            )

            self.assertEqual(
                diagnostics.acquisitions_completed,
                1,
            )

            self.assertEqual(
                diagnostics.acquisitions_with_errors,
                1,
            )

            self.assertEqual(
                diagnostics.logical_results,
                2,
            )

            self.assertEqual(
                diagnostics.failed_results,
                2,
            )

    async def test_cancelled_acquisition_diagnostics(self):
        self.plc.block = asyncio.Event()

        subscription = self.plc.subscribe(
            "%R100"
        )

        await subscription.start()

        await asyncio.wait_for(
            self.plc.entered.wait(),
            1,
        )

        await self.plc.close()

        diagnostics = (
            self.plc.polling_diagnostics
        )

        self.assertTrue(
            diagnostics.closed
        )

        self.assertEqual(
            diagnostics.acquisitions_cancelled,
            1,
        )

        self.assertEqual(
            diagnostics.cached_definitions,
            0,
        )

        self.assertEqual(
            diagnostics.reserved_value_elements,
            0,
        )


class WireCacheTests(
    unittest.IsolatedAsyncioTestCase
):

    async def test_shared_acquisition_statistics_and_labels(self):
        peer = await ScriptedPeer().start()

        self.addAsyncCleanup(peer.close)

        catalog = TagCatalog([
            CatalogEntry(
                "LevelA",
                TagSpec("%R100", "WORD"),
            ),
            CatalogEntry(
                "LevelB",
                TagSpec("%R100", "WORD"),
            ),
        ])

        plc = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            catalog=catalog,
        )

        self.addAsyncCleanup(plc.close)

        first = plc.subscribe(
            "LevelA",
            interval=10,
        )

        second = plc.subscribe(
            "levelb",
            interval=10,
        )

        await first.start()
        await second.start()

        await asyncio.wait_for(
            first.get(),
            2,
        )

        await asyncio.wait_for(
            second.get(),
            2,
        )

        a = first.snapshot()[0]
        b = second.snapshot()[0]

        self.assertEqual(
            a.latest.tag,
            "LevelA",
        )

        self.assertEqual(
            b.latest.tag,
            "levelb",
        )

        self.assertEqual(
            a.latest.value,
            100,
        )

        self.assertEqual(
            a.latest.value,
            b.latest.value,
        )

        diagnostics = plc.polling_diagnostics

        self.assertEqual(
            diagnostics.cached_definitions,
            1,
        )

        self.assertEqual(
            diagnostics.shared_acquisitions,
            1,
        )

        self.assertEqual(
            diagnostics.planned_transfers,
            1,
        )

        self.assertEqual(
            diagnostics.planned_transfers_saved,
            1,
        )

        self.assertEqual(
            diagnostics.logical_results,
            2,
        )

        self.assertEqual(
            len(peer.requests),
            1,
        )


if __name__ == "__main__":
    unittest.main()