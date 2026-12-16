"""Synchronous subscription and runtime integration."""

import asyncio
import unittest

from gecomm import (
    CatalogEntry,
    CommunicationRuntime,
    ConcurrencyError,
    ConfigurationError,
    DriverClosed,
    RequestTimeout,
    SrtpDriver,
    SubscriptionOptions,
    SyncSubscription,
    TagCatalog,
    TagSpec,
)

from test_session import ScriptedPeer


def next_or_none(subscription):
    # StopIteration cannot propagate through an
    # asyncio Future used by asyncio.to_thread().
    try:
        return subscription.get()

    except StopIteration:
        return None


class SyncSubscriptionTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await ScriptedPeer(
            behavior=behavior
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

    def driver(self, peer, **options):
        plc = SrtpDriver(
            "127.0.0.1",
            peer.port,
            **options,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            plc.close,
        )

        return plc

    async def call(self, function, *args, **kwargs):
        return await asyncio.wait_for(
            asyncio.to_thread(
                function,
                *args,
                **kwargs,
            ),
            3.0,
        )

    async def subscribe(self, plc, *tags, **options):
        subscription = await self.call(
            plc.subscribe,
            *tags,
            **options,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            subscription.close,
        )

        return subscription

    async def test_inactive_subscription_creation(self):
        peer = await self.peer()
        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
        )

        self.assertIsInstance(
            subscription,
            SyncSubscription,
        )

        self.assertEqual(
            peer.connections,
            0,
        )

        self.assertEqual(
            plc.subscription_count,
            0,
        )

        self.assertFalse(
            subscription.closed
        )

        with self.assertRaises(
            ConfigurationError
        ):
            await self.call(
                subscription.get,
                timeout=0.1,
            )

    async def test_sync_context_and_iteration(self):
        peer = await self.peer()
        plc = self.driver(peer)

        def consume():
            with plc.subscribe(
                "%R100",
                "%R101",
                interval=10,
            ) as subscription:

                results = next(
                    subscription
                )

                values = tuple(
                    result.value
                    for result in results
                )

            return (
                values,
                subscription.closed,
            )

        values, closed = await self.call(
            consume
        )

        self.assertEqual(
            values,
            (100, 101),
        )

        self.assertTrue(closed)

        self.assertEqual(
            plc.subscription_count,
            0,
        )

        self.assertEqual(
            len(peer.requests),
            1,
        )

    async def test_symbolic_requests_and_snapshot(self):
        peer = await self.peer()

        catalog = TagCatalog([
            CatalogEntry(
                "Level",
                TagSpec("%R100", "INT"),
            ),
        ])

        plc = self.driver(
            peer,
            catalog=catalog,
        )

        subscription = await self.subscribe(
            plc,
            "level",
            interval=10,
        )

        await self.call(
            subscription.start
        )

        results = await self.call(
            subscription.get,
            timeout=2,
        )

        self.assertEqual(
            results[0].tag,
            "level",
        )

        self.assertEqual(
            results[0].value,
            100,
        )

        snapshot = (
            await self.call(
                subscription.snapshot
            )
        )[0]

        self.assertTrue(
            snapshot.is_fresh(2)
        )

        self.assertEqual(
            snapshot.latest,
            results[0],
        )

        self.assertEqual(
            len(peer.requests),
            1,
        )

    async def test_get_timeout_preserves_subscription(self):
        peer = await self.peer()
        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
            interval=10,
        )

        await self.call(
            subscription.start
        )

        await self.call(
            subscription.get,
            timeout=2,
        )

        with self.assertRaises(
            RequestTimeout
        ):
            await self.call(
                subscription.get,
                timeout=0.02,
            )

        self.assertFalse(
            subscription.closed
        )

        self.assertEqual(
            plc.subscription_count,
            1,
        )

    async def test_blocking_wait_leaves_admission_available(self):
        peer = await self.peer()

        runtime = self.runtime(
            max_pending=1
        )

        plc = self.driver(
            peer,
            runtime=runtime,
        )

        subscription = await self.subscribe(
            plc,
            "%R100",
            interval=10,
        )

        await self.call(
            subscription.start
        )

        await self.call(
            subscription.get,
            timeout=2,
        )

        waiter = asyncio.create_task(
            asyncio.to_thread(
                next_or_none,
                subscription,
            )
        )

        try:
            async def wait_for_consumer():
                while not (
                    subscription
                    ._consumer_lock.locked()
                ):
                    await asyncio.sleep(0.001)

            await asyncio.wait_for(
                wait_for_consumer(),
                1,
            )

            self.assertEqual(
                runtime.pending,
                0,
            )

            result = await self.call(
                plc.read,
                "%R500",
            )

            self.assertEqual(
                result.value,
                500,
            )

            self.assertFalse(
                waiter.done()
            )

        finally:
            await self.call(
                subscription.close
            )

            self.assertIsNone(
                await asyncio.wait_for(
                    waiter,
                    2,
                )
            )

    async def test_concurrent_consumer_rejected(self):
        peer = await self.peer()
        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
            interval=10,
        )

        await self.call(
            subscription.start
        )

        await self.call(
            subscription.get,
            timeout=2,
        )

        waiter = asyncio.create_task(
            asyncio.to_thread(
                next_or_none,
                subscription,
            )
        )

        try:
            async def wait_for_consumer():
                while not (
                    subscription
                    ._consumer_lock.locked()
                ):
                    await asyncio.sleep(0.001)

            await asyncio.wait_for(
                wait_for_consumer(),
                1,
            )

            with self.assertRaises(
                ConcurrencyError
            ):
                await self.call(
                    subscription.get,
                    timeout=0.1,
                )

        finally:
            await self.call(
                subscription.close
            )

            self.assertIsNone(
                await asyncio.wait_for(
                    waiter,
                    2,
                )
            )

    async def test_driver_close_wakes_consumer(self):
        peer = await self.peer()
        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
            interval=10,
        )

        await self.call(
            subscription.start
        )

        await self.call(
            subscription.get,
            timeout=2,
        )

        waiter = asyncio.create_task(
            asyncio.to_thread(
                next_or_none,
                subscription,
            )
        )

        await self.call(plc.close)

        self.assertIsNone(
            await asyncio.wait_for(
                waiter,
                2,
            )
        )

        self.assertTrue(
            subscription.closed
        )

    async def test_shared_runtime_close_wakes_all_consumers(self):
        peer = await self.peer()
        runtime = self.runtime()

        first_driver = self.driver(
            peer,
            runtime=runtime,
        )

        second_driver = self.driver(
            peer,
            runtime=runtime,
        )

        first = await self.subscribe(
            first_driver,
            "%R100",
            interval=10,
        )

        second = await self.subscribe(
            second_driver,
            "%R200",
            interval=10,
        )

        for subscription in (
            first,
            second,
        ):
            await self.call(
                subscription.start
            )

            await self.call(
                subscription.get,
                timeout=2,
            )

        waiters = [
            asyncio.create_task(
                asyncio.to_thread(
                    next_or_none,
                    subscription,
                )
            )
            for subscription in (
                first,
                second,
            )
        ]

        await self.call(
            runtime.close
        )

        self.assertEqual(
            await asyncio.wait_for(
                asyncio.gather(*waiters),
                2,
            ),
            [None, None],
        )

        self.assertTrue(runtime.closed)

        self.assertEqual(
            runtime.session_count,
            0,
        )

    async def test_closing_one_driver_preserves_shared_runtime(self):
        peer = await self.peer()
        runtime = self.runtime()

        first = self.driver(
            peer,
            runtime=runtime,
        )

        second = self.driver(
            peer,
            runtime=runtime,
        )

        subscription = await self.subscribe(
            second,
            "%R200",
            interval=0.02,
            changes_only=False,
        )

        await self.call(
            subscription.start
        )

        await self.call(
            subscription.get,
            timeout=2,
        )

        await self.call(first.close)

        self.assertFalse(runtime.closed)

        self.assertFalse(
            subscription.closed
        )

        updates = await self.call(
            subscription.get,
            timeout=2,
        )

        self.assertEqual(
            updates[0].value,
            200,
        )

        self.assertEqual(
            runtime.session_count,
            1,
        )

    async def test_driver_close_during_active_acquisition(self):
        entered = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            entered.set()

            await asyncio.Event().wait()

            return reply

        peer = await self.peer(
            behavior
        )

        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
        )

        await self.call(
            subscription.start
        )

        await asyncio.wait_for(
            entered.wait(),
            2,
        )

        waiter = asyncio.create_task(
            asyncio.to_thread(
                next_or_none,
                subscription,
            )
        )

        await self.call(
            plc.close
        )

        self.assertIsNone(
            await asyncio.wait_for(
                waiter,
                2,
            )
        )

        self.assertTrue(
            subscription.closed
        )

    async def test_diagnostics_and_close_release_cache(self):
        peer = await self.peer()
        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
            "%R101",
            interval=10,
        )

        await self.call(
            subscription.start
        )

        await self.call(
            subscription.get,
            timeout=2,
        )

        diagnostics = (
            subscription.diagnostics
        )

        self.assertEqual(
            diagnostics.delivered_results,
            2,
        )

        polling = plc.polling_diagnostics

        self.assertEqual(
            polling.active_subscriptions,
            1,
        )

        self.assertEqual(
            polling.cached_definitions,
            2,
        )

        await self.call(
            subscription.close
        )

        polling = plc.polling_diagnostics

        self.assertEqual(
            polling.active_subscriptions,
            0,
        )

        self.assertEqual(
            polling.cached_definitions,
            0,
        )

        self.assertTrue(
            subscription.diagnostics.closed
        )

    async def test_invalid_requests_rejected(self):
        peer = await self.peer()
        plc = self.driver(peer)

        for requests, options in (
            ((), {}),
            (("not_a_tag",), {}),
            (("%R100",), {"interval": 0}),
            (("%R100",), {"options": object()}),
            (
                ("%R100",),
                {
                    "options": SubscriptionOptions(),
                    "interval": 1,
                },
            ),
        ):
            with self.subTest(
                requests=requests,
                options=options,
            ):
                with self.assertRaises(
                    ConfigurationError
                ):
                    await self.call(
                        plc.subscribe,
                        *requests,
                        **options,
                    )

        self.assertEqual(
            peer.connections,
            0,
        )

        self.assertEqual(
            plc.subscription_count,
            0,
        )

    async def test_invalid_get_timeouts(self):
        peer = await self.peer()
        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
        )

        for timeout in (
            0,
            -1,
            True,
            float("inf"),
            float("nan"),
        ):
            with self.subTest(
                timeout=timeout
            ):
                with self.assertRaises(
                    ConfigurationError
                ):
                    await self.call(
                        subscription.get,
                        timeout=timeout,
                    )

    async def test_subscription_cannot_restart_after_close(self):
        peer = await self.peer()
        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
        )

        await self.call(
            subscription.close
        )

        with self.assertRaises(
            DriverClosed
        ):
            await self.call(
                subscription.start
            )

        self.assertIsNone(
            await self.call(
                next_or_none,
                subscription,
            )
        )

    async def test_subscription_rejected_after_driver_close(self):
        peer = await self.peer()
        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
        )

        await self.call(
            plc.close
        )

        with self.assertRaises(
            DriverClosed
        ):
            await self.call(
                plc.subscribe,
                "%R101",
            )

        with self.assertRaises(
            DriverClosed
        ):
            await self.call(
                subscription.start
            )

        await self.call(
            subscription.close
        )

        self.assertTrue(
            subscription.closed
        )

    async def test_polling_and_explicit_read_share_connection(self):
        peer = await self.peer()
        plc = self.driver(peer)

        subscription = await self.subscribe(
            plc,
            "%R100",
            interval=10,
        )

        await self.call(
            subscription.start
        )

        first = await self.call(
            subscription.get,
            timeout=2,
        )

        second = await self.call(
            plc.read,
            "%R200",
        )

        self.assertEqual(
            first[0].value,
            100,
        )

        self.assertEqual(
            second.value,
            200,
        )

        self.assertEqual(
            peer.connections,
            1,
        )

        self.assertEqual(
            len(peer.requests),
            2,
        )


if __name__ == "__main__":
    unittest.main()