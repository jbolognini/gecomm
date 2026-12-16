"""Shared polling and loopback SRTP integration."""

import asyncio
import unittest

from gecomm import (
    AsyncSrtpDriver,
    CatalogEntry,
    TagCatalog,
    TagSpec,
)

from test_session import ScriptedPeer
from test_subscription_manager import TestDriver


class SharedSubscriptionTests(
    unittest.IsolatedAsyncioTestCase
):

    async def next_batch(self, subscription):
        return await asyncio.wait_for(
            subscription.get(),
            2.0,
        )

    async def peer(self, behavior=None):
        peer = await ScriptedPeer(
            behavior=behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def driver(self, peer, **options):
        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **options,
        )

        self.addAsyncCleanup(driver.close)

        return driver

    async def test_overlapping_reads_share_wire_transaction(self):
        peer = await self.peer()
        plc = self.driver(peer)

        first = plc.subscribe(
            "%R100{10}",
            interval=10.0,
        )

        second = plc.subscribe(
            "%R105{10}",
            interval=10.0,
        )

        await first.start()
        await second.start()

        a = await self.next_batch(first)
        b = await self.next_batch(second)

        self.assertEqual(
            a[0].value,
            tuple(range(100, 110)),
        )

        self.assertEqual(
            b[0].value,
            tuple(range(105, 115)),
        )

        self.assertEqual(
            len(peer.requests),
            1,
        )

        request = peer.requests[0][1]

        self.assertEqual(
            int.from_bytes(
                request[44:46],
                "little",
            ),
            99,
        )

        self.assertEqual(
            int.from_bytes(
                request[46:48],
                "little",
            ),
            15,
        )

        self.assertEqual(
            peer.connections,
            1,
        )

    async def test_identical_symbolic_aliases_share_acquisition(self):
        peer = await self.peer()

        catalog = TagCatalog([
            CatalogEntry(
                "LevelA",
                TagSpec("%R100", "INT"),
            ),
            CatalogEntry(
                "LevelB",
                TagSpec("%R100", "INT"),
            ),
        ])

        plc = self.driver(
            peer,
            catalog=catalog,
        )

        first = plc.subscribe(
            "levela",
            interval=10.0,
        )

        second = plc.subscribe(
            "LevelB",
            interval=10.0,
        )

        await first.start()
        await second.start()

        a = (await self.next_batch(first))[0]
        b = (await self.next_batch(second))[0]

        self.assertEqual(
            (a.tag, a.value),
            ("levela", 100),
        )

        self.assertEqual(
            (b.tag, b.value),
            ("LevelB", 100),
        )

        self.assertEqual(
            len(peer.requests),
            1,
        )

    async def test_duplicate_logical_positions_preserved(self):
        peer = await self.peer()
        plc = self.driver(peer)

        first = plc.subscribe(
            "%R100",
            "%R100",
            interval=10.0,
        )

        second = plc.subscribe(
            "%R100",
            interval=10.0,
        )

        await first.start()
        await second.start()

        a = await self.next_batch(first)
        b = await self.next_batch(second)

        self.assertEqual(
            [result.value for result in a],
            [100, 100],
        )

        self.assertEqual(
            [result.value for result in b],
            [100],
        )

        self.assertEqual(
            len(peer.requests),
            1,
        )

    async def test_independent_delivery_policies_share_plan(self):
        plc = TestDriver()

        self.addAsyncCleanup(plc.close)

        first = plc.subscribe(
            "%R100",
            interval=0.01,
            changes_only=True,
        )

        second = plc.subscribe(
            "%R100",
            interval=0.01,
            changes_only=False,
            delivery="fifo",
            capacity=8,
        )

        await first.start()
        await second.start()

        await self.next_batch(first)
        await self.next_batch(second)

        for _ in range(3):
            await self.next_batch(second)

        self.assertEqual(
            first.diagnostics.pending_results,
            0,
        )

        self.assertGreaterEqual(
            first.diagnostics.filtered_results,
            3,
        )

        self.assertEqual(
            len(plc.acquisitions),
            second.diagnostics.samples,
        )

        self.assertTrue(
            all(
                plan is plc.acquisitions[0]
                for plan in plc.acquisitions
            )
        )

    async def test_different_polling_intervals(self):
        plc = TestDriver()

        self.addAsyncCleanup(plc.close)

        fast = plc.subscribe(
            "%R100",
            interval=0.005,
            changes_only=False,
        )

        slow = plc.subscribe(
            "%R101",
            interval=10.0,
            changes_only=False,
        )

        await fast.start()
        await slow.start()

        await self.next_batch(slow)

        for _ in range(5):
            await self.next_batch(fast)

        self.assertEqual(
            slow.diagnostics.samples,
            1,
        )

        self.assertGreaterEqual(
            fast.diagnostics.samples,
            5,
        )

        self.assertEqual(
            plc.acquisitions[0].request_count,
            2,
        )

        self.assertTrue(
            all(
                plan is fast.plan
                for plan in plc.acquisitions[1:]
            )
        )

    async def test_different_planning_policies_do_not_merge(self):
        plc = TestDriver()

        self.addAsyncCleanup(plc.close)

        first = plc.subscribe(
            "%R100",
            interval=10.0,
            merge_gap_bytes=0,
        )

        second = plc.subscribe(
            "%R101",
            interval=10.0,
            merge_gap_bytes=2,
        )

        await first.start()
        await second.start()

        await self.next_batch(first)
        await self.next_batch(second)

        self.assertEqual(
            len(plc.acquisitions),
            2,
        )

        self.assertIs(
            plc.acquisitions[0],
            first.plan,
        )

        self.assertIs(
            plc.acquisitions[1],
            second.plan,
        )

    async def test_unsubscribe_does_not_cancel_shared_read(self):
        plc = TestDriver()

        self.addAsyncCleanup(plc.close)

        plc.block = asyncio.Event()

        first = plc.subscribe(
            "%R100",
            interval=10.0,
        )

        second = plc.subscribe(
            "%R101",
            interval=10.0,
        )

        await first.start()
        await second.start()

        await asyncio.wait_for(
            plc.entered.wait(),
            1.0,
        )

        await first.close()

        self.assertFalse(
            plc.cancelled.is_set()
        )

        plc.block.set()

        result = (
            await self.next_batch(second)
        )[0]

        self.assertEqual(
            result.tag,
            "%R101",
        )

        self.assertTrue(first.closed)
        self.assertFalse(second.closed)

        self.assertEqual(
            plc.subscription_count,
            1,
        )

    async def test_last_subscriber_cancels_shared_read(self):
        plc = TestDriver()

        self.addAsyncCleanup(plc.close)

        plc.block = asyncio.Event()

        first = plc.subscribe("%R100")
        second = plc.subscribe("%R101")

        await first.start()
        await second.start()

        await asyncio.wait_for(
            plc.entered.wait(),
            1.0,
        )

        await first.close()
        await second.close()

        self.assertTrue(
            plc.cancelled.is_set()
        )

        self.assertEqual(
            plc.subscription_count,
            0,
        )

        # The scheduler remains usable after
        # cancellation of its previous acquisition.
        plc.block.set()

        third = plc.subscribe("%R102")

        await third.start()

        result = (
            await self.next_batch(third)
        )[0]

        self.assertEqual(
            result.tag,
            "%R102",
        )

    async def test_dynamic_registration_reuses_current_membership(self):
        plc = TestDriver()

        self.addAsyncCleanup(plc.close)

        first = plc.subscribe(
            "%R100",
            interval=60.0,
            changes_only=False,
        )

        second = plc.subscribe(
            "%R101",
            interval=60.0,
            changes_only=False,
        )

        await first.start()
        await second.start()

        await self.next_batch(first)
        await self.next_batch(second)

        self.assertEqual(
            plc.acquisitions[0].request_count,
            2,
        )

        await second.close()

        # Explicitly make the remaining member due. A 10 ms interval
        # permits another shared acquisition before close on slower
        # event loops, so the next delivered batch need not be new.
        first._due = asyncio.get_running_loop().time()
        plc._subscriptions._wake.set()
        await self.next_batch(first)

        self.assertIs(
            plc.acquisitions[-1],
            first.plan,
        )

        self.assertEqual(
            plc.subscription_count,
            1,
        )

    async def test_shared_acquisition_respects_payload_limit(self):
        peer = await self.peer()

        plc = self.driver(
            peer,
            max_payload=8,
        )

        first = plc.subscribe(
            "%R100{8}",
            interval=10.0,
        )

        second = plc.subscribe(
            "%R100{8}",
            interval=10.0,
        )

        await first.start()
        await second.start()

        a = await self.next_batch(first)
        b = await self.next_batch(second)

        expected = tuple(
            range(100, 108)
        )

        self.assertEqual(
            a[0].value,
            expected,
        )

        self.assertEqual(
            b[0].value,
            expected,
        )

        self.assertEqual(
            len(peer.requests),
            2,
        )

    async def test_subscription_reconnects_after_wire_failure(self):
        attempts = 0

        async def behavior(
            connection,
            request,
            reply,
        ):
            nonlocal attempts

            attempts += 1

            if attempts == 1:
                return None

            return reply

        peer = await self.peer(behavior)

        plc = self.driver(
            peer,
            read_retries=0,
            reconnect_min=0.01,
            reconnect_max=0.02,
        )

        async with plc.subscribe(
            "%R100",
            interval=0.02,
            delivery="fifo",
            capacity=8,
        ) as subscription:

            failed = (
                await self.next_batch(
                    subscription
                )
            )[0]

            self.assertFalse(failed.ok)

            self.assertIsNone(
                failed.value
            )

            recovered = (
                await self.next_batch(
                    subscription
                )
            )[0]

            self.assertTrue(
                recovered.ok
            )

            self.assertEqual(
                recovered.value,
                100,
            )

            self.assertGreaterEqual(
                peer.connections,
                2,
            )

    async def test_driver_close_settles_shared_acquisition(self):
        entered = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            entered.set()

            await asyncio.Event().wait()

            return reply

        peer = await self.peer(behavior)
        plc = self.driver(peer)

        first = plc.subscribe("%R100")
        second = plc.subscribe("%R101")

        await first.start()
        await second.start()

        await asyncio.wait_for(
            entered.wait(),
            1.0,
        )

        await asyncio.wait_for(
            plc.close(),
            2.0,
        )

        self.assertTrue(first.closed)
        self.assertTrue(second.closed)

        self.assertEqual(
            plc.subscription_count,
            0,
        )

    async def test_explicit_reads_share_existing_connection(self):
        peer = await self.peer()
        plc = self.driver(peer)

        async with plc.subscribe(
            "%R100",
            interval=10.0,
        ) as subscription:

            batch = await self.next_batch(
                subscription
            )

            result = await plc.read(
                "%R500"
            )

            self.assertEqual(
                batch[0].value,
                100,
            )

            self.assertEqual(
                result.value,
                500,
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
