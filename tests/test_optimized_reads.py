"""Default public read optimization regression tests."""

import asyncio
import unittest

from gecomm import (
    AsyncSrtpDriver,
    ConfigurationError,
    SrtpDriver,
    StatusCode,
    TagSpec,
)

from test_session import ScriptedPeer

from test_read_isolation import (
    rejection,
    request_range,
    TEST_STATUS,
)


class OptimizedReadTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await ScriptedPeer(
            behavior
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

    def sync_driver(self, peer, **options):
        driver = SrtpDriver(
            "127.0.0.1",
            peer.port,
            **options,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            driver.close,
        )

        return driver

    @staticmethod
    def ranges(peer):
        return [
            request_range(request)
            for _, request in peer.requests
        ]

    async def test_automatic_adjacent_register_merging(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            *(
                f"%R{i}"
                for i in range(100, 200)
            )
        )

        self.assertTrue(all(results))

        self.assertEqual(
            [r.value for r in results],
            list(range(100, 200)),
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 100)],
        )

    async def test_automatic_duplicate_elimination(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            "%R100",
            TagSpec("%R100", "INT"),
            "%R100",
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 100, 100],
        )

        self.assertEqual(
            [r.type for r in results],
            ["WORD", "INT", "WORD"],
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_default_discrete_merging(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            "%M1",
            "%M2",
            "%M3",
            "%M8",
        )

        self.assertEqual(
            [r.value for r in results],
            [True, False, True, True],
        )

        self.assertEqual(
            len(peer.requests), 1
        )

        self.assertTrue(all(results))

    async def test_unoptimized_preserves_request_order(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            "%R102",
            "%R100",
            "%R101",
            "%R100",
            optimize=False,
        )

        self.assertEqual(
            [r.value for r in results],
            [102, 100, 101, 100],
        )

        self.assertEqual(
            self.ranges(peer),
            [
                (102, 1),
                (100, 1),
                (101, 1),
                (100, 1),
            ],
        )

    async def test_default_preserves_gaps(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            "%R100", "%R102"
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 102],
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 1), (102, 1)],
        )

    async def test_optional_gap_merging(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            "%R100",
            "%R102",
            merge_gap_bytes=2,
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 102],
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 3)],
        )

    async def test_invalid_items_preserve_result_order(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await driver.read(
            "%R101",
            "invalid",
            "%R100",
            "%R65535{4}",
        )

        self.assertEqual(
            results[0].value, 101
        )

        self.assertEqual(
            results[2].value, 100
        )

        for index in (1, 3):
            self.assertEqual(
                results[index].status.code,
                StatusCode.INVALID_REQUEST,
            )

        self.assertEqual(
            self.ranges(peer),
            [(100, 2)],
        )

    async def test_default_merged_failure_does_not_fallback(self):
        async def behavior(connection, request, reply):
            return rejection(reply)

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        results = await driver.read(
            "%R100",
            "%R101",
        )

        self.assertEqual(
            [r.status.code for r in results],
            [StatusCode.PLC_ERROR] * 2,
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_optional_failure_isolation(self):
        async def behavior(connection, request, reply):
            if request_range(request)[1] > 1:
                return rejection(reply)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        results = await driver.read(
            "%R100",
            "%R101",
            fallback_reads=2,
            fallback_statuses=(TEST_STATUS,),
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 101],
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 2), (100, 1), (101, 1)],
        )

    async def test_sync_optimized_and_unoptimized_parity(self):
        peer = await self.peer()
        driver = self.sync_driver(peer)

        requests = (
            "%R100",
            "%R101",
            "%R102",
            "%R100",
        )

        optimized = await asyncio.to_thread(
            driver.read,
            *requests,
        )

        self.assertEqual(
            len(peer.requests), 1
        )

        unoptimized = await asyncio.to_thread(
            driver.read,
            *requests,
            optimize=False,
        )

        self.assertEqual(
            len(peer.requests), 5
        )

        def comparable(results):
            return [
                (
                    r.tag,
                    r.address,
                    r.type,
                    r.value,
                    r.status.code,
                )
                for r in results
            ]

        self.assertEqual(
            comparable(optimized),
            comparable(unoptimized),
        )

    async def test_single_request_lightweight_path(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.read(
            "%R100{4}"
        )

        self.assertEqual(
            result.value,
            (100, 101, 102, 103),
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 4)],
        )

    async def test_payload_limit_applies_to_default_reads(self):
        peer = await self.peer()

        driver = self.driver(
            peer, max_payload=4
        )

        results = await driver.read(
            "%R1",
            "%R2",
            "%R3",
            "%R4",
            "%R5",
        )

        self.assertEqual(
            [r.value for r in results],
            [1, 2, 3, 4, 5],
        )

        self.assertEqual(
            self.ranges(peer),
            [(1, 2), (3, 2), (5, 1)],
        )

    async def test_invalid_options_rejected_locally(self):
        peer = await self.peer()
        driver = self.driver(peer)

        options = (
            {"optimize": 1},
            {"optimize": None},
            {"merge_gap_bytes": True},
            {"merge_gap_bytes": -1},
            {"fallback_reads": 2},
            {"fallback_statuses": (TEST_STATUS,)},
            {
                "optimize": False,
                "merge_gap_bytes": 2,
            },
            {
                "optimize": False,
                "fallback_reads": 2,
                "fallback_statuses": (TEST_STATUS,),
            },
        )

        for kwargs in options:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(
                    ConfigurationError
                ):
                    await driver.read(
                        "%R100",
                        "%R101",
                        **kwargs,
                    )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_optimized_queue_rejection_preserves_shape(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()

            await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, max_pending=1
        )

        active = asyncio.create_task(
            driver.read("%R1")
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            results = await driver.read(
                "%R100",
                "invalid",
                "%R101",
            )

            self.assertEqual(
                [r.status.code for r in results],
                [
                    StatusCode.QUEUE_FULL,
                    StatusCode.INVALID_REQUEST,
                    StatusCode.QUEUE_FULL,
                ],
            )

            self.assertEqual(
                len(peer.requests), 1
            )

        finally:
            release.set()

            await asyncio.gather(
                active,
                return_exceptions=True,
            )


if __name__ == "__main__":
    unittest.main()