"""Bounded compiled-read failure isolation tests."""

import asyncio
import unittest

from gecomm import (
    AsyncSrtpDriver,
    ConfigurationError,
    SrtpDriver,
    StatusCode,
    TagSpec,
    compile_read,
)

from gecomm.planner import isolation_blocks

from test_session import ScriptedPeer
from test_write_lifecycle import WritePeer


# Synthetic test status only. This is not a claim
# about the meaning of a specific hardware error.
TEST_STATUS = (1, 7)


def rejection(reply, status=TEST_STATUS):
    frame = bytearray(reply[:56])

    frame[4:6] = bytes(2)

    frame[31] = 0xD1

    frame[42:44] = bytes(status)

    return bytes(frame)


def request_range(request):
    return (
        int.from_bytes(
            request[44:46], "little"
        ) + 1,
        int.from_bytes(
            request[46:48], "little"
        ),
    )


class IsolationPlanningTests(unittest.TestCase):

    def test_default_policy_disabled(self):
        plan = compile_read("%R1")

        self.assertEqual(
            plan.fallback_reads, 0
        )

        self.assertEqual(
            plan.fallback_statuses, ()
        )

    def test_policy_normalization(self):
        statuses = [
            [2, 3],
            [1, 7],
            [1, 7],
        ]

        plan = compile_read(
            "%R1",
            fallback_reads=5,
            fallback_statuses=statuses,
        )

        statuses.clear()

        self.assertEqual(
            plan.fallback_statuses,
            ((1, 7), (2, 3)),
        )

        self.assertEqual(
            plan.fallback_reads, 5
        )

    def test_invalid_policy_rejected(self):
        options = (
            {"fallback_reads": 1},
            {"fallback_statuses": [(1, 7)]},
            {
                "fallback_reads": 65,
                "fallback_statuses": [(1, 7)],
            },
            {
                "fallback_reads": True,
                "fallback_statuses": [(1, 7)],
            },
            {
                "fallback_reads": -1,
                "fallback_statuses": [(1, 7)],
            },
            {
                "fallback_reads": 1,
                "fallback_statuses": [(0, 0)],
            },
            {
                "fallback_reads": 1,
                "fallback_statuses": [(256, 1)],
            },
            {
                "fallback_reads": 1,
                "fallback_statuses": [(True, 1)],
            },
            {
                "fallback_reads": 1,
                "fallback_statuses": [(1,)],
            },
            {
                "fallback_reads": 1,
                "fallback_statuses": None,
            },
        )

        for kwargs in options:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(
                    ConfigurationError
                ):
                    compile_read(
                        "%R1", **kwargs
                    )

    def test_original_footprints_and_duplicate_mapping(self):
        plan = compile_read(
            "%R100",
            TagSpec("%R100", "INT"),
            TagSpec("%R102", "REAL"),
            merge_gap_bytes=2,
        )

        self.assertEqual(
            plan.transfer_count, 1
        )

        blocks = isolation_blocks(
            plan.blocks[0]
        )

        self.assertEqual(
            [
                (
                    b.transfer.start,
                    b.transfer.count,
                    len(b.fragments),
                )
                for b in blocks
            ],
            [
                (100, 1, 2),
                (102, 2, 1),
            ],
        )

    def test_discrete_footprints_remain_aligned(self):
        plan = compile_read(
            "%M3",
            "%M8",
            "%M10",
        )

        blocks = isolation_blocks(
            plan.blocks[0]
        )

        self.assertEqual(
            [
                (
                    b.transfer.start,
                    b.transfer.count,
                    len(b.fragments),
                )
                for b in blocks
            ],
            [
                (1, 8, 2),
                (9, 8, 1),
            ],
        )


class IsolationExecutionTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(
        self,
        behavior=None,
        peer_type=ScriptedPeer,
    ):
        peer = await peer_type(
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

    @staticmethod
    def plan(driver, *requests, budget=8, **options):
        return driver.compile_read(
            *requests,
            fallback_reads=budget,
            fallback_statuses=(TEST_STATUS,),
            **options,
        )

    @staticmethod
    def ranges(peer):
        return [
            request_range(request)
            for _, request in peer.requests
        ]

    async def test_failed_gap_merge_recovers_original_reads(self):
        async def behavior(connection, request, reply):
            if request_range(request) == (100, 3):
                return rejection(reply)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = self.plan(
            driver,
            "%R100",
            "%R102",
            merge_gap_bytes=2,
        )

        results = await driver.execute(plan)

        self.assertEqual(
            [r.value for r in results],
            [100, 102],
        )

        self.assertTrue(all(results))

        self.assertEqual(
            self.ranges(peer),
            [(100, 3), (100, 1), (102, 1)],
        )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_default_does_not_fallback(self):
        async def behavior(connection, request, reply):
            return rejection(reply)

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = driver.compile_read(
            "%R100", "%R101"
        )

        results = await driver.execute(plan)

        self.assertEqual(
            [r.status.code for r in results],
            [StatusCode.PLC_ERROR] * 2,
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_unlisted_status_does_not_fallback(self):
        async def behavior(connection, request, reply):
            return rejection(
                reply, status=(2, 9)
            )

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = self.plan(
            driver, "%R100", "%R101"
        )

        results = await driver.execute(plan)

        self.assertEqual(
            [r.status.major for r in results],
            [2, 2],
        )

        self.assertEqual(
            [r.status.minor for r in results],
            [9, 9],
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_budget_limits_total_additional_reads(self):
        async def behavior(connection, request, reply):
            if request_range(request)[1] > 1:
                return rejection(reply)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = self.plan(
            driver,
            "%R100",
            "%R101",
            "%R200",
            "%R201",
            budget=1,
        )

        results = await driver.execute(plan)

        self.assertEqual(
            results[0].value, 100
        )

        self.assertEqual(
            [r.status.code for r in results[1:]],
            [StatusCode.PLC_ERROR] * 3,
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 2), (100, 1), (200, 2)],
        )

    async def test_duplicate_footprints_share_fallback(self):
        async def behavior(connection, request, reply):
            if request_range(request)[1] > 1:
                return rejection(reply)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = self.plan(
            driver,
            "%R100",
            TagSpec("%R100", "INT"),
            "%R101",
        )

        results = await driver.execute(plan)

        self.assertEqual(
            [r.value for r in results],
            [100, 100, 101],
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 2), (100, 1), (101, 1)],
        )

    async def test_identical_footprint_is_not_repeated(self):
        async def behavior(connection, request, reply):
            return rejection(reply)

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = self.plan(
            driver,
            "%R100",
            "%R100",
        )

        results = await driver.execute(plan)

        self.assertFalse(any(results))

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_fallback_failure_is_not_recursive(self):
        async def behavior(connection, request, reply):
            start, count = request_range(request)

            if count > 1 or start == 100:
                return rejection(reply)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = self.plan(
            driver,
            "%R100",
            "%R101",
        )

        first, second = await driver.execute(plan)

        self.assertEqual(
            first.status.code,
            StatusCode.PLC_ERROR,
        )

        self.assertEqual(
            second.value, 101
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 2), (100, 1), (101, 1)],
        )

    async def test_failed_large_footprint_can_recover_subset(self):
        async def behavior(connection, request, reply):
            if request_range(request)[1] > 1:
                return rejection(reply)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = self.plan(
            driver,
            "%R100{3}",
            "%R101",
        )

        array, scalar = await driver.execute(plan)

        self.assertFalse(array)

        self.assertIsNone(array.value)

        self.assertEqual(
            scalar.value, 101
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 3), (101, 1)],
        )

    async def test_discrete_isolation_preserves_bit_mapping(self):
        async def behavior(connection, request, reply):
            if request_range(request)[1] > 1:
                return rejection(reply)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = self.plan(
            driver,
            "%M1",
            "%M3",
            "%M9",
        )

        results = await driver.execute(plan)

        # Synthetic peer exposes A5 and A6.
        self.assertEqual(
            [r.value for r in results],
            [True, True, False],
        )

        self.assertEqual(
            self.ranges(peer),
            [(1, 2), (1, 1), (2, 1)],
        )

    async def test_transport_failure_does_not_trigger_isolation(self):
        async def behavior(connection, request, reply):
            return None

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, read_retries=0
        )

        plan = self.plan(
            driver,
            "%R100",
            "%R101",
        )

        results = await driver.execute(plan)

        self.assertFalse(any(results))

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_budget_resets_each_execution(self):
        async def behavior(connection, request, reply):
            if request_range(request)[1] > 1:
                return rejection(reply)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = self.plan(
            driver,
            "%R100",
            "%R101",
            budget=2,
        )

        first = await driver.execute(plan)

        second = await driver.execute(plan)

        self.assertTrue(all(first))
        self.assertTrue(all(second))

        self.assertEqual(
            len(peer.requests), 6
        )

        self.assertEqual(
            plan.fallback_reads, 2
        )

    async def test_original_deadline_limits_fallback(self):
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request_range(request)[1] > 1:
                return rejection(reply)

            await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, read_retries=0
        )

        plan = self.plan(
            driver,
            "%R100",
            "%R101",
        )

        try:
            results = await driver.execute(
                plan, timeout=0.2
            )

            self.assertFalse(any(results))

            self.assertEqual(
                self.ranges(peer),
                [(100, 2), (100, 1)],
            )

        finally:
            release.set()

    async def test_sync_fallback_execution(self):
        async def behavior(connection, request, reply):
            if request_range(request)[1] > 1:
                return rejection(reply)

            return reply

        peer = await self.peer(behavior)

        driver = SrtpDriver(
            "127.0.0.1",
            peer.port,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            driver.close,
        )

        plan = self.plan(
            driver,
            "%R100",
            "%R101",
        )

        results = await asyncio.to_thread(
            driver.execute,
            plan,
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 101],
        )

        self.assertEqual(
            len(peer.requests), 3
        )

    async def test_fallback_retains_write_barrier(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 4:
                start, count = request_range(
                    request
                )

                if count > 1:
                    return rejection(reply)

                if start == 100:
                    received.set()

                    await release.wait()

            return reply

        peer = await self.peer(
            behavior,
            peer_type=WritePeer,
        )

        driver = self.driver(
            peer, allow_write=True
        )

        plan = self.plan(
            driver,
            "%R100",
            "%R101",
        )

        read = asyncio.create_task(
            driver.execute(plan)
        )

        write = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            write = asyncio.create_task(
                driver.write("%R101", 999)
            )

            await asyncio.sleep(0)

            self.assertEqual(
                driver._session.logical_pending,
                2,
            )

            self.assertEqual(
                [r[42] for _, r in peer.requests],
                [4, 4],
            )

            release.set()

            results, written = await asyncio.gather(
                read, write
            )

            self.assertEqual(
                [r.value for r in results],
                [100, 101],
            )

            self.assertTrue(written)

            self.assertEqual(
                [r[42] for _, r in peer.requests],
                [4, 4, 4, 7],
            )

        finally:
            release.set()

            tasks = [read]

            if write is not None:
                tasks.append(write)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )


if __name__ == "__main__":
    unittest.main()