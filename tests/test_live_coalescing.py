"""Live read grouping and caller-lifecycle tests."""

import asyncio
import unittest

from gecomm import (
    AsyncSrtpDriver,
    ConfigurationError,
    SrtpDriver,
    StatusCode,
)

from test_session import ScriptedPeer
from test_write_lifecycle import WritePeer
from test_read_isolation import request_range


class LiveCoalescingTests(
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
        settings = {"coalesce_reads": True}
        settings.update(options)

        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **settings,
        )

        self.addAsyncCleanup(driver.close)

        return driver

    @staticmethod
    def ranges(peer):
        return [
            request_range(request)
            for _, request in peer.requests
        ]

    async def test_identical_plans_share_acquisition(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            "%R100", "%R101"
        )

        batches = await asyncio.gather(
            *(
                driver.execute(plan)
                for _ in range(4)
            )
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 2)],
        )

        for batch in batches:
            self.assertEqual(
                [r.value for r in batch],
                [100, 101],
            )

        self.assertEqual(
            len({id(b[0]) for b in batches}),
            4,
        )

    async def test_adjacent_independent_scalar_reads(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await asyncio.gather(
            driver.read("%R100"),
            driver.read("%R101"),
            driver.read("%R102"),
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 101, 102],
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 3)],
        )

    async def test_default_remains_disabled(self):
        peer = await self.peer()

        driver = self.driver(
            peer,
            coalesce_reads=False,
        )

        await asyncio.gather(
            driver.read("%R100"),
            driver.read("%R101"),
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 1), (101, 1)],
        )

    async def test_unoptimized_read_seals_group(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await asyncio.gather(
            driver.read("%R100"),
            driver.read(
                "%R101",
                optimize=False,
            ),
            driver.read("%R102"),
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 101, 102],
        )

        self.assertEqual(
            self.ranges(peer),
            [
                (100, 1),
                (101, 1),
                (102, 1),
            ],
        )

    async def test_write_seals_group(self):
        peer = await self.peer(
            peer_type=WritePeer
        )

        driver = self.driver(
            peer,
            allow_write=True,
        )

        before, written, after = await asyncio.gather(
            driver.read("%R100"),
            driver.write("%R100", 999),
            driver.read("%R100"),
        )

        self.assertEqual(
            before.value, 100
        )

        self.assertTrue(written)

        self.assertEqual(
            after.value, 999
        )

        self.assertEqual(
            [r[42] for _, r in peer.requests],
            [4, 7, 4],
        )

    async def test_incompatible_policies_do_not_group(self):
        peer = await self.peer()
        driver = self.driver(peer)

        results = await asyncio.gather(
            driver.read("%R100"),
            driver.read(
                "%R102",
                merge_gap_bytes=2,
            ),
        )

        self.assertEqual(
            [r.value for r in results],
            [100, 102],
        )

        self.assertEqual(
            len(peer.requests), 2
        )

    async def test_original_callers_count_against_capacity(self):
        peer = await self.peer()

        driver = self.driver(
            peer,
            max_pending=2,
        )

        a, b, c = await asyncio.gather(
            driver.read("%R100"),
            driver.read("%R101"),
            driver.read("%R102"),
        )

        self.assertEqual(
            [a.value, b.value],
            [100, 101],
        )

        self.assertEqual(
            c.status.code,
            StatusCode.QUEUE_FULL,
        )

        self.assertEqual(
            self.ranges(peer),
            [(100, 2)],
        )

        self.assertEqual(
            driver._session.logical_pending,
            0,
        )

    async def test_independent_deadlines(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()
            await release.wait()
            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        plan = driver.compile_read(
            "%R100", "%R101"
        )

        short = asyncio.create_task(
            driver.execute(
                plan,
                timeout=0.15,
            )
        )

        long = asyncio.create_task(
            driver.execute(
                plan,
                timeout=2,
            )
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            expired = await short

            self.assertEqual(
                [r.status.code for r in expired],
                [StatusCode.DEADLINE_EXCEEDED] * 2,
            )

            self.assertFalse(long.done())

            release.set()

            results = await long

            self.assertEqual(
                [r.value for r in results],
                [100, 101],
            )

            self.assertEqual(
                len(peer.requests), 1
            )

        finally:
            release.set()

            await asyncio.gather(
                short, long,
                return_exceptions=True,
            )

    async def test_cancel_one_active_group_caller(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()
            await release.wait()
            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        first = asyncio.create_task(
            driver.read("%R100")
        )

        second = asyncio.create_task(
            driver.read("%R101")
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            first.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await first

            self.assertFalse(second.done())

            release.set()

            result = await second

            self.assertEqual(
                result.value, 101
            )

            self.assertEqual(
                self.ranges(peer),
                [(100, 2)],
            )

        finally:
            release.set()

            await asyncio.gather(
                first, second,
                return_exceptions=True,
            )

    async def test_cancel_queued_caller_removes_requirements(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request_range(request) == (1, 1):
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        blocker = asyncio.create_task(
            driver.read(
                "%R1",
                optimize=False,
            )
        )

        tasks = [blocker]

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            first = asyncio.create_task(
                driver.read("%R100")
            )

            second = asyncio.create_task(
                driver.read("%R101")
            )

            tasks.extend((first, second))

            await asyncio.sleep(0)

            first.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await first

            self.assertEqual(
                driver._session.logical_pending,
                2,
            )

            release.set()

            result = await second

            self.assertEqual(
                result.value, 101
            )

            self.assertEqual(
                self.ranges(peer),
                [(1, 1), (101, 1)],
            )

        finally:
            release.set()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

    async def test_arrival_after_acquisition_does_not_join(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()
            await release.wait()
            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        first = asyncio.create_task(
            driver.read("%R100")
        )

        tasks = [first]

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            second = asyncio.create_task(
                driver.read("%R100")
            )

            tasks.append(second)

            await asyncio.sleep(0)

            release.set()

            results = await asyncio.gather(
                *tasks
            )

            self.assertEqual(
                [r.value for r in results],
                [100, 100],
            )

            self.assertEqual(
                self.ranges(peer),
                [(100, 1), (100, 1)],
            )

        finally:
            release.set()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

    async def test_close_settles_group_callers(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()
            await release.wait()
            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        tasks = [
            asyncio.create_task(
                driver.read(f"%R{i}")
            )
            for i in (100, 101)
        ]

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            tasks.append(
                asyncio.create_task(
                    driver.read("%R200")
                )
            )

            await asyncio.sleep(0)

            await asyncio.wait_for(
                driver.close(), 2
            )

            results = await asyncio.gather(
                *tasks
            )

            self.assertEqual(
                [r.status.code for r in results],
                [StatusCode.CLOSED] * 3,
            )

            self.assertEqual(
                len(peer.requests), 1
            )

            self.assertEqual(
                driver._session.logical_pending,
                0,
            )

        finally:
            release.set()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

    async def test_sync_runtime_supports_grouping(self):
        peer = await self.peer()

        driver = SrtpDriver(
            "127.0.0.1",
            peer.port,
            coalesce_reads=True,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            driver.close,
        )

        plan = driver.compile_read(
            "%R100", "%R101"
        )

        batches = await asyncio.gather(
            *(
                asyncio.to_thread(
                    driver.execute, plan
                )
                for _ in range(8)
            )
        )

        for batch in batches:
            self.assertEqual(
                [r.value for r in batch],
                [100, 101],
            )

        # Thread arrival timing is nondeterministic.
        # Do not require a particular grouping count.
        self.assertGreaterEqual(
            len(peer.requests), 1
        )

        self.assertLessEqual(
            len(peer.requests), 8
        )

    async def test_abandoned_queued_groups_recover_capacity(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request_range(request) == (1, 1):
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, max_pending=3
        )

        blocker = asyncio.create_task(
            driver.read("%R1", optimize=False)
        )

        tasks = [blocker]

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            # Repeatedly fill the remaining capacity
            # with groups that never reach the wire.
            for _ in range(25):
                group = [
                    asyncio.create_task(
                        driver.read(f"%R{i}")
                    )
                    for i in (100, 101)
                ]

                tasks.extend(group)

                await asyncio.sleep(0)

                self.assertEqual(
                    driver._session.logical_pending,
                    3,
                )

                for task in group:
                    task.cancel()

                outcomes = await asyncio.gather(
                    *group,
                    return_exceptions=True,
                )

                self.assertTrue(
                    all(
                        isinstance(
                            outcome,
                            asyncio.CancelledError,
                        )
                        for outcome in outcomes
                    )
                )

                self.assertEqual(
                    driver._session.logical_pending,
                    1,
                )

            final = asyncio.create_task(
                driver.read("%R200")
            )

            tasks.append(final)

            await asyncio.sleep(0)

            release.set()

            result = await final

            self.assertEqual(result.value, 200)

            self.assertEqual(
                self.ranges(peer),
                [(1, 1), (200, 1)],
            )

        finally:
            release.set()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(
            driver._session.logical_pending, 0
        )

    async def test_abandon_active_group_before_write(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request[42] == 4:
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

        plan = driver.compile_read(
            "%R100", "%R101"
        )

        reads = [
            asyncio.create_task(
                driver.execute(plan)
            )
            for _ in range(2)
        ]

        tasks = list(reads)

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            for task in reads:
                task.cancel()

            cancelled = await asyncio.gather(
                *reads,
                return_exceptions=True,
            )

            self.assertTrue(
                all(
                    isinstance(
                        error,
                        asyncio.CancelledError,
                    )
                    for error in cancelled
                )
            )

            write = asyncio.create_task(
                driver.write("%R100", 999)
            )

            tasks.append(write)

            await asyncio.sleep(0)

            # The session actor must still own the
            # abandoned physical read transaction.
            self.assertEqual(
                [r[42] for _, r in peer.requests],
                [4],
            )

            release.set()

            result = await write

            self.assertTrue(result)

            self.assertEqual(
                [r[42] for _, r in peer.requests],
                [4, 7],
            )

            fresh = await driver.read("%R100")

            self.assertEqual(fresh.value, 999)

        finally:
            release.set()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(
            driver._session.logical_pending, 0
        )

    async def test_queued_expired_caller_does_not_acquire(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            if request_range(request) == (1, 1):
                received.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        blocker = asyncio.create_task(
            driver.read("%R1", optimize=False)
        )

        tasks = [blocker]

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            short = asyncio.create_task(
                driver.read(
                    "%R100",
                    timeout=0.05,
                )
            )

            long = asyncio.create_task(
                driver.read(
                    "%R101",
                    timeout=2,
                )
            )

            tasks.extend((short, long))

            expired = await short

            self.assertEqual(
                expired.status.code,
                StatusCode.DEADLINE_EXCEEDED,
            )

            self.assertFalse(long.done())

            release.set()

            result = await long

            self.assertEqual(result.value, 101)

            self.assertEqual(
                self.ranges(peer),
                [(1, 1), (101, 1)],
            )

        finally:
            release.set()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

    async def test_group_caller_limit_creates_next_group(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read("%R100")

        results = await asyncio.gather(
            *(
                driver.execute(plan)
                for _ in range(33)
            )
        )

        self.assertEqual(len(results), 33)

        self.assertTrue(
            all(
                result.ok and result.value == 100
                for result in results
            )
        )

        # A group permits at most 32 callers.
        self.assertEqual(
            self.ranges(peer),
            [(100, 1), (100, 1)],
        )

        self.assertEqual(
            driver._session.logical_pending, 0
        )

    async def test_group_request_limit_creates_next_group(self):
        peer = await self.peer()
        driver = self.driver(peer)

        plan = driver.compile_read(
            *(("%R100",) * 2049)
        )

        first, second = await asyncio.gather(
            driver.execute(plan),
            driver.execute(plan),
        )

        self.assertEqual(len(first), 2049)
        self.assertEqual(len(second), 2049)

        self.assertTrue(all(first))
        self.assertTrue(all(second))

        # Two plans together exceed the 4096
        # logical-request group limit.
        self.assertEqual(
            self.ranges(peer),
            [(100, 1), (100, 1)],
        )

    async def test_close_drains_abandoned_group_tasks(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()
            await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        tasks = [
            asyncio.create_task(
                driver.read(f"%R{i}")
            )
            for i in (100, 101)
        ]

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            for task in tasks:
                task.cancel()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

            await asyncio.wait_for(
                driver.close(), 2
            )

            gate = driver._session._logical_gate

            self.assertEqual(gate.pending, 0)

            self.assertFalse(
                gate._coalescer._groups
            )

            self.assertFalse(
                gate._coalescer._tasks
            )

            self.assertEqual(
                len(peer.requests), 1
            )

        finally:
            release.set()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

    async def test_sync_runtime_close_drains_read_groups(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(connection, request, reply):
            received.set()
            await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = SrtpDriver(
            "127.0.0.1",
            peer.port,
            coalesce_reads=True,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            driver.close,
        )

        tasks = [
            asyncio.create_task(
                asyncio.to_thread(
                    driver.read,
                    f"%R{i}",
                )
            )
            for i in (100, 101)
        ]

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            await asyncio.wait_for(
                asyncio.to_thread(driver.close),
                3,
            )

            results = await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

            # A thread that races with close may
            # fail before logical admission.
            # An admitted caller returns CLOSED.
            for result in results:
                if isinstance(result, Exception):
                    from gecomm import DriverClosed

                    self.assertIsInstance(
                        result, DriverClosed
                    )

                else:
                    self.assertEqual(
                        result.status.code,
                        StatusCode.CLOSED,
                    )

            gate = driver._session._logical_gate

            self.assertEqual(gate.pending, 0)

            self.assertFalse(
                gate._coalescer._groups
            )

            self.assertFalse(
                gate._coalescer._tasks
            )

        finally:
            release.set()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )
    async def test_invalid_configuration(self):
        for driver_type in (
            AsyncSrtpDriver,
            SrtpDriver,
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                driver_type(
                    "127.0.0.1",
                    coalesce_reads=1,
                )


if __name__ == "__main__":
    unittest.main()