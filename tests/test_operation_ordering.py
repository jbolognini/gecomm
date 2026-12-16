"""End-to-end public logical-operation ordering."""

import asyncio
import unittest

from gecomm import (
    AsyncSrtpDriver,
    SrtpDriver,
    StatusCode,
)

from test_session import ScriptedPeer


class OrderingTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await ScriptedPeer(
            behavior
        ).start()

        self.addAsyncCleanup(
            peer.close
        )

        return peer

    def driver(self, peer, **options):
        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **options,
        )

        self.addAsyncCleanup(
            driver.close
        )

        return driver

    @staticmethod
    def addresses(peer):
        return [
            int.from_bytes(
                request[44:46],
                "little",
            ) + 1
            for _, request in peer.requests
        ]

    async def test_split_batches_do_not_interleave(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            if request[44:46] == b"\x00\x00":
                received.set()

                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, max_payload=4
        )

        first = asyncio.create_task(
            driver.read(
                "%R1{6}",
                "%R20",
            )
        )

        second = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            second = asyncio.create_task(
                driver.read("%R100{4}")
            )

            await asyncio.sleep(0)

            self.assertEqual(
                driver._session.logical_pending,
                2,
            )

            self.assertEqual(
                self.addresses(peer), [1]
            )

            release.set()

            a, b = await asyncio.gather(
                first, second
            )

            self.assertEqual(
                a[0].value,
                (1, 2, 3, 4, 5, 6),
            )

            self.assertEqual(
                a[1].value, 20
            )

            self.assertEqual(
                b.value,
                (100, 101, 102, 103),
            )

        finally:
            release.set()

            tasks = [first]

            if second is not None:
                tasks.append(second)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(
            self.addresses(peer),
            [1, 3, 5, 20, 100, 102],
        )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_logical_capacity_rejects_batch(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            received.set()

            await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, max_pending=1
        )

        first = asyncio.create_task(
            driver.read("%R1")
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            results = await driver.read(
                "%R2",
                "invalid",
                "%R3",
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
                self.addresses(peer),
                [1],
            )

        finally:
            release.set()

            await asyncio.gather(
                first,
                return_exceptions=True,
            )

        self.assertEqual(
            driver._session.logical_pending,
            0,
        )

    async def test_queued_batch_expires_without_wire_io(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            received.set()

            await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        first = asyncio.create_task(
            driver.read("%R1")
        )

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            expired = await driver.read(
                "%R2",
                "%R3",
                timeout=0.05,
            )

            self.assertEqual(
                [r.status.code for r in expired],
                [
                    StatusCode.DEADLINE_EXCEEDED,
                    StatusCode.DEADLINE_EXCEEDED,
                ],
            )

            self.assertTrue(
                all(
                    r.value is None
                    for r in expired
                )
            )

            self.assertEqual(
                driver._session.logical_pending,
                1,
            )

        finally:
            release.set()

            await asyncio.gather(
                first,
                return_exceptions=True,
            )

        result = await driver.read("%R4")

        self.assertEqual(result.value, 4)

        self.assertEqual(
            self.addresses(peer),
            [1, 4],
        )

    async def test_cancelled_batch_never_transmitted(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            received.set()

            await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        first = asyncio.create_task(
            driver.read("%R1")
        )

        second = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            second = asyncio.create_task(
                driver.read(
                    "%R2",
                    "%R3",
                )
            )

            await asyncio.sleep(0)

            self.assertEqual(
                driver._session.logical_pending,
                2,
            )

            second.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await second

            self.assertEqual(
                driver._session.logical_pending,
                1,
            )

        finally:
            release.set()

            tasks = [first]

            if second is not None:
                tasks.append(second)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        result = await driver.read("%R4")

        self.assertEqual(
            result.value, 4
        )

        self.assertEqual(
            self.addresses(peer),
            [1, 4],
        )

    async def test_active_read_cancellation_preserves_order(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            if request[44:46] == b"\x00\x00":
                received.set()

                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, max_payload=4
        )

        first = asyncio.create_task(
            driver.read("%R1{6}")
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

        finally:
            release.set()

            await asyncio.gather(
                first,
                return_exceptions=True,
            )

        result = await driver.read("%R100")

        self.assertEqual(
            result.value, 100
        )

        self.assertEqual(
            self.addresses(peer),
            [1, 100],
        )

        self.assertEqual(
            peer.initializations, 1
        )

    async def test_close_with_queued_logical_operations(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            received.set()

            await release.wait()

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        first = asyncio.create_task(
            driver.read("%R1")
        )

        second = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            second = asyncio.create_task(
                driver.read(
                    "%R2",
                    "%R3",
                )
            )

            await asyncio.sleep(0)

            self.assertEqual(
                driver._session.logical_pending,
                2,
            )

            await asyncio.wait_for(
                driver.close(), 2
            )

            active, queued = await asyncio.gather(
                first, second
            )

            self.assertEqual(
                active.status.code,
                StatusCode.CLOSED,
            )

            self.assertEqual(
                [r.status.code for r in queued],
                [
                    StatusCode.CLOSED,
                    StatusCode.CLOSED,
                ],
            )

        finally:
            release.set()

            tasks = [first]

            if second is not None:
                tasks.append(second)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(
            self.addresses(peer),
            [1],
        )

        self.assertEqual(
            driver._session.logical_pending,
            0,
        )

    async def test_sync_batches_do_not_interleave(self):
        received = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            if request[44:46] == b"\x00\x00":
                received.set()

                await release.wait()

            return reply

        peer = await self.peer(behavior)

        driver = SrtpDriver(
            "127.0.0.1",
            peer.port,
            max_payload=4,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            driver.close,
        )

        first = asyncio.create_task(
            asyncio.to_thread(
                driver.read,
                "%R1{6}",
            )
        )

        second = None

        try:
            await asyncio.wait_for(
                received.wait(), 2
            )

            second = asyncio.create_task(
                asyncio.to_thread(
                    driver.read,
                    "%R100{4}",
                )
            )

            async def wait_for_admission():
                while driver._runtime.pending < 2:
                    await asyncio.sleep(0.001)

            await asyncio.wait_for(
                wait_for_admission(), 2
            )

            release.set()

            a, b = await asyncio.gather(
                first, second
            )

            self.assertEqual(
                a.value,
                (1, 2, 3, 4, 5, 6),
            )

            self.assertEqual(
                b.value,
                (100, 101, 102, 103),
            )

        finally:
            release.set()

            tasks = [first]

            if second is not None:
                tasks.append(second)

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self.assertEqual(
            self.addresses(peer),
            [1, 3, 5, 100, 102],
        )


if __name__ == "__main__":
    unittest.main()