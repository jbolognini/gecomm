"""Write lifecycle integration with managed polling."""

import asyncio
import unittest

from gecomm import (
    AsyncSrtpDriver,
    StatusCode,
    WriteOutcome,
)

from test_write_lifecycle import WritePeer


class PollingWriteTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await WritePeer(
            behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def driver(self, peer, **options):
        settings = {
            "allow_write": True,
            "max_payload": 6,
            "reconnect_min": 0.001,
            "reconnect_max": 0.01,
        }

        settings.update(options)

        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **settings,
        )

        self.addAsyncCleanup(driver.close)

        return driver

    @staticmethod
    def address(request):
        return (
            int.from_bytes(
                request[44:46],
                "little",
            )
            + 1
        )

    def transfers(self, peer):
        return [
            (
                request[42],
                self.address(request),
            )
            for _, request in peer.requests
        ]

    async def wait_pending(
        self,
        plc,
        count,
    ):
        async def wait():
            while (
                plc._session.logical_pending
                < count
            ):
                await asyncio.sleep(0)

        await asyncio.wait_for(
            wait(),
            1.0,
        )

    async def next_batch(
        self,
        subscription,
    ):
        return await asyncio.wait_for(
            subscription.get(),
            2.0,
        )

    async def settle(self, tasks):
        for task in tasks:
            if not task.done():
                task.cancel()

        if tasks:
            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

    async def test_verified_write_interrupts_polling(self):
        poll_entered = asyncio.Event()
        poll_release = asyncio.Event()

        write_entered = asyncio.Event()
        write_release = asyncio.Event()

        verify_entered = asyncio.Event()
        verify_release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            service = request[42]
            address = self.address(request)

            if service == 4 and address == 100:
                poll_entered.set()
                await poll_release.wait()

            elif service == 7:
                write_entered.set()
                await write_release.wait()

            elif service == 4 and address == 104:
                count = int.from_bytes(
                    request[46:48],
                    "little",
                )

                if count == 1:
                    verify_entered.set()
                    await verify_release.wait()

            return reply

        peer = await self.peer(behavior)
        plc = self.driver(peer)

        subscription = plc.subscribe(
            "%R100{9}",
            interval=10,
        )

        tasks = []

        await subscription.start()

        try:
            await asyncio.wait_for(
                poll_entered.wait(),
                2,
            )

            write = asyncio.create_task(
                plc.write(
                    "%R104",
                    321,
                    verify=True,
                )
            )

            tasks.append(write)

            await self.wait_pending(
                plc,
                2,
            )

            self.assertEqual(
                self.transfers(peer),
                [(4, 100)],
            )

            poll_release.set()

            await asyncio.wait_for(
                write_entered.wait(),
                2,
            )

            # The write is now in flight.
            # No polling block may interrupt it.
            self.assertEqual(
                self.transfers(peer),
                [
                    (4, 100),
                    (7, 104),
                ],
            )

            self.assertFalse(write.done())

            self.assertEqual(
                subscription.diagnostics.samples,
                0,
            )

            write_release.set()

            await asyncio.wait_for(
                verify_entered.wait(),
                2,
            )

            # The write has been acknowledged,
            # but verification is not complete.
            self.assertEqual(
                self.transfers(peer),
                [
                    (4, 100),
                    (7, 104),
                    (4, 104),
                ],
            )

            self.assertFalse(write.done())

            self.assertEqual(
                subscription.diagnostics.samples,
                0,
            )

            verify_release.set()

            result = await asyncio.wait_for(
                write,
                2,
            )

            self.assertTrue(result.ok)

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.VERIFIED,
            )

            updates = await self.next_batch(
                subscription
            )

            self.assertEqual(
                updates[0].value,
                (
                    100, 101, 102,
                    103, 321, 105,
                    106, 107, 108,
                ),
            )

            self.assertEqual(
                self.transfers(peer),
                [
                    (4, 100),
                    (7, 104),
                    (4, 104),
                    (4, 103),
                    (4, 106),
                ],
            )

            self.assertEqual(
                len(peer.writes),
                1,
            )

            self.assertEqual(
                peer.connections,
                1,
            )

        finally:
            poll_release.set()
            write_release.set()
            verify_release.set()

            await self.settle(tasks)
            await subscription.close()

    async def test_foreground_read_write_barrier_with_polling(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            if (
                request[42] == 4
                and self.address(request) == 100
            ):
                entered.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)

        plc = self.driver(
            peer,
            coalesce_reads=True,
        )

        subscription = plc.subscribe(
            "%R100{9}",
            interval=10,
        )

        tasks = []

        await subscription.start()

        try:
            await asyncio.wait_for(
                entered.wait(),
                2,
            )

            before = asyncio.create_task(
                plc.read("%R104")
            )

            tasks.append(before)

            await self.wait_pending(
                plc,
                2,
            )

            write = asyncio.create_task(
                plc.write(
                    "%R104",
                    456,
                )
            )

            tasks.append(write)

            await self.wait_pending(
                plc,
                3,
            )

            after = asyncio.create_task(
                plc.read("%R104")
            )

            tasks.append(after)

            await self.wait_pending(
                plc,
                4,
            )

            self.assertEqual(
                len(peer.requests),
                1,
            )

            release.set()

            a, b, c = await asyncio.wait_for(
                asyncio.gather(
                    before,
                    write,
                    after,
                ),
                2,
            )

            self.assertEqual(
                a.value,
                104,
            )

            self.assertEqual(
                b.write_outcome,
                WriteOutcome.CONFIRMED,
            )

            self.assertEqual(
                c.value,
                456,
            )

            updates = await self.next_batch(
                subscription
            )

            self.assertEqual(
                updates[0].value[4],
                456,
            )

            self.assertEqual(
                self.transfers(peer),
                [
                    (4, 100),
                    (4, 104),
                    (7, 104),
                    (4, 104),
                    (4, 103),
                    (4, 106),
                ],
            )

        finally:
            release.set()

            await self.settle(tasks)
            await subscription.close()

    async def test_uncertain_write_is_not_replayed_during_polling(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            if (
                request[42] == 4
                and self.address(request) == 100
            ):
                entered.set()
                await release.wait()

            if request[42] == 7:
                # WritePeer has applied the value.
                # Drop the acknowledgment and close
                # the connection.
                return None

            return reply

        peer = await self.peer(behavior)

        plc = self.driver(
            peer,
            read_retries=2,
        )

        subscription = plc.subscribe(
            "%R100{9}",
            interval=10,
        )

        tasks = []

        await subscription.start()

        try:
            await asyncio.wait_for(
                entered.wait(),
                2,
            )

            write = asyncio.create_task(
                plc.write(
                    "%R104",
                    789,
                    verify=True,
                )
            )

            tasks.append(write)

            await self.wait_pending(
                plc,
                2,
            )

            release.set()

            result = await asyncio.wait_for(
                write,
                2,
            )

            self.assertFalse(result.ok)

            self.assertIsNone(
                result.value
            )

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.UNCERTAIN,
            )

            self.assertEqual(
                result.status.code,
                StatusCode.UNCERTAIN_WRITE,
            )

            updates = await self.next_batch(
                subscription
            )

            self.assertTrue(
                updates[0].ok
            )

            self.assertEqual(
                updates[0].value[4],
                789,
            )

            self.assertEqual(
                len(peer.writes),
                1,
            )

            self.assertEqual(
                self.transfers(peer),
                [
                    (4, 100),
                    (7, 104),
                    (4, 103),
                    (4, 106),
                ],
            )

            self.assertGreaterEqual(
                peer.connections,
                2,
            )

            # Subsequent successful polling
            # does not alter the write outcome.
            self.assertEqual(
                result.write_outcome,
                WriteOutcome.UNCERTAIN,
            )

        finally:
            release.set()

            await self.settle(tasks)
            await subscription.close()

    async def test_write_expiration_behind_polling_block(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            if (
                request[42] == 4
                and self.address(request) == 100
            ):
                entered.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)
        plc = self.driver(peer)

        subscription = plc.subscribe(
            "%R100{9}",
            interval=10,
        )

        tasks = []

        await subscription.start()

        try:
            await asyncio.wait_for(
                entered.wait(),
                2,
            )

            write = asyncio.create_task(
                plc.write(
                    "%R104",
                    321,
                    timeout=0.05,
                )
            )

            tasks.append(write)

            result = await asyncio.wait_for(
                write,
                1,
            )

            self.assertFalse(result.ok)

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.NOT_ATTEMPTED,
            )

            self.assertEqual(
                result.status.code,
                StatusCode.DEADLINE_EXCEEDED,
            )

            self.assertEqual(
                peer.writes,
                [],
            )

            self.assertEqual(
                self.transfers(peer),
                [(4, 100)],
            )

            release.set()

            updates = await self.next_batch(
                subscription
            )

            self.assertEqual(
                updates[0].value,
                tuple(range(100, 109)),
            )

            self.assertEqual(
                peer.writes,
                [],
            )

            self.assertEqual(
                self.transfers(peer),
                [
                    (4, 100),
                    (4, 103),
                    (4, 106),
                ],
            )

            self.assertEqual(
                plc._session.logical_pending,
                0,
            )

        finally:
            release.set()

            await self.settle(tasks)
            await subscription.close()

    async def test_cancelled_queued_write_never_transmitted(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            if (
                request[42] == 4
                and self.address(request) == 100
            ):
                entered.set()
                await release.wait()

            return reply

        peer = await self.peer(behavior)
        plc = self.driver(peer)

        subscription = plc.subscribe(
            "%R100{9}",
            interval=10,
        )

        tasks = []

        await subscription.start()

        try:
            await asyncio.wait_for(
                entered.wait(),
                2,
            )

            write = asyncio.create_task(
                plc.write(
                    "%R104",
                    321,
                )
            )

            tasks.append(write)

            await self.wait_pending(
                plc,
                2,
            )

            write.cancel()

            with self.assertRaises(
                asyncio.CancelledError
            ):
                await write

            self.assertEqual(
                peer.writes,
                [],
            )

            release.set()

            updates = await self.next_batch(
                subscription
            )

            self.assertEqual(
                updates[0].value,
                tuple(range(100, 109)),
            )

            self.assertEqual(
                peer.writes,
                [],
            )

            self.assertEqual(
                plc._session.logical_pending,
                0,
            )

        finally:
            release.set()

            await self.settle(tasks)
            await subscription.close()


if __name__ == "__main__":
    unittest.main()