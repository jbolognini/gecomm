"""Interaction between managed polling and foreground reads."""

import asyncio
import unittest

from gecomm import (
    AsyncSrtpDriver,
    StatusCode,
)

from test_session import ScriptedPeer


class PollingCoalescingTests(
    unittest.IsolatedAsyncioTestCase
):

    async def test_foreground_coalescing_during_polling(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            offset = int.from_bytes(
                request[44:46],
                "little",
            )

            if offset == 99:
                entered.set()
                await release.wait()

            return reply

        peer = await ScriptedPeer(
            behavior=behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        plc = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            max_payload=8,
            max_pending=2,
            coalesce_reads=True,
        )

        self.addAsyncCleanup(plc.close)

        subscription = plc.subscribe(
            "%R100{12}",
            interval=10,
        )

        await subscription.start()

        foreground = []

        try:
            await asyncio.wait_for(
                entered.wait(),
                2,
            )

            foreground.append(
                asyncio.create_task(
                    plc.read("%R500")
                )
            )

            foreground.append(
                asyncio.create_task(
                    plc.read("%R501")
                )
            )

            async def wait_for_admission():
                while (
                    plc._session.logical_pending
                    < 3
                ):
                    if any(
                        task.done()
                        for task in foreground
                    ):
                        self.fail(
                            "Foreground operation "
                            "settled before polling "
                            "block completed"
                        )

                    await asyncio.sleep(0)

            await asyncio.wait_for(
                wait_for_admission(),
                1,
            )

            self.assertEqual(
                len(peer.requests),
                1,
            )

            release.set()

            results = await asyncio.wait_for(
                asyncio.gather(*foreground),
                2,
            )

            self.assertEqual(
                [
                    (result.tag, result.value)
                    for result in results
                ],
                [
                    ("%R500", 500),
                    ("%R501", 501),
                ],
            )

            updates = await asyncio.wait_for(
                subscription.get(),
                2,
            )

            self.assertEqual(
                updates[0].value,
                tuple(range(100, 112)),
            )

            transfers = [
                (
                    int.from_bytes(
                        request[44:46],
                        "little",
                    ),
                    int.from_bytes(
                        request[46:48],
                        "little",
                    ),
                )
                for _, request in peer.requests
            ]

            self.assertEqual(
                transfers,
                [
                    (99, 4),
                    (499, 2),
                    (103, 4),
                    (107, 4),
                ],
            )

            self.assertEqual(
                peer.connections,
                1,
            )

            self.assertEqual(
                plc._session.logical_pending,
                0,
            )

        finally:
            release.set()

            for task in foreground:
                if not task.done():
                    task.cancel()

            await asyncio.gather(
                *foreground,
                return_exceptions=True,
            )

            await subscription.close()

    async def test_polling_deadline_expires_behind_foreground(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def behavior(
            connection,
            request,
            reply,
        ):
            offset = int.from_bytes(
                request[44:46],
                "little",
            )

            if offset == 499:
                entered.set()
                await release.wait()

            return reply

        peer = await ScriptedPeer(
            behavior=behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        plc = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            operation_timeout=0.1,
        )

        self.addAsyncCleanup(plc.close)

        foreground = asyncio.create_task(
            plc.read(
                "%R500",
                timeout=2.0,
            )
        )

        subscription = plc.subscribe(
            "%R100",
            interval=10,
        )

        try:
            await asyncio.wait_for(
                entered.wait(),
                1,
            )

            await subscription.start()

            updates = await asyncio.wait_for(
                subscription.get(),
                1,
            )

            result = updates[0]

            self.assertFalse(result.ok)

            self.assertIsNone(
                result.value
            )

            self.assertEqual(
                result.status.code,
                StatusCode.DEADLINE_EXCEEDED,
            )

            self.assertFalse(
                subscription.closed
            )

            # The expired background request
            # must never reach the wire.
            self.assertEqual(
                len(peer.requests),
                1,
            )

            diagnostics = (
                plc.polling_diagnostics
            )

            self.assertEqual(
                diagnostics.acquisitions_with_errors,
                1,
            )

            self.assertEqual(
                diagnostics.failed_results,
                1,
            )

            release.set()

            explicit = await asyncio.wait_for(
                foreground,
                2,
            )

            self.assertTrue(explicit.ok)

            self.assertEqual(
                explicit.value,
                500,
            )

            self.assertEqual(
                len(peer.requests),
                1,
            )

            await subscription.close()

            # Expiration must release the
            # background admission slot.
            async with plc.subscribe(
                "%R101",
                interval=10,
            ) as replacement:

                updates = await asyncio.wait_for(
                    replacement.get(),
                    1,
                )

                self.assertTrue(
                    updates[0].ok
                )

                self.assertEqual(
                    updates[0].value,
                    101,
                )

        finally:
            release.set()

            if not foreground.done():
                foreground.cancel()

            await asyncio.gather(
                foreground,
                return_exceptions=True,
            )

            await subscription.close()


if __name__ == "__main__":
    unittest.main()