"""Deterministic tests of subscription delivery policy."""

import asyncio
import unittest

from datetime import datetime, timezone

from gecomm import (
    ConfigurationError,
    ConcurrencyError,
    DriverClosed,
    Result,
    Status,
    StatusCode,
    SubscriptionOptions,
    WriteOutcome,
)

from gecomm.subscription import (
    SubscriptionBuffer,
)


def sample(value, tag="Value"):
    return Result(
        tag=tag,
        value=value,
        address="%R100",
        type="REAL",
        timestamp=datetime.now(
            timezone.utc
        ),
    )


def bad(
    code=StatusCode.TIMEOUT,
    message="Acquisition failed",
):
    return Result(
        tag="Value",
        address="%R100",
        type="REAL",
        status=Status(
            code,
            message,
        ),
    )


def fifo(capacity=2, **kwargs):
    return SubscriptionOptions(
        delivery="fifo",
        capacity=capacity,
        **kwargs,
    )


class SubscriptionOptionsTests(
    unittest.TestCase
):

    def test_defaults(self):
        options = SubscriptionOptions()

        self.assertEqual(
            options.delivery,
            "latest",
        )

        self.assertEqual(
            options.interval,
            1.0,
        )

        self.assertTrue(
            options.changes_only
        )

    def test_invalid_intervals(self):
        for value in (
            0, -1, True, "1",
            float("nan"),
            float("inf"),
        ):
            with self.subTest(value=value):
                with self.assertRaises(
                    ConfigurationError
                ):
                    SubscriptionOptions(
                        interval=value
                    )

    def test_invalid_deadbands(self):
        for value in (
            -1, True, "0",
            float("nan"),
            float("inf"),
        ):
            with self.subTest(value=value):
                with self.assertRaises(
                    ConfigurationError
                ):
                    SubscriptionOptions(
                        deadband=value
                    )

    def test_invalid_delivery_options(self):
        for options in (
            {"delivery": "unknown"},
            {"overflow": "unknown"},
            {"capacity": 2},
            {"capacity": 0},
            {"capacity": True},
            {"delivery": "fifo", "capacity": 4097},
            {"overflow": "drop_newest"},
            {"changes_only": 1},
        ):
            with self.subTest(options=options):
                with self.assertRaises(
                    ConfigurationError
                ):
                    SubscriptionOptions(
                        **options
                    )


class SubscriptionDeliveryTests(
    unittest.IsolatedAsyncioTestCase
):

    async def test_initial_values_including_zero(self):
        buffer = SubscriptionBuffer(2)

        buffer.publish([
            sample(0),
            sample(False),
        ])

        updates = await buffer.get()

        self.assertEqual(
            [r.value for r in updates],
            [0, False],
        )

    async def test_unchanged_values_filtered(self):
        buffer = SubscriptionBuffer(1)

        buffer.publish([sample(5)])
        await buffer.get()

        self.assertEqual(
            buffer.publish([sample(5)]),
            0,
        )

        self.assertEqual(
            buffer.diagnostics.filtered_results,
            1,
        )

    async def test_every_sample_mode(self):
        buffer = SubscriptionBuffer(
            1,
            SubscriptionOptions(
                changes_only=False
            ),
        )

        buffer.publish([sample(5)])
        await buffer.get()

        self.assertEqual(
            buffer.publish([sample(5)]),
            1,
        )

        self.assertEqual(
            (await buffer.get())[0].value,
            5,
        )

    async def test_deadband_uses_accepted_baseline(self):
        buffer = SubscriptionBuffer(
            1,
            SubscriptionOptions(
                deadband=1.0
            ),
        )

        buffer.publish([sample(10.0)])
        await buffer.get()

        for value in (
            10.25, 10.5, 10.75, 11.0,
        ):
            self.assertEqual(
                buffer.publish([sample(value)]),
                0,
            )

        self.assertEqual(
            buffer.publish([sample(11.25)]),
            1,
        )

        self.assertEqual(
            (await buffer.get())[0].value,
            11.25,
        )

    async def test_boolean_bypasses_deadband(self):
        buffer = SubscriptionBuffer(
            1,
            SubscriptionOptions(
                deadband=100
            ),
        )

        buffer.publish([sample(False)])
        await buffer.get()

        buffer.publish([sample(True)])

        self.assertIs(
            (await buffer.get())[0].value,
            True,
        )

    async def test_array_deadband(self):
        buffer = SubscriptionBuffer(
            1,
            SubscriptionOptions(
                deadband=1
            ),
        )

        buffer.publish([
            sample((10, 20, 30))
        ])

        await buffer.get()

        self.assertEqual(
            buffer.publish([
                sample((11, 20, 29))
            ]),
            0,
        )

        buffer.publish([
            sample((11, 22, 29))
        ])

        self.assertEqual(
            (await buffer.get())[0].value,
            (11, 22, 29),
        )

    async def test_nan_and_infinity(self):
        buffer = SubscriptionBuffer(
            1,
            SubscriptionOptions(
                deadband=100
            ),
        )

        buffer.publish([
            sample(float("nan"))
        ])

        await buffer.get()

        self.assertEqual(
            buffer.publish([
                sample(float("nan"))
            ]),
            0,
        )

        self.assertEqual(
            buffer.publish([
                sample(float("inf"))
            ]),
            1,
        )

        await buffer.get()

        self.assertEqual(
            buffer.publish([
                sample(float("inf"))
            ]),
            0,
        )

        self.assertEqual(
            buffer.publish([sample(1.0)]),
            1,
        )

    async def test_quality_loss_and_recovery(self):
        buffer = SubscriptionBuffer(
            1,
            SubscriptionOptions(
                deadband=100
            ),
        )

        buffer.publish([sample(5)])
        await buffer.get()

        buffer.publish([bad()])

        result = (await buffer.get())[0]

        self.assertFalse(result.ok)
        self.assertIsNone(result.value)

        self.assertEqual(
            buffer.publish([bad()]),
            0,
        )

        buffer.publish([sample(5)])

        self.assertTrue(
            (await buffer.get())[0].ok
        )

    async def test_initial_failed_acquisition(self):
        buffer = SubscriptionBuffer(1)

        buffer.publish([bad()])

        self.assertFalse(
            (await buffer.get())[0].ok
        )

    async def test_distinct_error_status_delivered(self):
        buffer = SubscriptionBuffer(1)

        buffer.publish([bad()])
        await buffer.get()

        self.assertEqual(
            buffer.publish([
                bad(
                    message="Different wording"
                )
            ]),
            0,
        )

        buffer.publish([
            bad(StatusCode.PROTOCOL_ERROR)
        ])

        self.assertEqual(
            (await buffer.get())[0].status.code,
            StatusCode.PROTOCOL_ERROR,
        )

    async def test_latest_preserves_other_pending_tags(self):
        buffer = SubscriptionBuffer(2)

        buffer.publish([
            sample(1, "A"),
            sample(10, "B"),
        ])

        buffer.publish([
            sample(2, "A"),
            sample(10, "B"),
        ])

        buffer.publish([
            sample(2, "A"),
            sample(11, "B"),
        ])

        self.assertEqual(
            [
                (r.tag, r.value)
                for r in await buffer.get()
            ],
            [
                ("A", 2),
                ("B", 11),
            ],
        )

        self.assertEqual(
            buffer.diagnostics.consolidated_results,
            2,
        )

    async def test_duplicate_labels_preserved(self):
        buffer = SubscriptionBuffer(2)

        buffer.publish([
            sample(1),
            sample(2),
        ])

        self.assertEqual(
            [r.value for r in await buffer.get()],
            [1, 2],
        )

    async def test_latest_slow_consumer_bounded(self):
        buffer = SubscriptionBuffer(1)

        for index in range(1000):
            buffer.publish([
                sample(index)
            ])

        diagnostics = buffer.diagnostics

        self.assertEqual(
            diagnostics.pending_batches,
            1,
        )

        self.assertEqual(
            diagnostics.pending_results,
            1,
        )

        self.assertEqual(
            diagnostics.consolidated_results,
            999,
        )

        self.assertEqual(
            (await buffer.get())[0].value,
            999,
        )

    async def test_fifo_order(self):
        buffer = SubscriptionBuffer(
            1,
            fifo(capacity=3),
        )

        for index in range(3):
            buffer.publish([
                sample(index)
            ])

        for index in range(3):
            self.assertEqual(
                (await buffer.get())[0].value,
                index,
            )

    async def test_fifo_drop_oldest(self):
        buffer = SubscriptionBuffer(
            1,
            fifo(capacity=2),
        )

        for index in range(3):
            buffer.publish([
                sample(index)
            ])

        self.assertEqual(
            buffer.diagnostics.dropped_batches,
            1,
        )

        self.assertEqual(
            (await buffer.get())[0].value,
            1,
        )

        self.assertEqual(
            (await buffer.get())[0].value,
            2,
        )

    async def test_fifo_drop_newest(self):
        buffer = SubscriptionBuffer(
            1,
            fifo(
                capacity=1,
                overflow="drop_newest",
            ),
        )

        buffer.publish([sample(1)])

        self.assertEqual(
            buffer.publish([sample(2)]),
            0,
        )

        self.assertEqual(
            (await buffer.get())[0].value,
            1,
        )

        # Dropping the new change does not
        # advance its accepted baseline.
        self.assertEqual(
            buffer.publish([sample(2)]),
            1,
        )

        self.assertEqual(
            (await buffer.get())[0].value,
            2,
        )

    async def test_pending_consumer_wakes(self):
        buffer = SubscriptionBuffer(1)

        consumer = asyncio.create_task(
            buffer.get()
        )

        await asyncio.sleep(0)

        self.assertFalse(consumer.done())

        buffer.publish([sample(7)])

        results = await asyncio.wait_for(
            consumer,
            1.0,
        )

        self.assertEqual(
            results[0].value,
            7,
        )

    async def test_second_consumer_rejected(self):
        buffer = SubscriptionBuffer(1)

        consumer = asyncio.create_task(
            buffer.get()
        )

        await asyncio.sleep(0)

        try:
            with self.assertRaises(
                ConcurrencyError
            ):
                await buffer.get()

        finally:
            buffer.close()

            with self.assertRaises(
                StopAsyncIteration
            ):
                await consumer

    async def test_consumer_cancellation(self):
        buffer = SubscriptionBuffer(1)

        consumer = asyncio.create_task(
            buffer.get()
        )

        await asyncio.sleep(0)

        consumer.cancel()

        with self.assertRaises(
            asyncio.CancelledError
        ):
            await consumer

        buffer.publish([sample(8)])

        self.assertEqual(
            (await buffer.get())[0].value,
            8,
        )

    async def test_close_wakes_waiter(self):
        buffer = SubscriptionBuffer(1)

        consumer = asyncio.create_task(
            buffer.get()
        )

        await asyncio.sleep(0)

        buffer.close()

        with self.assertRaises(
            StopAsyncIteration
        ):
            await asyncio.wait_for(
                consumer,
                1.0,
            )

    async def test_close_discards_pending_results(self):
        buffer = SubscriptionBuffer(1)

        buffer.publish([sample(1)])

        buffer.close()
        buffer.close()

        diagnostics = buffer.diagnostics

        self.assertTrue(diagnostics.closed)

        self.assertEqual(
            diagnostics.pending_results,
            0,
        )

        self.assertEqual(
            diagnostics.dropped_results,
            1,
        )

        with self.assertRaises(
            DriverClosed
        ):
            buffer.publish([sample(2)])

    async def test_async_iteration(self):
        buffer = SubscriptionBuffer(1)

        buffer.publish([sample(3)])

        values = []

        async for results in buffer:
            values.extend(
                result.value
                for result in results
            )

            buffer.close()

        self.assertEqual(values, [3])

    async def test_diagnostics_accounting(self):
        buffer = SubscriptionBuffer(1)

        buffer.publish([sample(1)])
        buffer.publish([sample(1)])
        buffer.publish([sample(2)])

        await buffer.get()

        diagnostics = buffer.diagnostics

        self.assertEqual(
            diagnostics.samples,
            3,
        )

        self.assertEqual(
            diagnostics.observed_results,
            3,
        )

        self.assertEqual(
            diagnostics.filtered_results,
            1,
        )

        self.assertEqual(
            diagnostics.accepted_results,
            2,
        )

        self.assertEqual(
            diagnostics.delivered_results,
            1,
        )

        self.assertEqual(
            diagnostics.consolidated_results,
            1,
        )

    async def test_invalid_publication_rejected(self):
        buffer = SubscriptionBuffer(1)

        for results in (
            [],
            [sample(1), sample(2)],
            [None],
            [
                Result(
                    tag="Write",
                    value=1,
                    write_outcome=(
                        WriteOutcome.CONFIRMED
                    ),
                )
            ],
        ):
            with self.subTest(results=results):
                with self.assertRaises(
                    ConfigurationError
                ):
                    buffer.publish(results)

        self.assertEqual(
            buffer.diagnostics.samples,
            0,
        )


if __name__ == "__main__":
    unittest.main()