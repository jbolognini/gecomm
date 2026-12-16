import unittest

from dataclasses import FrozenInstanceError
from datetime import datetime, timezone

from gecomm import (
    ConnectionFailed,
    ConcurrencyError,
    DriverClosed,
    GecommError,
    OperationCancelled,
    PLCServiceError,
    Quality,
    QueueFullError,
    RequestTimeout,
    Result,
    Status,
    StatusCode,
    TransportError,
    WriteOutcome,
)


class ResultTests(unittest.TestCase):

    def test_successful_false_and_zero(self):
        for value in (False, 0, 0.0):
            result = Result(
                "%R1", value=value
            )

            self.assertTrue(result)
            self.assertEqual(result.value, value)
            self.assertIsNone(result.error)
            self.assertEqual(
                result.quality, Quality.GOOD
            )

    def test_successful_array(self):
        result = Result(
            "%R1{3}", value=(1, 2, 3)
        )

        self.assertTrue(result)
        self.assertEqual(
            result.value, (1, 2, 3)
        )

    def test_array_snapshot(self):
        values = [1, 2, 3]

        result = Result("%R1", value=values)

        values[0] = 999

        self.assertEqual(
            result.value, (1, 2, 3)
        )

    def test_failed_read(self):
        result = Result(
            "%R1",
            status=Status(
                StatusCode.TIMEOUT,
                "Request timed out",
            ),
        )

        self.assertFalse(result)
        self.assertIsNone(result.value)
        self.assertEqual(
            result.error, "Request timed out"
        )
        self.assertEqual(
            result.quality, Quality.BAD
        )

    def test_failed_read_rejects_stale_value(self):
        with self.assertRaises(ValueError):
            Result(
                "%R1",
                value=123,
                status=Status(StatusCode.TIMEOUT),
            )

    def test_successful_read_requires_value(self):
        with self.assertRaises(ValueError):
            Result("%R1")

    def test_plc_status_preserved(self):
        result = Result(
            "%R1",
            status=Status(
                StatusCode.PLC_ERROR,
                "Rejected",
                major=1,
                minor=7,
            ),
        )

        self.assertEqual(result.status.major, 1)
        self.assertEqual(result.status.minor, 7)
        self.assertFalse(result)

    def test_confirmed_write(self):
        result = Result(
            "%R1",
            value=123,
            write_outcome=WriteOutcome.CONFIRMED,
        )

        self.assertTrue(result)

    def test_verified_write(self):
        result = Result(
            "%R1",
            value=123,
            write_outcome=WriteOutcome.VERIFIED,
        )

        self.assertTrue(result)

    def test_uncertain_write(self):
        result = Result(
            "%R1",
            status=Status(
                StatusCode.UNCERTAIN_WRITE
            ),
            write_outcome=WriteOutcome.UNCERTAIN,
        )

        self.assertFalse(result)
        self.assertEqual(
            result.quality, Quality.UNCERTAIN
        )

    def test_uncertain_status_requires_outcome(self):
        with self.assertRaises(ValueError):
            Result(
                "%R1",
                status=Status(
                    StatusCode.UNCERTAIN_WRITE
                ),
            )

    def test_rejected_write(self):
        result = Result(
            "%R1",
            status=Status(StatusCode.PLC_ERROR),
            write_outcome=WriteOutcome.REJECTED,
        )

        self.assertFalse(result)

    def test_write_not_attempted(self):
        for code in (
            StatusCode.WRITE_DISABLED,
            StatusCode.QUEUE_FULL,
            StatusCode.CANCELLED,
            StatusCode.DEADLINE_EXCEEDED,
            StatusCode.CLOSED,
        ):
            result = Result(
                "%R1",
                status=Status(code),
                write_outcome=WriteOutcome.NOT_ATTEMPTED,
            )

            self.assertFalse(result)

    def test_acknowledged_but_unverified(self):
        result = Result(
            "%R1",
            status=Status(
                StatusCode.VERIFICATION_FAILED
            ),
            write_outcome=WriteOutcome.CONFIRMED,
        )

        self.assertFalse(result)
        self.assertEqual(
            result.quality, Quality.UNCERTAIN
        )
        self.assertEqual(
            result.write_outcome,
            WriteOutcome.CONFIRMED,
        )

    def test_partial_write(self):
        result = Result(
            "%R1{1000}",
            status=Status(
                StatusCode.PARTIAL_TRANSFER
            ),
            write_outcome=WriteOutcome.PARTIAL,
        )

        self.assertFalse(result)

    def test_contradictory_success(self):
        for outcome in (
            WriteOutcome.NOT_ATTEMPTED,
            WriteOutcome.REJECTED,
            WriteOutcome.UNCERTAIN,
            WriteOutcome.PARTIAL,
        ):
            with self.subTest(outcome=outcome):
                with self.assertRaises(ValueError):
                    Result(
                        "%R1",
                        value=1,
                        write_outcome=outcome,
                    )

    def test_contradictory_failure(self):
        for outcome in (
            WriteOutcome.VERIFIED,
            WriteOutcome.UNCERTAIN,
            WriteOutcome.PARTIAL,
            WriteOutcome.CONFIRMED,
        ):
            with self.subTest(outcome=outcome):
                with self.assertRaises(ValueError):
                    Result(
                        "%R1",
                        status=Status(
                            StatusCode.TIMEOUT
                        ),
                        write_outcome=outcome,
                    )

    def test_status_fallback_message(self):
        status = Status(StatusCode.TIMEOUT)

        self.assertEqual(
            status.error, "timeout"
        )

    def test_status_enum_conversion(self):
        self.assertIs(
            Status("timeout").code,
            StatusCode.TIMEOUT,
        )

    def test_timestamp_and_duration(self):
        timestamp = datetime.now(timezone.utc)

        result = Result(
            "%R1",
            value=10,
            timestamp=timestamp,
            duration=0.005,
        )

        self.assertEqual(
            result.timestamp, timestamp
        )
        self.assertEqual(
            result.duration, 0.005
        )

    def test_invalid_timestamp(self):
        with self.assertRaises(ValueError):
            Result(
                "%R1",
                value=10,
                timestamp=datetime(2026, 1, 1),
            )

    def test_invalid_duration(self):
        for value in (
            -1, True, float("nan"),
            float("inf"), "1"
        ):
            with self.assertRaises(ValueError):
                Result(
                    "%R1",
                    value=1,
                    duration=value,
                )

    def test_immutable_result(self):
        result = Result("%R1", value=1)

        with self.assertRaises(FrozenInstanceError):
            result.value = 2

    def test_immutable_status(self):
        status = Status()

        with self.assertRaises(FrozenInstanceError):
            status.message = "changed"

    def test_exception_hierarchy(self):
        self.assertTrue(
            issubclass(
                ConnectionFailed, TransportError
            )
        )

        for error in (
            RequestTimeout,
            QueueFullError,
            OperationCancelled,
            DriverClosed,
            ConcurrencyError,
        ):
            self.assertTrue(
                issubclass(error, GecommError)
            )

    def test_plc_service_error(self):
        error = PLCServiceError(1, 7)

        self.assertEqual(error.major, 1)
        self.assertEqual(error.minor, 7)
        self.assertIn("0x01", str(error))
        self.assertIn("0x07", str(error))


if __name__ == "__main__":
    unittest.main()