"""Immutable application-facing communication results."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum


class StatusCode(str, Enum):

    OK = "ok"
    INVALID_REQUEST = "invalid_request"
    INTERNAL_ERROR = "internal_error"
    UNSUPPORTED = "unsupported"

    NOT_CONNECTED = "not_connected"
    CONNECTION_FAILED = "connection_failed"
    TIMEOUT = "timeout"
    TRANSPORT_ERROR = "transport_error"
    PROTOCOL_ERROR = "protocol_error"
    PLC_ERROR = "plc_error"

    WRITE_DISABLED = "write_disabled"
    UNCERTAIN_WRITE = "uncertain_write"
    VERIFICATION_FAILED = "verification_failed"
    PARTIAL_TRANSFER = "partial_transfer"

    QUEUE_FULL = "queue_full"
    CLOSED = "closed"
    CANCELLED = "cancelled"
    DEADLINE_EXCEEDED = "deadline_exceeded"
    NOT_ATTEMPTED = "not_attempted"


class Quality(str, Enum):

    GOOD = "good"
    BAD = "bad"
    UNCERTAIN = "uncertain"


class WriteOutcome(str, Enum):

    NOT_ATTEMPTED = "not_attempted"
    CONFIRMED = "confirmed"
    VERIFIED = "verified"
    REJECTED = "rejected"
    UNCERTAIN = "uncertain"
    PARTIAL = "partial"


@dataclass(frozen=True)
class Status:
    """Structured operation status."""

    code: StatusCode = StatusCode.OK
    message: str = ""
    major: int | None = None
    minor: int | None = None

    def __post_init__(self):
        object.__setattr__(
            self, "code", StatusCode(self.code)
        )

    @property
    def ok(self) -> bool:
        return self.code == StatusCode.OK

    @property
    def error(self) -> str | None:
        if self.ok:
            return None

        return self.message or self.code.value

    @property
    def quality(self) -> Quality:
        if self.ok:
            return Quality.GOOD

        if self.code in (
            StatusCode.UNCERTAIN_WRITE,
            StatusCode.VERIFICATION_FAILED,
        ):
            return Quality.UNCERTAIN

        return Quality.BAD

    def __bool__(self) -> bool:
        return self.ok


@dataclass(frozen=True)
class Result:
    """Result of one requested read or write.

    Truthiness describes operation success, not
    the returned PLC value.

    Arrays are represented by immutable tuples.

    Failed operations do not carry a value that
    could be mistaken for fresh acquired data.

    Timestamp is local acquisition or completion
    time, when available.

    Duration is elapsed time in seconds, including
    applicable queue residence.
    """

    tag: str
    value: object = None
    type: str | None = None
    address: str | None = None

    status: Status = field(
        default_factory=Status
    )

    timestamp: datetime | None = None
    duration: float | None = None
    write_outcome: WriteOutcome | None = None

    def __post_init__(self):
        if not isinstance(self.status, Status):
            raise TypeError(
                "Result status must be a Status object"
            )

        outcome = self.write_outcome

        if outcome is not None:
            outcome = WriteOutcome(outcome)

            object.__setattr__(
                self, "write_outcome", outcome
            )

        if self.status.ok:
            if outcome not in (
                None,
                WriteOutcome.CONFIRMED,
                WriteOutcome.VERIFIED,
            ):
                raise ValueError(
                    "Contradictory successful write outcome"
                )

            if self.value is None:
                raise ValueError(
                    "Successful operation requires a value"
                )

        elif self.value is not None:
            raise ValueError(
                "Failed operation cannot contain a value"
            )

        if (
            self.status.code == StatusCode.UNCERTAIN_WRITE
            and outcome != WriteOutcome.UNCERTAIN
        ):
            raise ValueError(
                "Uncertain write requires uncertain outcome"
            )

        if (
            outcome == WriteOutcome.UNCERTAIN
            and self.status.code != StatusCode.UNCERTAIN_WRITE
        ):
            raise ValueError(
                "Uncertain outcome requires uncertain status"
            )

        if (
            self.status.code == StatusCode.VERIFICATION_FAILED
            and outcome != WriteOutcome.CONFIRMED
        ):
            raise ValueError(
                "Verification failure requires acknowledged write"
            )

        if (
            outcome == WriteOutcome.PARTIAL
            and self.status.code != StatusCode.PARTIAL_TRANSFER
        ):
            raise ValueError(
                "Partial write requires partial transfer status"
            )

        if (
            outcome == WriteOutcome.VERIFIED
            and not self.status.ok
        ):
            raise ValueError(
                "Verified write cannot have failed status"
            )

        if (
            outcome == WriteOutcome.CONFIRMED
            and not self.status.ok
            and self.status.code != StatusCode.VERIFICATION_FAILED
        ):
            raise ValueError(
                "Invalid acknowledged write status"
            )

        if isinstance(self.value, list):
            object.__setattr__(
                self, "value", tuple(self.value)
            )

        if self.timestamp is not None:
            if (
                not isinstance(
                    self.timestamp, datetime
                )
                or self.timestamp.utcoffset() is None
            ):
                raise ValueError(
                    "Timestamp must be timezone-aware"
                )

        if self.duration is not None:
            if (
                type(self.duration) not in (int, float)
                or not math.isfinite(self.duration)
                or self.duration < 0
            ):
                raise ValueError(
                    "Duration must be finite and nonnegative"
                )

    @property
    def error(self) -> str | None:
        return self.status.error

    @property
    def quality(self) -> Quality:
        return self.status.quality

    @property
    def ok(self) -> bool:
        return self.status.ok

    def __bool__(self) -> bool:
        return self.ok