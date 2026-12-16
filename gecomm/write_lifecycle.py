"""Internal write operation lifecycle.

A receipt separates an admitted write from any
individual caller waiting for its outcome.

All mutable receipt state belongs to the session's
owning asyncio event loop.
"""

from __future__ import annotations

import asyncio

from dataclasses import dataclass
from enum import Enum

from .exceptions import (
    ConcurrencyError,
    OperationCancelled,
    PLCServiceError,
)

from .results import (
    Status,
    StatusCode,
    WriteOutcome,
)


class WriteState(str, Enum):

    QUEUED = "queued"
    PREPARING = "preparing"
    TRANSMISSION_STARTED = "transmission_started"
    SETTLED = "settled"


@dataclass(frozen=True)
class WriteCompletion:
    """Terminal outcome of one physical write."""

    outcome: WriteOutcome
    status: Status
    sequence: int | None = None

    @property
    def ok(self):
        return self.status.ok

    def __bool__(self):
        return self.ok


class WriteReceipt:
    """Internal handle for one admitted physical write.

    Waiting for a receipt does not transfer ownership
    of the write operation to the waiting task.

    Cancellation of wait() does not cancel the
    underlying completion future.

    To abandon an unsent write, explicitly call
    cancel_if_unsent() on the owning event loop.

    The caller must not interpret cancellation of
    its own wait as cancellation of the write.
    """

    def __init__(self, loop):
        self._loop = loop

        self._future = loop.create_future()

        self._state = WriteState.QUEUED
        self._sequence = None

        self._cancel_requested = False

    def _check_loop(self):
        if asyncio.get_running_loop() is not self._loop:
            raise ConcurrencyError(
                "Write receipt belongs to another event loop"
            )

    @property
    def state(self):
        return self._state

    @property
    def transmission_started(self):
        return self._sequence is not None

    @property
    def done(self):
        return self._future.done()

    @property
    def completion(self):
        if not self.done:
            return None

        return self._future.result()

    def cancel_if_unsent(self):
        """Request cancellation before transmission.

        Returns False once transmission may have
        started or the operation has settled.

        A True result prevents future transmission,
        but the actor may still need to settle
        connection preparation or queue accounting.
        """

        self._check_loop()

        if self.done or self.transmission_started:
            return False

        self._cancel_requested = True

        return True

    def _check_cancelled(self):
        if self._cancel_requested:
            raise OperationCancelled(
                "Write cancelled before transmission"
            )

    def _prepare(self):
        self._check_cancelled()

        self._state = WriteState.PREPARING

    def _mark_started(self, sequence):
        self._check_cancelled()

        self._sequence = sequence

        self._state = (
            WriteState.TRANSMISSION_STARTED
        )

    def _settle(self, completion):
        if self.done:
            return

        self._state = WriteState.SETTLED

        self._future.set_result(completion)

    def _confirmed(self):
        return WriteCompletion(
            outcome=WriteOutcome.CONFIRMED,
            status=Status(),
            sequence=self._sequence,
        )

    def _failed(self, error):
        """Convert an actor failure to a terminal outcome."""

        if self.transmission_started:
            if isinstance(error, PLCServiceError):
                return WriteCompletion(
                    outcome=WriteOutcome.REJECTED,
                    status=Status(
                        StatusCode.PLC_ERROR,
                        str(error),
                        major=error.major,
                        minor=error.minor,
                    ),
                    sequence=self._sequence,
                )

            return WriteCompletion(
                outcome=WriteOutcome.UNCERTAIN,
                status=Status(
                    StatusCode.UNCERTAIN_WRITE,
                    f"Write may have been applied: {error}",
                ),
                sequence=self._sequence,
            )

        # Reuse the application's established
        # operational exception classifications.
        from .execution import status_from_error

        try:
            status = status_from_error(error)

        except Exception:
            status = Status(
                StatusCode.INTERNAL_ERROR,
                f"{type(error).__name__}: {error}",
            )

        return WriteCompletion(
            outcome=WriteOutcome.NOT_ATTEMPTED,
            status=status,
        )

    async def wait(self):
        """Await terminal completion without cancelling it."""

        self._check_loop()

        return await asyncio.shield(
            self._future
        )