"""Shared application-level write execution.

The initial public profile supports one typed
R-memory value per operation.

Both public drivers use this implementation.
"""

from __future__ import annotations

import asyncio
import time

from dataclasses import dataclass
from datetime import datetime, timezone

from .exceptions import (
    WriteCancelled,
    WritePermissionError,
    OperationDeadlineExceeded,
)

from .execution import (
    _OPERATION_ERRORS,
    prepare_reads,
    status_from_error,
)

from .protocol import (
    BitWrite,
    DiscreteRead,
    WordRead,
    WordWrite,
)

from .results import (
    Result,
    Status,
    StatusCode,
    WriteOutcome,
)

from .tags import TagSpec


@dataclass(frozen=True)
class WriteItem:
    label: str
    spec: TagSpec | None
    request: WordWrite | BitWrite | None = None
    value: object = None
    error: Status | None = None
    verify: bool = False


def prepare_write(
    request,
    value,
    *,
    dtype=None,
    verify=False,
    catalog=None,
):
    """Validate and encode the complete write locally."""

    item = prepare_reads(
        (request,),
        dtype=dtype,
        catalog=catalog,
    )[0]

    if item.error is not None:
        return WriteItem(
            item.label,
            item.spec,
            error=item.error,
        )

    spec = item.spec

    if spec.area not in ("R", "M") or spec.count != 1:
        return WriteItem(
            item.label,
            spec,
            error=Status(
                StatusCode.UNSUPPORTED,
                "Only scalar R-memory values and "
                "individual M-memory bits are "
                "currently supported",
            ),
        )

    try:
        payload = spec.data_type.encode(
            value
        )

        # Preserve the actual encoded representation,
        # including REAL precision rounding.
        encoded_value = (
            spec.data_type.decode(payload)
        )

        if spec.area == "M":
            physical = BitWrite(
                spec.area,
                spec.start,
                encoded_value,
            )

        else:
            physical = WordWrite(
                spec.area,
                spec.start,
                payload,
            )

    except _OPERATION_ERRORS as error:
        return WriteItem(
            item.label,
            spec,
            error=status_from_error(error),
        )

    return WriteItem(
        item.label,
        spec,
        request=physical,
        value=encoded_value,
        verify=verify,
    )


def make_write_result(
    item,
    status,
    outcome,
    started,
):
    spec = item.spec

    return Result(
        tag=item.label,
        value=(
            item.value
            if status.ok
            else None
        ),
        type=(
            spec.dtype
            if spec is not None
            else None
        ),
        address=(
            str(spec.reference)
            if spec is not None
            else None
        ),
        status=status,
        timestamp=(
            datetime.now(timezone.utc)
            if status.ok
            else None
        ),
        duration=max(
            0.0,
            time.monotonic() - started,
        ),
        write_outcome=outcome,
    )


def not_attempted(item, status, started):
    return make_write_result(
        item,
        status,
        WriteOutcome.NOT_ATTEMPTED,
        started,
    )


def write_admission_failure(item, error, started):
    """Only for failures known to precede admission."""

    if isinstance(error, WritePermissionError):
        status = Status(
            StatusCode.WRITE_DISABLED,
            str(error),
        )

    else:
        status = status_from_error(error)

    return not_attempted(
        item,
        status,
        started,
    )


def write_preflight(session, item, started):
    """Return a local failure, or None if admissible."""

    if item.error is not None:
        return not_attempted(
            item,
            item.error,
            started,
        )

    if not session.allow_write:
        return not_attempted(
            item,
            Status(
                StatusCode.WRITE_DISABLED,
                "Writes are disabled for this driver",
            ),
            started,
        )

    if (
        item.request.payload_size
        > session.max_payload
    ):
        return not_attempted(
            item,
            Status(
                StatusCode.INVALID_REQUEST,
                "Write exceeds session payload limit",
            ),
            started,
        )

    return None


async def _verify_write(
    session,
    request,
    deadline,
):
    """Independently acquire and compare written bytes.

    This function never transmits a write.

    Its caller retains the logical ordering barrier.

    Any failure here occurs after the original
    write was acknowledged.
    """

    remaining = deadline - time.monotonic()

    if remaining <= 0:
        return Status(
            StatusCode.VERIFICATION_FAILED,
            "Write acknowledged, but the operation "
            "deadline expired before readback",
        )

    try:
        if isinstance(request, BitWrite):
            transfer = DiscreteRead(
                request.area,
                request.start,
                1,
            )

        else:
            transfer = WordRead(
                request.area,
                request.start,
                request.count,
            )

        reply = await session.read(
            transfer,
            timeout=remaining,
        )

        actual = reply.payload

        if isinstance(transfer, DiscreteRead):
            # Compare only the requested bit.
            # Neighboring bits may change freely.
            actual = transfer.normalize(actual)

    except Exception as error:
        return Status(
            StatusCode.VERIFICATION_FAILED,
            "Write acknowledged, but readback failed: "
            f"{type(error).__name__}: {error}",
            major=getattr(error, "major", None),
            minor=getattr(error, "minor", None),
        )

    if actual != request.payload:
        return Status(
            StatusCode.VERIFICATION_FAILED,
            "Write acknowledged, but readback differed: "
            f"expected {request.payload.hex()}, "
            f"received {actual.hex()}",
        )

    return Status()
async def execute_write(
    session,
    item,
    *,
    started,
    deadline,
):
    """Execute one typed write under logical admission.

    The ordering barrier remains held until an
    admitted physical write receipt settles.

    Cancellation before physical admission behaves
    like ordinary asyncio cancellation.

    Cancellation after physical admission requests
    cancellation if still unsent, then waits for the
    receipt to settle.

    The caller receives WriteCancelled containing the
    terminal Result if its admitted wait was cancelled.
    """

    failure = write_preflight(
        session,
        item,
        started,
    )

    if failure is not None:
        return failure

    try:
        await session.start()

        async with session.logical_operation(
            deadline
        ):
            remaining = (
                deadline - time.monotonic()
            )

            if remaining <= 0:
                raise OperationDeadlineExceeded(
                    "Write expired before physical admission"
                )

            receipt = await session.submit_write(
                item.request,
                timeout=remaining,
            )

            cancelled = False

            while True:
                try:
                    completion = await receipt.wait()

                except asyncio.CancelledError:
                    # Do not release logical admission
                    # while an admitted write remains
                    # unresolved.
                    cancelled = True

                    receipt.cancel_if_unsent()

                    # Repeated caller cancellation
                    # still cannot abandon settlement.
                    continue

                else:
                    break

            status = completion.status
            outcome = completion.outcome

            if (
                item.verify
                and outcome == WriteOutcome.CONFIRMED
            ):
                # The write is already acknowledged.
                # Preserve that fact independently of
                # verification success or failure.
                #
                # Shield the independent readback task
                # so cancellation of the caller does
                # not prematurely release the barrier.
                verification = asyncio.create_task(
                    _verify_write(
                        session,
                        item.request,
                        deadline,
                    )
                )

                while True:
                    try:
                        status = await asyncio.shield(
                            verification
                        )

                    except asyncio.CancelledError:
                        cancelled = True

                        if verification.cancelled():
                            status = Status(
                                StatusCode.VERIFICATION_FAILED,
                                "Write acknowledged, but "
                                "readback was cancelled",
                            )

                            break

                        continue

                    else:
                        break

                if status.ok:
                    outcome = WriteOutcome.VERIFIED

            result = make_write_result(
                item,
                status,
                outcome,
                started,
            )

            if cancelled:
                raise WriteCancelled(result)

            return result

    except (
        *_OPERATION_ERRORS,
        WritePermissionError,
    ) as error:
        # Once physically admitted, expected failures
        # are represented by receipt completion, not
        # exceptions escaping receipt.wait().
        return write_admission_failure(
            item,
            error,
            started,
        )


class PendingWrite:
    """Read-only handle to a pending synchronous result.

    Used when the synchronous caller's bounded
    settlement wait expires.

    No method on this handle can replay the write.
    """

    def __init__(
        self,
        runtime,
        future,
        item,
        started,
    ):
        self._runtime = runtime
        self._future = future
        self._item = item
        self._started = started

    @property
    def done(self):
        return self._future.done()

    def result(self, timeout=None):
        """Obtain eventual completion.

        timeout limits this wait only. Expiration
        does not cancel or repeat the original write.
        """

        self._runtime._check_thread()

        try:
            return self._future.result(
                timeout=timeout
            )

        except (
            *_OPERATION_ERRORS,
            WritePermissionError,
        ) as error:
            # Bridge errors delivered before executing
            # the write are known not-attempted outcomes.
            return write_admission_failure(
                self._item,
                error,
                self._started,
            )