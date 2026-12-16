"""Execution of reusable compiled read plans.

Acquisition state is private to each invocation.

The immutable plan contains no live values and
can be reused across compatible sessions.
"""

from __future__ import annotations

import time
from contextlib import nullcontext

from .coalescing import (
    DEFAULT_MAX_REQUESTS,
    compatibility_key,
)

from datetime import datetime, timezone

from .exceptions import (
    PLCServiceError,
    ConfigurationError,
    DriverClosed,
    OperationDeadlineExceeded,
    ProtocolError,
    QueueFullError,
)

from .execution import (
    _OPERATION_ERRORS,
    _elapsed,
    failed_batch,
    failed_result,
    status_from_error,
)

from .planner import (
    ReadPlan,
    _validate_fallback,
    decode_fragment,
    isolation_blocks,
)

from .results import Result


def validate_plan(plan, max_payload):
    """Check compatibility before network communication."""

    if not isinstance(plan, ReadPlan):
        raise ConfigurationError(
            "Expected a compiled ReadPlan"
        )

    _validate_fallback(
        plan.fallback_reads,
        plan.fallback_statuses,
    )
    # The actual physical blocks determine
    # compatibility, not the original compiler's
    # configured maximum.
    for block in plan.blocks:
        if block.payload_size > max_payload:
            raise ConfigurationError(
                "Read plan contains a block exceeding "
                "the session payload limit"
            )


class _Acquisition:
    """Mutable reconstruction state for one invocation."""

    def __init__(self, plan, started):
        self.plan = plan
        self.started = started

        self.results = [
            None
            for _ in plan.items
        ]

        self.buffers = [
            None
            for _ in plan.items
        ]

        self.remaining = [
            item.spec.count
            if item.error is None
            else 0
            for item in plan.items
        ]

        for index, item in enumerate(plan.items):
            if item.error is not None:
                self.fail(index, item.error)

    def fail(self, index, status):
        """Preserve existing terminal outcomes."""

        if self.results[index] is not None:
            return

        self.results[index] = failed_result(
            self.plan.items[index],
            status,
            self.started,
        )

        self.buffers[index] = None

    def block_needed(self, block):
        return any(
            self.results[f.item_index] is None
            for f in block.fragments
        )

    def fail_block(self, block, error):
        status = status_from_error(error)

        for fragment in block.fragments:
            self.fail(
                fragment.item_index,
                status,
            )

    def consume(self, block, payload):
        for fragment in block.fragments:
            index = fragment.item_index

            if self.results[index] is not None:
                continue

            item = self.plan.items[index]
            spec = item.spec

            try:
                values = decode_fragment(
                    self.plan,
                    block,
                    fragment,
                    payload,
                )

            except _OPERATION_ERRORS as error:
                self.fail(
                    index,
                    status_from_error(error),
                )

                continue

            if self.buffers[index] is None:
                self.buffers[index] = (
                    [None] * spec.count
                )

            buffer = self.buffers[index]

            start = fragment.element_offset
            stop = start + len(values)

            if (
                start < 0
                or stop > spec.count
            ):
                self.fail(
                    index,
                    status_from_error(
                        ProtocolError(
                            "Invalid read fragment destination"
                        )
                    ),
                )

                continue

            buffer[start:stop] = values

            self.remaining[index] -= len(values)

            if self.remaining[index] != 0:
                continue

            if any(
                value is None
                for value in buffer
            ):
                self.fail(
                    index,
                    status_from_error(
                        ProtocolError(
                            "Incomplete read reconstruction"
                        )
                    ),
                )

                continue

            value = (
                buffer[0]
                if spec.count == 1
                else tuple(buffer)
            )

            self.results[index] = Result(
                tag=item.label,
                value=value,
                type=spec.dtype,
                address=str(spec.reference),
                timestamp=datetime.now(timezone.utc),
                duration=_elapsed(self.started),
            )

            self.buffers[index] = None

    def finish(self):
        for index, result in enumerate(self.results):
            if result is None:
                self.fail(
                    index,
                    status_from_error(
                        ProtocolError(
                            "Read plan did not produce "
                            "a complete logical result"
                        )
                    ),
                )

        return tuple(self.results)


async def _acquire_block(
    session,
    block,
    deadline,
):
    """Acquire a physical block within the original deadline."""

    remaining = (
        deadline - time.monotonic()
    )

    if remaining <= 0:
        raise OperationDeadlineExceeded(
            "Compiled read deadline expired"
        )

    reply = await session.read(
        block.transfer,
        timeout=remaining,
    )

    if time.monotonic() >= deadline:
        raise OperationDeadlineExceeded(
            "Compiled read deadline expired"
        )

    return reply.payload


async def _isolate_failure(
    session,
    acquisition,
    block,
    original_error,
    deadline,
    budget,
):
    """Try smaller original footprints without recursion.

    budget counts additional session read submissions,
    not TCP transmissions or connection attempts.

    Ordinary physical read retry settings still apply.

    Returns the unused fallback budget.
    """

    for candidate in isolation_blocks(block):
        if not acquisition.block_needed(candidate):
            continue

        if (
            candidate.transfer == block.transfer
            or budget <= 0
            or time.monotonic() >= deadline
        ):
            acquisition.fail_block(
                candidate,
                original_error,
            )

            continue

        budget -= 1

        try:
            payload = await _acquire_block(
                session,
                candidate,
                deadline,
            )

        except _OPERATION_ERRORS as error:
            # No recursive isolation.
            acquisition.fail_block(
                candidate,
                error,
            )

        else:
            acquisition.consume(
                candidate,
                payload,
            )

    return budget
async def execute_poll_plan(
    session,
    plan,
    *,
    started,
    deadline,
):
    """Execute a background polling plan block by block.

    A polling block obtains separate logical admission.

    Foreground operations may execute between blocks,
    but never interrupt an admitted physical exchange.

    Polling reconstruction remains private until the
    complete logical result is available.

    Polling plans do not use foreground coalescing
    or failure-isolation reads.
    """

    from .exceptions import ConfigurationError

    validate_plan(
        plan,
        session.max_payload,
    )

    if (
        plan.fallback_reads
        or plan.fallback_statuses
    ):
        raise ConfigurationError(
            "Background polling does not support "
            "failure-isolation plans"
        )

    acquisition = _Acquisition(
        plan,
        started,
    )

    try:
        await session.start()

        for block in plan.blocks:
            if not acquisition.block_needed(
                block
            ):
                continue

            # This gate covers one physical block.
            # Release it only after the session's
            # read has completed or settled according
            # to the existing cancellation policy.
            async with session.background_operation(
                deadline
            ):
                try:
                    payload = await _acquire_block(
                        session,
                        block,
                        deadline,
                    )

                except PLCServiceError as error:
                    acquisition.fail_block(
                        block,
                        error,
                    )

                    continue

                except _OPERATION_ERRORS as error:
                    acquisition.fail_block(
                        block,
                        error,
                    )

                    continue

                acquisition.consume(
                    block,
                    payload,
                )

    except (
        DriverClosed,
        QueueFullError,
        OperationDeadlineExceeded,
    ) as error:
        status = status_from_error(error)

        for index in range(len(plan.items)):
            acquisition.fail(
                index,
                status,
            )

    return acquisition.finish()
async def execute_read_plan(
    session,
    plan,
    *,
    started,
    deadline,
    _admitted=False,
):
    """Execute a compiled plan under logical admission.

    Physical reads remain owned by the session actor.

    Completed logical results survive failures in
    unrelated blocks.

    Incomplete logical arrays return no value.
    """

    validate_plan(
        plan,
        session.max_payload,
    )

    if (
        not _admitted
        and session.coalesce_reads
        and plan.request_count <= DEFAULT_MAX_REQUESTS
        and compatibility_key(plan) is not None
    ):
        async def acquire(
            combined,
            *,
            started,
            deadline,
        ):
            return await execute_read_plan(
                session,
                combined,
                started=started,
                deadline=deadline,
                _admitted=True,
            )

        try:
            await session.start()

            return await session.coalesced_read(
                plan,
                started=started,
                deadline=deadline,
                acquire=acquire,
            )

        except (
            DriverClosed,
            QueueFullError,
            OperationDeadlineExceeded,
        ) as error:
            return failed_batch(
                plan.items,
                error,
                started,
            )
    acquisition = _Acquisition(
        plan,
        started,
    )

    fallback_budget = plan.fallback_reads

    try:
        await session.start()

        admission = (
            nullcontext()
            if _admitted
            else session.logical_operation(deadline)
        )

        async with admission:
            for block in plan.blocks:
                # Do not acquire blocks that can
                # no longer contribute a result.
                if not acquisition.block_needed(
                    block
                ):
                    continue

                try:
                    payload = await _acquire_block(
                        session,
                        block,
                        deadline,
                    )

                except PLCServiceError as error:
                    eligible = (
                        fallback_budget > 0
                        and (error.major, error.minor)
                        in plan.fallback_statuses
                    )

                    if eligible:
                        fallback_budget = (
                            await _isolate_failure(
                                session,
                                acquisition,
                                block,
                                error,
                                deadline,
                                fallback_budget,
                            )
                        )

                    else:
                        acquisition.fail_block(
                            block,
                            error,
                        )

                    continue

                except _OPERATION_ERRORS as error:
                    acquisition.fail_block(
                        block,
                        error,
                    )

                    continue

                acquisition.consume(
                    block,
                    payload,
                )

    except (
        DriverClosed,
        QueueFullError,
        OperationDeadlineExceeded,
    ) as error:
        status = status_from_error(error)

        for index in range(len(plan.items)):
            acquisition.fail(index, status)

    return acquisition.finish()