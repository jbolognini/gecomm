"""Bounded foreground and background logical admission.

Physical wire transactions remain owned by the
session actor.

Public foreground operations retain FIFO ordering
and exclusive logical admission.

Background polling acquires a separate bounded slot
at individual physical read boundaries.

The scheduler is event-loop confined.
Cross-thread callers reach it through the runtime.
"""

from __future__ import annotations

import asyncio
import time

from collections import deque
from contextlib import asynccontextmanager

from .exceptions import (
    ConcurrencyError,
    ConfigurationError,
    DriverClosed,
    OperationDeadlineExceeded,
    QueueFullError,
)


class LogicalGate:
    """FIFO admission with one active logical operation.

    Capacity includes both the active operation
    and operations waiting for admission.

    Waiting operations can expire or be cancelled
    without executing.

    No socket or protocol state is owned here.
    """

    def __init__(self, capacity):
        if (
            type(capacity) is not int
            or capacity < 1
        ):
            raise ConfigurationError(
                "Logical operation capacity must "
                "be a positive integer"
            )

        self._capacity = capacity

        self._loop = None
        self._closed = False

        self._active = None
        self._waiting = deque()
        self._coalescer = None

        # One separately bounded background slot.
        # Foreground capacity remains available
        # while a polling block is active.
        self._background = None

        self._foreground_streak = 0
        self._foreground_burst = 4

    @property
    def capacity(self):
        return self._capacity

    @property
    def pending(self):
        return (
            len(self._waiting)
            + int(self._active is not None)
            + int(
                self._background is not None
                and self._background is not self._active
            )
            + (
                self._coalescer.extra_pending
                if self._coalescer is not None
                else 0
            )
        )

    @property
    def closed(self):
        return self._closed

    def _check_loop(self):
        loop = asyncio.get_running_loop()

        if self._loop is None:
            self._loop = loop

        elif self._loop is not loop:
            raise ConcurrencyError(
                "Logical scheduler belongs "
                "to another event loop"
            )

        return loop

    def _release(self, token):
        """Release admission and select the next operation."""

        if token is self._background:
            self._background = None
            self._foreground_streak = 0

        if self._active is token:
            self._active = None

            if self._closed:
                return

            background = self._background

            background_ready = (
                background is not None
                and not background.done()
            )

            # A waiting polling block receives
            # admission after a bounded number
            # of foreground grants.
            if (
                background_ready
                and self._foreground_streak
                >= self._foreground_burst
            ):
                self._grant_background()
                return

            while self._waiting:
                candidate = self._waiting.popleft()

                if candidate.done():
                    continue

                self._active = candidate

                if background_ready:
                    self._foreground_streak += 1

                candidate.set_result(True)

                return

            if background_ready:
                self._grant_background()

        else:
            try:
                self._waiting.remove(token)

            except ValueError:
                pass

    def _grant_background(self):
        """Grant the separately reserved polling slot."""

        token = self._background

        self._foreground_streak = 0

        self._active = token

        token.set_result(True)

    def _reserve_background(self, deadline):
        """Reserve one background block without an await."""

        loop = self._check_loop()

        if self._closed:
            raise DriverClosed(
                "Logical scheduler is closed"
            )

        if time.monotonic() >= deadline:
            raise OperationDeadlineExceeded(
                "Background read expired "
                "before admission"
            )

        if self._background is not None:
            raise QueueFullError(
                "Background polling slot "
                "is already reserved"
            )

        token = loop.create_future()

        self._background = token

        self._foreground_streak = 0

        if self._active is None:
            self._grant_background()

        return token
    def _check_admission(self, deadline):
        loop = self._check_loop()

        if self._closed:
            raise DriverClosed(
                "Logical scheduler is closed"
            )

        if time.monotonic() >= deadline:
            raise OperationDeadlineExceeded(
                "Logical operation expired "
                "before admission"
            )

        foreground_pending = (
            self.pending
            - int(self._background is not None)
        )

        if foreground_pending >= self._capacity:
            raise QueueFullError(
                "Logical operation queue is full"
            )

        return loop

    def _reserve(self, deadline):
        """Reserve a FIFO token without an await boundary."""

        loop = self._check_admission(
            deadline
        )

        # Any new token seals the preceding read
        # ordering segment, including write barriers.
        if self._coalescer is not None:
            self._coalescer.seal_tail()

        token = loop.create_future()

        if self._active is None:
            self._active = token
            token.set_result(True)

        else:
            self._waiting.append(token)

        return token

    async def coalesced_read(
        self,
        plan,
        *,
        started,
        deadline,
        acquire,
    ):
        self._check_loop()

        if self._coalescer is None:
            from .read_queue import ReadCoalescer

            self._coalescer = ReadCoalescer(
                self
            )

        return await self._coalescer.submit(
            plan,
            started=started,
            deadline=deadline,
            acquire=acquire,
        )

    async def drain_read_groups(self):
        if self._coalescer is not None:
            await self._coalescer.drain()

    @asynccontextmanager
    async def hold(self, deadline):
        """Acquire one foreground logical operation."""

        token = self._reserve(
            deadline
        )

        async with self._hold_token(
            token,
            deadline,
        ):
            yield

    @asynccontextmanager
    async def hold_background(self, deadline):
        """Acquire one background physical read boundary."""

        token = self._reserve_background(
            deadline
        )

        async with self._hold_token(
            token,
            deadline,
        ):
            yield

    @asynccontextmanager
    async def _hold_token(self, token, deadline):
        """Wait for a reserved operation and release it."""

        try:
            remaining = max(
                0.0,
                deadline - time.monotonic(),
            )

            if not token.done():
                done, _ = await asyncio.wait(
                    (token,),
                    timeout=remaining,
                )

                if not done:
                    raise OperationDeadlineExceeded(
                        "Logical operation expired "
                        "while queued"
                    )

            if (
                self._closed
                or not token.result()
            ):
                raise DriverClosed(
                    "Logical scheduler closed "
                    "before execution"
                )

            if time.monotonic() >= deadline:
                raise OperationDeadlineExceeded(
                    "Logical operation expired "
                    "before execution"
                )

            yield

        finally:
            self._release(token)

            if not token.done():
                token.cancel()

    def close(self):
        """Reject new work and release queued waiters.

        Active work retains its slot until its
        execution context exits.

        The session actor handles active wire
        exchange shutdown separately.
        """

        self._check_loop()

        if self._closed:
            return

        self._closed = True
        background = self._background

        if (
            background is not None
            and not background.done()
        ):
            background.set_result(False)

        while self._waiting:
            token = self._waiting.popleft()

            if not token.done():
                token.set_result(False)