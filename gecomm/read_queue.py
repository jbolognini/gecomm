"""Event-loop-owned dynamic read grouping.

The logical gate remains the admission authority.
A group occupies one FIFO token but accounts for
every independently admitted caller.
"""

from __future__ import annotations

import asyncio
import time

from dataclasses import dataclass, field, replace

from .coalescing import (
    DEFAULT_MAX_CALLERS,
    DEFAULT_MAX_REQUESTS,
    combine_plans,
    compatibility_key,
)

from .exceptions import (
    DriverClosed,
    OperationDeadlineExceeded,
)


@dataclass(eq=False)
class _Caller:
    plan: object
    started: float
    deadline: float
    future: asyncio.Future


@dataclass(eq=False)
class _Group:
    token: asyncio.Future
    key: tuple
    callers: list = field(default_factory=list)
    task: asyncio.Task | None = None
    started: bool = False
    abandoned: bool = False

    @property
    def request_count(self):
        return sum(
            caller.plan.request_count
            for caller in self.callers
        )


class ReadCoalescer:
    """Compose consecutive compatible queued reads.

    No batching timer or deliberate sleep is used.

    The first group's execution task starts as
    soon as its FIFO token permits execution.
    """

    def __init__(self, gate):
        self._gate = gate
        self._groups = set()
        self._tasks = set()
        self._tail = None

    @property
    def extra_pending(self):
        return sum(
            max(0, len(group.callers) - 1)
            for group in self._groups
        )

    def seal_tail(self):
        """An intervening operation prevents further joining."""

        self._tail = None

    def _eligible(self, group, plan):
        return (
            group is not None
            and not group.started
            and not group.abandoned
            and group.key == compatibility_key(plan)
            and len(group.callers) < DEFAULT_MAX_CALLERS
            and (
                group.request_count
                + plan.request_count
                <= DEFAULT_MAX_REQUESTS
            )
        )

    def _depart(self, group, caller):
        """Remove one caller without affecting other waiters."""

        try:
            group.callers.remove(caller)

        except ValueError:
            return

        if group.callers:
            return

        if self._tail is group:
            self._tail = None

        if group.started:
            # No remaining caller requires this acquisition.
            # The session actor still owns any active wire
            # transaction and its cancellation handling.
            if group.task is not None and not group.task.done():
                group.task.cancel()

        else:
            group.abandoned = True

            # Release queued capacity immediately.
            self._gate._release(group.token)

            if not group.token.done():
                group.token.set_result(False)

            self._groups.discard(group)

    @staticmethod
    def _publish(caller, results=None, error=None):
        if caller.future.done():
            return

        if error is not None:
            caller.future.set_exception(
                error.with_traceback(None)
            )

        else:
            caller.future.set_result(results)

    async def _run(self, group, acquire):
        try:
            granted = await group.token

            if group.abandoned:
                return

            if not granted or self._gate.closed:
                raise DriverClosed(
                    "Logical scheduler closed "
                    "before grouped acquisition"
                )

            group.started = True

            if self._tail is group:
                self._tail = None

            now = time.monotonic()

            callers = []

            for caller in tuple(group.callers):
                if caller.future.done():
                    continue

                if now >= caller.deadline:
                    self._publish(
                        caller,
                        error=OperationDeadlineExceeded(
                            "Read expired before grouped acquisition"
                        ),
                    )

                    continue

                callers.append(caller)

            if not callers:
                return

            plans = tuple(
                caller.plan
                for caller in callers
            )

            started = min(
                caller.started
                for caller in callers
            )

            deadline = max(
                caller.deadline
                for caller in callers
            )

            # Fast path: identical immutable plan object.
            # Acquire and decode only once.
            if all(
                plan is plans[0]
                for plan in plans
            ):
                results = await acquire(
                    plans[0],
                    started=started,
                    deadline=deadline,
                )

                partitions = (
                    (results,) * len(callers)
                )

            else:
                combined = combine_plans(
                    *plans
                )

                results = await acquire(
                    combined.plan,
                    started=started,
                    deadline=deadline,
                )

                partitions = combined.partition(
                    results
                )

            now = time.monotonic()

            for caller, results in zip(
                callers, partitions
            ):
                if caller.future.done():
                    continue

                if now >= caller.deadline:
                    self._publish(
                        caller,
                        error=OperationDeadlineExceeded(
                            "Grouped read exceeded caller deadline"
                        ),
                    )

                    continue

                # Results remain independently immutable.
                # Preserve acquisition timestamps while
                # adjusting caller-relative duration.
                adjusted = tuple(
                    replace(
                        result,
                        duration=max(
                            0.0,
                            now - caller.started,
                        ),
                    )
                    for result in results
                )

                self._publish(
                    caller,
                    results=adjusted,
                )

        except asyncio.CancelledError:
            for caller in tuple(group.callers):
                self._publish(
                    caller,
                    error=DriverClosed(
                        "Grouped acquisition stopped"
                    ),
                )

        except Exception as error:
            for caller in tuple(group.callers):
                self._publish(
                    caller,
                    error=error,
                )

        finally:
            if self._tail is group:
                self._tail = None

            self._groups.discard(group)

            self._gate._release(
                group.token
            )

    async def submit(
        self,
        plan,
        *,
        started,
        deadline,
        acquire,
    ):
        loop = self._gate._check_admission(
            deadline
        )

        caller = _Caller(
            plan=plan,
            started=started,
            deadline=deadline,
            future=loop.create_future(),
        )

        group = self._tail

        if self._eligible(group, plan):
            group.callers.append(caller)

        else:
            # Reserve the FIFO token synchronously,
            # before scheduling any background task.
            token = self._gate._reserve(
                deadline
            )

            group = _Group(
                token=token,
                key=compatibility_key(plan),
                callers=[caller],
            )

            self._groups.add(group)

            self._tail = group

            group.task = loop.create_task(
                self._run(group, acquire),
                name="gecomm-read-group",
            )

            self._tasks.add(group.task)

            group.task.add_done_callback(
                self._tasks.discard
            )

        try:
            remaining = max(
                0.0,
                deadline - time.monotonic(),
            )

            done, _ = await asyncio.wait(
                (caller.future,),
                timeout=remaining,
            )

            if (
                not done
                or time.monotonic() >= deadline
            ):
                raise OperationDeadlineExceeded(
                    "Grouped read caller deadline expired"
                )

            return caller.future.result()

        finally:
            if not caller.future.done():
                caller.future.cancel()

            elif not caller.future.cancelled():
                caller.future.exception()

            self._depart(
                group, caller
            )

    async def drain(self):
        """Await remaining internally owned group tasks.

        Intended for shutdown after the session actor
        has settled outstanding physical operations.
        """

        tasks = tuple(self._tasks)

        if tasks:
            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )