"""Shared event-loop runtime for synchronous callers.

The runtime hosts independent AsyncSession objects
on one dedicated asyncio event-loop thread.

Application threads submit bounded operations.
They never directly access an SRTP connection.

This module does not implement a second protocol
or socket communication stack.
"""

from __future__ import annotations

import asyncio
import threading
import time

from concurrent.futures import (
    Future,
    TimeoutError as FutureTimeout,
)

from .exceptions import (
    ConcurrencyError,
    ConfigurationError,
    DriverClosed,
    OperationDeadlineExceeded,
    QueueFullError,
    RequestTimeout,
)

from .session import AsyncSession
from .transport import _positive_timeout


def _detach_exception(error):
    """Remove traceback references before crossing
    execution boundaries.
    """

    pending = [error]
    visited = set()

    while pending:
        current = pending.pop()

        if id(current) in visited:
            continue

        visited.add(id(current))

        current.__traceback__ = None

        if current.__cause__ is not None:
            pending.append(
                current.__cause__
            )

        if current.__context__ is not None:
            pending.append(
                current.__context__
            )

    return error


class CommunicationRuntime:
    """Shared synchronous communication runtime.

    One runtime owns one asyncio event-loop thread
    and any number of independently managed sessions.

    Normal operation admission is bounded across
    the entire runtime.

    Individual sessions also enforce their own
    pending-operation limits.

    Session closure and runtime shutdown do not
    require normal operation queue capacity.

    A runtime starts when constructed and must be
    explicitly closed, preferably using a context
    manager.

    Public synchronous methods must not be called
    from the runtime's own event-loop thread.
    """

    def __init__(
        self,
        *,
        max_pending: int = 256,
        close_timeout: float = 5.0,
    ):
        if (
            type(max_pending) is not int
            or max_pending < 1
        ):
            raise ConfigurationError(
                "Runtime max_pending must be "
                "a positive integer"
            )

        self._max_pending = max_pending

        self._close_timeout = _positive_timeout(
            close_timeout,
            "close_timeout",
        )

        self._lock = threading.Lock()

        self._closing = False
        self._pending = 0

        # Protected by the runtime lock.
        # Value is None until a session-close
        # operation has been scheduled.
        self._sessions = {}

        # Accessed only by the event-loop thread.
        self._jobs = set()

        self._shutdown_error = None

        self._loop = asyncio.new_event_loop()

        self._thread = threading.Thread(
            target=self._run_loop,
            name="gecomm-runtime",
            daemon=True,
        )

        try:
            self._thread.start()

        except BaseException:
            self._loop.close()
            raise

    @property
    def max_pending(self):
        return self._max_pending

    @property
    def pending(self):
        """Admitted normal bridge operations."""

        with self._lock:
            return self._pending

    @property
    def session_count(self):
        with self._lock:
            return len(self._sessions)

    @property
    def closing(self):
        with self._lock:
            return self._closing

    @property
    def closed(self):
        return not self._thread.is_alive()

    def _check_thread(self):
        if (
            threading.current_thread()
            is self._thread
        ):
            raise ConcurrencyError(
                "Blocking runtime methods cannot run "
                "on their owning event-loop thread"
            )

    def _check_open_locked(self):
        if self._closing:
            raise DriverClosed(
                "Communication runtime is closing "
                "or closed"
            )

        if not self._thread.is_alive():
            raise DriverClosed(
                "Communication runtime is not running"
            )

    def _run_loop(self):
        asyncio.set_event_loop(
            self._loop
        )

        try:
            self._loop.run_forever()

        finally:
            self._loop.close()
            asyncio.set_event_loop(None)

    def _finish_bridge(
        self,
        future,
        counted,
        *,
        result=None,
        error=None,
    ):
        if counted:
            with self._lock:
                self._pending -= 1

        if error is not None:
            future.set_exception(
                _detach_exception(error)
            )

        else:
            future.set_result(result)

    def _job_done(
        self,
        task,
        future,
        counted,
    ):
        self._jobs.discard(task)

        try:
            result = task.result()

        except asyncio.CancelledError:
            self._finish_bridge(
                future,
                counted,
                error=DriverClosed(
                    "Runtime closed during operation"
                ),
            )

        except BaseException as error:
            self._finish_bridge(
                future,
                counted,
                error=error,
            )

        else:
            self._finish_bridge(
                future,
                counted,
                result=result,
            )

    def _begin_job(
        self,
        factory,
        future,
        counted,
    ):
        """Start admitted work on the owning loop."""

        with self._lock:
            closing = self._closing

        if closing:
            self._finish_bridge(
                future,
                counted,
                error=DriverClosed(
                    "Runtime closed before execution"
                ),
            )

            return

        try:
            task = self._loop.create_task(
                factory()
            )

        except BaseException as error:
            self._finish_bridge(
                future,
                counted,
                error=error,
            )

            return

        self._jobs.add(task)

        task.add_done_callback(
            lambda completed: self._job_done(
                completed,
                future,
                counted,
            )
        )

    def _schedule_locked(
        self,
        factory,
        *,
        counted=True,
    ):
        """Schedule work while holding the lock.

        Admission occurs before posting any callback
        to the event loop.

        This prevents an unbounded cross-thread
        callback backlog from bypassing queue limits.
        """

        self._check_open_locked()

        if counted:
            if self._pending >= self._max_pending:
                raise QueueFullError(
                    "Communication runtime queue is full"
                )

            self._pending += 1

        future = Future()

        # The future is internal. A caller abandoning
        # its wait must not cancel or prematurely
        # release the actual admitted operation.
        future.set_running_or_notify_cancel()

        try:
            self._loop.call_soon_threadsafe(
                self._begin_job,
                factory,
                future,
                counted,
            )

        except BaseException:
            if counted:
                self._pending -= 1

            raise

        return future

    def open_session(
        self,
        host,
        port=18245,
        **options,
    ):
        """Register an independent internal session.

        Connection establishment remains lazy.

        The returned session belongs to this runtime.
        It must not be accessed directly from another
        thread or event loop.

        Public driver classes will hide this internal
        session object.
        """

        self._check_thread()

        session = AsyncSession(
            host,
            port,
            **options,
        )

        with self._lock:
            self._check_open_locked()

            self._sessions[session] = None

        return session

    async def _read(
        self,
        session,
        request,
        deadline,
    ):
        remaining = (
            deadline - time.monotonic()
        )

        if remaining <= 0:
            raise OperationDeadlineExceeded(
                "Read expired before bridge execution"
            )

        return await session.read(
            request,
            timeout=remaining,
        )

    def read(
        self,
        session,
        request,
        *,
        timeout=None,
    ):
        """Submit a physical read and block the caller.

        Concurrent application threads may call this
        method on the same session or different
        sessions.

        The operation deadline begins before bridge
        admission, not after the event loop receives
        the submission.
        """

        self._check_thread()

        if not isinstance(
            session, AsyncSession
        ):
            raise ConfigurationError(
                "Expected a registered AsyncSession"
            )

        budget = (
            session.operation_timeout
            if timeout is None
            else _positive_timeout(
                timeout,
                "timeout",
            )
        )

        deadline = (
            time.monotonic() + budget
        )

        with self._lock:
            self._check_open_locked()

            if session not in self._sessions:
                raise ConfigurationError(
                    "Session is not registered "
                    "with this runtime"
                )

            if self._sessions[session] is not None:
                raise DriverClosed(
                    "SRTP session is closing"
                )

            future = self._schedule_locked(
                lambda: self._read(
                    session,
                    request,
                    deadline,
                )
            )

        remaining = max(
            0.0,
            deadline - time.monotonic(),
        )

        try:
            return future.result(
                timeout=remaining
            )

        except FutureTimeout as error:
            # Do not release admission capacity here.
            # The underlying operation has its own
            # deadline and may still be settling.
            raise OperationDeadlineExceeded(
                "Synchronous read deadline expired"
            ) from error

    def _read_tags(
        self,
        session,
        items,
        *,
        started,
        deadline,
    ):
        """Submit one complete logical read batch.

        One runtime admission slot covers the
        entire batch, including split transfers.

        The logical operation uses the same absolute
        deadline before and after crossing threads.
        """

        from .execution import execute_reads
        from .planner import ReadPlan
        from .plan_execution import execute_read_plan

        executor = (
            execute_read_plan
            if isinstance(items, ReadPlan)
            else execute_reads
        )

        self._check_thread()

        with self._lock:
            self._check_open_locked()

            if session not in self._sessions:
                raise DriverClosed(
                    "SRTP session is no longer registered"
                )

            if self._sessions[session] is not None:
                raise DriverClosed(
                    "SRTP session is closing"
                )

            if time.monotonic() >= deadline:
                raise OperationDeadlineExceeded(
                    "Read expired before runtime admission"
                )

            future = self._schedule_locked(
                lambda: executor(
                    session,
                    items,
                    started=started,
                    deadline=deadline,
                )
            )

        remaining = max(
            0.0,
            deadline - time.monotonic(),
        )

        try:
            return future.result(
                timeout=remaining
            )

        except FutureTimeout as error:
            # The admitted operation retains its slot
            # until it settles on the owning loop.
            #
            # Do not manufacture a completed batch
            # if the caller's wait expires before
            # its outcomes are available.
            raise OperationDeadlineExceeded(
                "Synchronous read batch deadline expired"
            ) from error
    def _write_tag(
        self,
        session,
        item,
        *,
        started,
        deadline,
    ):
        """Submit a write with outcome-preserving waiting."""

        from .exceptions import WritePendingError

        from .write_execution import (
            PendingWrite,
            execute_write,
        )

        self._check_thread()

        with self._lock:
            self._check_open_locked()

            if session not in self._sessions:
                raise DriverClosed(
                    "SRTP session is no longer registered"
                )

            if self._sessions[session] is not None:
                raise DriverClosed(
                    "SRTP session is closing"
                )

            if time.monotonic() >= deadline:
                raise OperationDeadlineExceeded(
                    "Write expired before runtime admission"
                )

            future = self._schedule_locked(
                lambda: execute_write(
                    session,
                    item,
                    started=started,
                    deadline=deadline,
                )
            )

        pending = PendingWrite(
            self,
            future,
            item,
            started,
        )

        # The operation deadline still controls
        # transmission and physical execution.
        #
        # Additional settlement time is only for
        # reporting the terminal outcome safely.
        remaining = max(
            0.0,
            deadline - time.monotonic(),
        )

        try:
            return pending.result(
                timeout=(
                    remaining
                    + self._close_timeout
                )
            )

        except FutureTimeout:
            # Completion is not yet available.
            # Do not claim rejection or release
            # admission capacity prematurely.
            raise WritePendingError(
                pending
            ) from None
    def _subscription_call(
        self,
        session,
        factory,
        *,
        counted=True,
        cancel_on_interrupt=False,
    ):
        """Bridge subscription work onto the owning loop.

        Creation, registration and inspection use
        ordinary bounded runtime admission.

        A consumer wait bypasses normal admission
        capacity. The synchronous subscription
        handle enforces one waiter per subscription.

        Closure also bypasses capacity so it can
        release blocked consumers during saturation.

        Only delivery waits opt into interrupt cancellation.
        Registration, closure and communication operations keep
        their existing outcome-preserving bridge behavior.
        """

        self._check_thread()

        task = None
        interrupted = False

        async def delivery():
            nonlocal task
            task = asyncio.current_task()
            if interrupted:
                raise asyncio.CancelledError
            return await factory()

        def cancel_delivery():
            nonlocal interrupted
            # Runs on the owning loop, including when the scheduled
            # bridge job has not yet entered its coroutine.
            interrupted = True
            if task is not None and not task.done():
                task.cancel()

        with self._lock:
            self._check_open_locked()

            if (
                session not in self._sessions
                or self._sessions[session] is not None
            ):
                raise DriverClosed(
                    "SRTP session is closing "
                    "or no longer registered"
                )

            future = self._schedule_locked(
                delivery if cancel_on_interrupt else factory,
                counted=counted,
            )

        # A consumer's optional timeout is enforced on the loop.
        try:
            return future.result()
        except KeyboardInterrupt:
            if cancel_on_interrupt and not future.done():
                # Keep the synchronous consumer lock held until the
                # loop-side wait has exited, including its finally.
                while not future.done():
                    try:
                        self._loop.call_soon_threadsafe(cancel_delivery)
                        break
                    except KeyboardInterrupt:
                        continue
                    except RuntimeError:
                        if not future.done():
                            raise
                        break

                while not future.done():
                    try:
                        future.result()
                    except KeyboardInterrupt:
                        # A repeated interrupt must not release the
                        # caller's consumer lock ahead of settlement.
                        continue
                    except Exception:
                        break
            raise

    async def _create_subscription(
        self,
        session,
        plan,
        options,
    ):
        """Create an inactive runtime-owned subscription."""

        from .subscription_manager import (
            SubscriptionManager,
        )

        from .plan_execution import (
            execute_poll_plan,
        )

        session._check_loop()
        session._check_open()

        manager = getattr(
            session,
            "_runtime_subscriptions",
            None,
        )

        if manager is None:
            async def acquire(compiled):
                started = time.monotonic()

                return await execute_poll_plan(
                    session,
                    compiled,
                    started=started,
                    deadline=(
                        started
                        + session.operation_timeout
                    ),
                )

            manager = SubscriptionManager(
                acquire,
                session._check_loop,
            )

            session._runtime_subscriptions = (
                manager
            )

        return manager.create(
            plan,
            options,
        )

    async def _polling_diagnostics(self, session):
        from .value_cache import PollingDiagnostics

        manager = getattr(
            session,
            "_runtime_subscriptions",
            None,
        )

        if manager is None:
            return PollingDiagnostics()

        return manager.diagnostics
    async def _close_session(self, session):
        await session.close()

        with self._lock:
            self._sessions.pop(
                session, None
            )

    def close_session(self, session):
        """Close one session without closing the runtime.

        Closure bypasses normal admission capacity.

        Concurrent close callers share one operation.
        """

        self._check_thread()

        with self._lock:
            closing = self._closing

            if closing:
                future = None

            else:
                if session not in self._sessions:
                    return

                future = self._sessions[session]

                if future is None:
                    future = self._schedule_locked(
                        lambda: self._close_session(
                            session
                        ),
                        counted=False,
                    )

                    self._sessions[session] = (
                        future
                    )

        if closing:
            self._join()
            return

        try:
            future.result(
                timeout=self._close_timeout
            )

        except FutureTimeout as error:
            raise RequestTimeout(
                "Session shutdown did not complete "
                "within the configured deadline"
            ) from error

    async def _shutdown(self):
        """Settle bridge operations and close sessions."""

        # Close sessions before settling bridge jobs.
        #
        # This permits an admitted write to obtain
        # its actual terminal receipt instead of
        # having the bridge discard its outcome.
        with self._lock:
            sessions = tuple(
                self._sessions
            )

        outcomes = await asyncio.gather(
            *(
                session.close()
                for session in sessions
            ),
            return_exceptions=True,
        )

        jobs = tuple(self._jobs)

        if jobs:
            await asyncio.gather(
                *jobs,
                return_exceptions=True,
            )

        with self._lock:
            self._sessions.clear()

        for outcome in outcomes:
            if isinstance(
                outcome, BaseException
            ):
                raise outcome

        await self._loop.shutdown_asyncgens()

    def _shutdown_done(self, task):
        try:
            task.result()

        except BaseException as error:
            with self._lock:
                self._shutdown_error = (
                    _detach_exception(error)
                )

        finally:
            self._loop.stop()

    def _start_shutdown(self):
        task = self._loop.create_task(
            self._shutdown()
        )

        task.add_done_callback(
            self._shutdown_done
        )

    def _join(self):
        self._thread.join(
            timeout=self._close_timeout
        )

        if self._thread.is_alive():
            raise RequestTimeout(
                "Communication runtime shutdown "
                "did not complete within the "
                "configured deadline"
            )

        with self._lock:
            error = self._shutdown_error

        if error is not None:
            raise error

    def close(self):
        """Permanently stop all owned sessions.

        New normal operations are rejected as soon
        as shutdown begins.

        Concurrent close callers wait for the same
        runtime thread to terminate.
        """

        self._check_thread()

        with self._lock:
            if not self._closing:
                self._closing = True

                if self._thread.is_alive():
                    self._loop.call_soon_threadsafe(
                        self._start_shutdown
                    )

        self._join()

    def __enter__(self):
        self._check_thread()

        with self._lock:
            self._check_open_locked()

        return self

    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ):
        self.close()
