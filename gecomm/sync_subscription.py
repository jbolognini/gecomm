"""Synchronous facade over asynchronous subscriptions.

Polling, delivery buffers and cache state remain
owned by the communication runtime's asyncio loop.

Blocking consumers do not create polling threads
or occupy ordinary communication admission slots.
"""

from __future__ import annotations

import asyncio
import threading

from .exceptions import (
    ConcurrencyError,
    DriverClosed,
    RequestTimeout,
)

from .subscription import _finite_number


class SyncSubscription:
    """Blocking subscription handle for SrtpDriver.

    Registration is explicit through start() or
    context manager entry.

    One consumer may wait for updates at a time.
    Another thread may close the subscription
    while that consumer is waiting.
    """

    def __init__(
        self,
        runtime,
        session,
        subscription,
    ):
        self._runtime = runtime
        self._session = session
        self._subscription = subscription

        self._consumer_lock = threading.Lock()
        self._close_lock = threading.Lock()

        # These objects are immutable and safe
        # to inspect without crossing threads.
        self._plan = subscription.plan
        self._options = subscription.options

    @property
    def plan(self):
        return self._plan

    @property
    def options(self):
        return self._options

    async def _inspect(self, name):
        return getattr(
            self._subscription,
            name,
        )

    @property
    def closed(self):
        try:
            return self._runtime._subscription_call(
                self._session,
                lambda: self._inspect("closed"),
            )

        except DriverClosed:
            return True

    @property
    def diagnostics(self):
        """Retrieve immutable delivery diagnostics."""

        return self._runtime._subscription_call(
            self._session,
            lambda: self._inspect(
                "diagnostics"
            ),
        )

    @property
    def failure(self):
        """Retrieve any unexpected acquisition failure."""

        return self._runtime._subscription_call(
            self._session,
            lambda: self._inspect("failure"),
        )

    async def _snapshot(self):
        return self._subscription.snapshot()

    def snapshot(self):
        """Inspect the shared polling cache."""

        return self._runtime._subscription_call(
            self._session,
            self._snapshot,
        )

    def start(self):
        """Register the subscription."""

        self._runtime._subscription_call(
            self._session,
            self._subscription.start,
        )

        return self

    async def _get(self, timeout):
        if timeout is None:
            return await self._subscription.get()

        try:
            return await asyncio.wait_for(
                self._subscription.get(),
                timeout,
            )

        except asyncio.TimeoutError as error:
            raise RequestTimeout(
                "Subscription update wait expired"
            ) from error

    def get(self, timeout=None):
        """Wait for the next immutable update batch.

        Timeout applies to waiting for delivery,
        not to the PLC acquisition interval.

        Expiration does not close the subscription.
        KeyboardInterrupt cancels and settles the delivery wait.
        A batch already consumed concurrently with interruption
        may not be returned to the caller.

        A closed subscription raises StopIteration.
        """

        self._runtime._check_thread()

        if timeout is not None:
            timeout = _finite_number(
                timeout,
                "Subscription wait timeout",
                positive=True,
            )

        if not self._consumer_lock.acquire(
            blocking=False
        ):
            raise ConcurrencyError(
                "Only one subscription consumer "
                "may wait at a time"
            )

        try:
            return self._runtime._subscription_call(
                self._session,
                lambda: self._get(timeout),
                counted=False,
                cancel_on_interrupt=True,
            )

        except (StopAsyncIteration, DriverClosed):
            raise StopIteration from None

        finally:
            self._consumer_lock.release()

    def close(self):
        """Stop delivery and release acquisition interest.

        Closure does not close the driver.

        If session or runtime shutdown has already
        begun, that shutdown owns final cleanup.
        """

        self._runtime._check_thread()

        with self._close_lock:
            try:
                self._runtime._subscription_call(
                    self._session,
                    self._subscription.close,
                    counted=False,
                )

            except DriverClosed:
                pass

    def __iter__(self):
        return self

    def __next__(self):
        return self.get()

    def __enter__(self):
        return self.start()

    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ):
        self.close()
