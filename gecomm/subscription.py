"""Client-managed subscription configuration and delivery.

This module owns no sockets, polling tasks or PLC
state. Acquisition and consumer delivery are separate.

Delivery buffers are confined to one asyncio loop.
"""

from __future__ import annotations

import asyncio
import math

from collections import deque
from dataclasses import dataclass
from enum import Enum

from .exceptions import (
    ConcurrencyError,
    ConfigurationError,
    DriverClosed,
)

from .results import Result


class DeliveryMode(str, Enum):
    LATEST = "latest"
    FIFO = "fifo"


class OverflowPolicy(str, Enum):
    DROP_OLDEST = "drop_oldest"
    DROP_NEWEST = "drop_newest"


def _finite_number(
    value,
    name,
    *,
    positive=False,
):
    try:
        valid = (
            type(value) in (int, float)
            and math.isfinite(value)
            and (
                value > 0
                if positive
                else value >= 0
            )
        )

    except OverflowError:
        valid = False

    if not valid:
        raise ConfigurationError(
            f"{name} must be finite and "
            + (
                "positive"
                if positive
                else "nonnegative"
            )
        )

    return float(value)


@dataclass(frozen=True)
class SubscriptionOptions:
    """Immutable client-side polling and delivery policy.

    Interval and deadband use seconds and absolute
    application value units, respectively.
    """

    interval: float = 1.0
    changes_only: bool = True
    deadband: float = 0.0

    delivery: DeliveryMode = DeliveryMode.LATEST
    capacity: int = 1

    overflow: OverflowPolicy = (
        OverflowPolicy.DROP_OLDEST
    )

    def __post_init__(self):
        interval = _finite_number(
            self.interval,
            "Subscription interval",
            positive=True,
        )

        deadband = _finite_number(
            self.deadband,
            "Subscription deadband",
        )

        if type(self.changes_only) is not bool:
            raise ConfigurationError(
                "changes_only must be a Boolean"
            )

        try:
            delivery = DeliveryMode(
                self.delivery
            )

            overflow = OverflowPolicy(
                self.overflow
            )

        except (ValueError, TypeError) as error:
            raise ConfigurationError(
                "Invalid subscription delivery "
                "or overflow policy"
            ) from error

        if (
            type(self.capacity) is not int
            or not 1 <= self.capacity <= 4096
        ):
            raise ConfigurationError(
                "Subscription capacity must "
                "be between 1 and 4096 batches"
            )

        if delivery == DeliveryMode.LATEST:
            if (
                self.capacity != 1
                or overflow
                != OverflowPolicy.DROP_OLDEST
            ):
                raise ConfigurationError(
                    "Latest delivery has one "
                    "consolidated pending batch"
                )

        object.__setattr__(
            self, "interval", interval
        )

        object.__setattr__(
            self, "deadband", deadband
        )

        object.__setattr__(
            self, "delivery", delivery
        )

        object.__setattr__(
            self, "overflow", overflow
        )


@dataclass(frozen=True)
class SubscriptionDiagnostics:
    """Snapshot of consumer delivery statistics."""

    samples: int = 0
    observed_results: int = 0

    filtered_results: int = 0

    accepted_results: int = 0

    delivered_batches: int = 0
    delivered_results: int = 0

    dropped_batches: int = 0
    dropped_results: int = 0

    consolidated_results: int = 0

    pending_batches: int = 0
    pending_results: int = 0

    closed: bool = False


def _is_nan(value):
    return (
        type(value) is float
        and math.isnan(value)
    )


def _value_changed(
    previous,
    current,
    deadband,
):
    """Absolute deadband for numeric application values."""

    if isinstance(previous, tuple):
        if not isinstance(current, tuple):
            return True

        if len(previous) != len(current):
            return True

        return any(
            _value_changed(
                old,
                new,
                deadband,
            )
            for old, new in zip(
                previous,
                current,
            )
        )

    if type(previous) is not type(current):
        return True

    # Treat stable NaN as unchanged. Transitions
    # between finite values and NaN are changes.
    if _is_nan(previous):
        return not _is_nan(current)

    if _is_nan(current):
        return True

    if previous == current:
        return False

    # Boolean transitions must never be suppressed
    # by a numeric deadband.
    if type(previous) is bool:
        return True

    if type(previous) in (int, float):
        if type(previous) is float:
            if (
                not math.isfinite(previous)
                or not math.isfinite(current)
            ):
                return True

        return (
            abs(current - previous)
            > deadband
        )

    return True


def _status_key(result):
    """Meaningful communication state, without timing."""

    return (
        result.quality,
        result.status.code,
        result.status.major,
        result.status.minor,
    )


def _result_changed(
    previous,
    current,
    options,
):
    if previous is None:
        return True

    if not options.changes_only:
        return True

    if (
        previous.tag,
        previous.type,
        previous.address,
    ) != (
        current.tag,
        current.type,
        current.address,
    ):
        return True

    # Error-state transitions are delivered even
    # when the PLC value itself is unchanged.
    if (
        _status_key(previous)
        != _status_key(current)
    ):
        return True

    if not current.ok:
        return False

    return _value_changed(
        previous.value,
        current.value,
        options.deadband,
    )


class SubscriptionBuffer:
    """Bounded delivery buffer for one subscriber.

    Each publication contains a complete acquisition
    in fixed logical request order.

    Pending changes are keyed by request position,
    not tag name. Duplicate labels and physical
    aliases remain independent logical requests.

    One consumer may wait for the next batch.
    Producers never wait for consumer processing.
    """

    def __init__(
        self,
        request_count,
        options=None,
    ):
        if (
            type(request_count) is not int
            or not 1 <= request_count <= 4096
        ):
            raise ConfigurationError(
                "Subscription request count must "
                "be between 1 and 4096"
            )

        if options is None:
            options = SubscriptionOptions()

        if not isinstance(
            options,
            SubscriptionOptions,
        ):
            raise ConfigurationError(
                "Expected SubscriptionOptions"
            )

        self._request_count = request_count
        self._options = options

        self._loop = None
        self._ready = asyncio.Event()

        self._closed = False
        self._reading = False

        self._baseline = (
            [None] * request_count
        )

        self._latest = {}
        self._fifo = deque()

        self._samples = 0
        self._observed = 0
        self._filtered = 0
        self._accepted = 0

        self._delivered_batches = 0
        self._delivered_results = 0

        self._dropped_batches = 0
        self._dropped_results = 0

        self._consolidated = 0

    @property
    def options(self):
        return self._options

    @property
    def closed(self):
        return self._closed

    @property
    def request_count(self):
        return self._request_count

    def _check_loop(self):
        loop = asyncio.get_running_loop()

        if self._loop is None:
            self._loop = loop

        elif self._loop is not loop:
            raise ConcurrencyError(
                "Subscription buffer belongs "
                "to another event loop"
            )

        return loop

    def _pending_counts(self):
        if (
            self._options.delivery
            == DeliveryMode.LATEST
        ):
            return (
                int(bool(self._latest)),
                len(self._latest),
            )

        return (
            len(self._fifo),
            sum(
                len(batch)
                for batch in self._fifo
            ),
        )

    @property
    def diagnostics(self):
        batches, results = (
            self._pending_counts()
        )

        return SubscriptionDiagnostics(
            samples=self._samples,
            observed_results=self._observed,
            filtered_results=self._filtered,
            accepted_results=self._accepted,
            delivered_batches=(
                self._delivered_batches
            ),
            delivered_results=(
                self._delivered_results
            ),
            dropped_batches=(
                self._dropped_batches
            ),
            dropped_results=(
                self._dropped_results
            ),
            consolidated_results=(
                self._consolidated
            ),
            pending_batches=batches,
            pending_results=results,
            closed=self._closed,
        )

    def publish(self, results):
        """Accept a complete acquisition without waiting.

        Return the number of accepted change results.

        DROP_NEWEST preserves the previous baseline
        so a rejected change can be offered again
        on the next acquisition.
        """

        self._check_loop()

        if self._closed:
            raise DriverClosed(
                "Subscription is closed"
            )

        results = tuple(results)

        if len(results) != self._request_count:
            raise ConfigurationError(
                "Acquisition result count does "
                "not match the subscription"
            )

        if any(
            not isinstance(result, Result)
            or result.write_outcome is not None
            for result in results
        ):
            raise ConfigurationError(
                "Subscription requires read Results"
            )

        changes = tuple(
            (index, result)
            for index, result in enumerate(results)
            if _result_changed(
                self._baseline[index],
                result,
                self._options,
            )
        )

        self._samples += 1
        self._observed += len(results)
        self._filtered += (
            len(results) - len(changes)
        )

        if not changes:
            return 0

        if (
            self._options.delivery
            == DeliveryMode.LATEST
        ):
            for index, result in changes:
                if index in self._latest:
                    self._consolidated += 1

                self._latest[index] = result

        else:
            if (
                len(self._fifo)
                >= self._options.capacity
            ):
                self._dropped_batches += 1

                if (
                    self._options.overflow
                    == OverflowPolicy.DROP_NEWEST
                ):
                    self._dropped_results += (
                        len(changes)
                    )

                    return 0

                discarded = self._fifo.popleft()

                self._dropped_results += (
                    len(discarded)
                )

            self._fifo.append(changes)

        for index, result in changes:
            self._baseline[index] = result

        self._accepted += len(changes)

        self._ready.set()

        return len(changes)

    def _pop(self):
        if (
            self._options.delivery
            == DeliveryMode.LATEST
        ):
            if not self._latest:
                return None

            results = tuple(
                self._latest[index]
                for index in sorted(self._latest)
            )

            self._latest.clear()

        else:
            if not self._fifo:
                return None

            results = tuple(
                result
                for _, result
                in self._fifo.popleft()
            )

        self._delivered_batches += 1
        self._delivered_results += len(results)

        if not (
            self._latest or self._fifo
        ):
            self._ready.clear()

        return results

    async def get(self):
        """Wait for one batch of immutable Results."""

        self._check_loop()

        if self._reading:
            raise ConcurrencyError(
                "Only one subscription consumer "
                "may wait at a time"
            )

        self._reading = True

        try:
            while True:
                if self._closed:
                    raise StopAsyncIteration

                results = self._pop()

                if results is not None:
                    return results

                await self._ready.wait()

        finally:
            self._reading = False

    def close(self):
        """Discard pending delivery and wake the consumer.

        Closing a buffer does not close the driver.
        The owning subscription manager is responsible
        for stopping acquisition.
        """

        self._check_loop()

        if self._closed:
            return

        self._closed = True

        batches, results = (
            self._pending_counts()
        )

        self._dropped_batches += batches
        self._dropped_results += results

        self._latest.clear()
        self._fifo.clear()
        self._baseline.clear()

        self._ready.set()

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self.get()