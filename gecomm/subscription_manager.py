"""Coordinated client-managed subscription acquisition.

One scheduler per driver coordinates due subscriptions.
Compatible subscriptions share compiled physical reads.

Consumer delivery remains independent of acquisition.
Socket ownership remains with the existing session.
"""

from __future__ import annotations

import asyncio

from collections import OrderedDict

from .coalescing import (
    DEFAULT_MAX_CALLERS,
    DEFAULT_MAX_REQUESTS,
    combine_plans,
    compatibility_key,
)

from .exceptions import (
    ConfigurationError,
    ConcurrencyError,
    DriverClosed,
    GecommError,
    QueueFullError,
)

from .value_cache import (
    PollingDiagnostics,
    ValueCache,
)
from .planner import ReadPlan
from .results import Result

from .subscription import (
    SubscriptionBuffer,
    SubscriptionOptions,
)


MAX_SUBSCRIPTIONS = 64
MAX_BUFFERED_POSITIONS = 65536
MAX_RETAINED_ELEMENTS = 1048576
MAX_SHARED_PLANS = 32
MIN_POLL_INTERVAL = 0.001


class AsyncSubscription:
    """One independently managed polling subscription."""

    def __init__(
        self,
        manager,
        plan,
        options,
    ):
        self._manager = manager
        self._plan = plan

        self._buffer = SubscriptionBuffer(
            plan.request_count,
            options,
        )

        self._started = False
        self._due = None
        self._failure = None

    @property
    def options(self):
        return self._buffer.options

    @property
    def plan(self):
        return self._plan

    @property
    def closed(self):
        return self._buffer.closed

    @property
    def diagnostics(self):
        return self._buffer.diagnostics

    @property
    def failure(self):
        """Unexpected acquisition failure, if any."""

        return self._failure

    def snapshot(self):
        """Inspect cached values without performing a read.

        Requires an active subscription on its
        owning event loop.

        The cache is shared by exact physical
        definitions and preserves caller labels.
        """

        return self._manager.snapshot(self)
    async def start(self):
        """Register without waiting for acquisition."""

        self._manager._check_loop()

        if self.closed:
            raise DriverClosed(
                "Subscription is closed"
            )

        if not self._started:
            self._manager._register(self)

        return self

    async def close(self):
        """Unregister and stop delivery.

        An acquisition shared with another active
        subscription is not cancelled.
        """

        self._manager._check_loop()

        task = self._manager._remove(self)

        if task is not None:
            await asyncio.shield(
                asyncio.gather(
                    task,
                    return_exceptions=True,
                )
            )

    async def get(self):
        """Receive the next immutable update batch."""

        self._manager._check_loop()

        if not self._started and not self.closed:
            raise ConfigurationError(
                "Subscription has not been started"
            )

        try:
            return await self._buffer.get()

        except StopAsyncIteration:
            if self._failure is not None:
                raise GecommError(
                    self._failure
                ) from None

            raise

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self.get()

    async def __aenter__(self):
        return await self.start()

    async def __aexit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ):
        await self.close()


class SubscriptionManager:
    """Coordinate bounded polling on one owning loop.

    Only one polling acquisition is submitted at a
    time, regardless of the number of subscriptions.

    Due compatible subscriptions share acquisitions.
    Different delivery options do not prevent sharing.
    """

    def __init__(
        self,
        acquire,
        check_owner,
    ):
        self._acquire = acquire
        self._check_owner = check_owner

        self._loop = None
        self._closed = False

        # Dict insertion order makes equal-deadline
        # scheduling deterministic.
        self._active = {}

        self._wake = asyncio.Event()

        self._worker = None
        self._batch_task = None
        self._batch_members = ()

        self._close_task = None

        # Bounded cache keyed by group membership.
        # Membership changes invalidate the cache.
        self._shared_plans = OrderedDict()
        self._cache = ValueCache()

        self._acquisitions_started = 0
        self._acquisitions_completed = 0
        self._acquisitions_cancelled = 0
        self._acquisition_exceptions = 0

        self._acquisitions_with_errors = 0
        self._shared_acquisitions = 0

        self._logical_results = 0
        self._failed_results = 0

        self._planned_transfers = 0
        self._planned_transfers_saved = 0

        self._last_cycle_duration = 0.0
        self._max_cycle_duration = 0.0

        self._last_schedule_lag = 0.0
        self._max_schedule_lag = 0.0

    @property
    def closed(self):
        return self._closed

    @property
    def active_count(self):
        return len(self._active)

    @property
    def diagnostics(self):
        self._check_loop()

        return PollingDiagnostics(
            active_subscriptions=len(
                self._active
            ),
            cached_definitions=(
                self._cache.definition_count
            ),
            populated_definitions=(
                self._cache.populated_count
            ),
            cached_plans=len(
                self._shared_plans
            ),
            acquisitions_started=(
                self._acquisitions_started
            ),
            acquisitions_completed=(
                self._acquisitions_completed
            ),
            acquisitions_cancelled=(
                self._acquisitions_cancelled
            ),
            acquisition_exceptions=(
                self._acquisition_exceptions
            ),
            acquisitions_with_errors=(
                self._acquisitions_with_errors
            ),
            shared_acquisitions=(
                self._shared_acquisitions
            ),
            logical_results=(
                self._logical_results
            ),
            failed_results=(
                self._failed_results
            ),
            planned_transfers=(
                self._planned_transfers
            ),
            planned_transfers_saved=(
                self._planned_transfers_saved
            ),
            last_cycle_duration=(
                self._last_cycle_duration
            ),
            max_cycle_duration=(
                self._max_cycle_duration
            ),
            last_schedule_lag=(
                self._last_schedule_lag
            ),
            max_schedule_lag=(
                self._max_schedule_lag
            ),
            reserved_delivery_positions=sum(
                self._positions(subscription)
                for subscription in self._active
            ),
            reserved_value_elements=sum(
                self._elements(subscription)
                for subscription in self._active
            ),
            closed=self._closed,
        )

    def snapshot(self, subscription):
        loop = self._check_loop()

        if subscription.closed:
            raise DriverClosed(
                "Subscription is closed"
            )

        if subscription not in self._active:
            raise ConfigurationError(
                "Subscription has not been started"
            )

        return self._cache.snapshot(
            subscription.plan,
            now=loop.time(),
        )
    def _check_loop(self):
        loop = asyncio.get_running_loop()

        if (
            self._loop is not None
            and self._loop is not loop
        ):
            raise ConcurrencyError(
                "Subscription manager belongs "
                "to another event loop"
            )

        self._check_owner()

        if self._loop is None:
            self._loop = loop

        return loop

    def create(self, plan, options):
        """Create an inactive subscription."""

        if self._closed:
            raise DriverClosed(
                "Subscription manager is closed"
            )

        if not isinstance(plan, ReadPlan):
            raise ConfigurationError(
                "Subscription requires a ReadPlan"
            )

        if not isinstance(
            options,
            SubscriptionOptions,
        ):
            raise ConfigurationError(
                "Expected SubscriptionOptions"
            )

        if not 1 <= plan.request_count <= 4096:
            raise ConfigurationError(
                "Subscription requires between "
                "1 and 4096 logical requests"
            )

        if options.interval < MIN_POLL_INTERVAL:
            raise ConfigurationError(
                "Polling interval must be at "
                "least 0.001 seconds"
            )

        for item in plan.items:
            if item.error is not None:
                raise ConfigurationError(
                    f"Invalid subscription request "
                    f"{item.label!r}: "
                    f"{item.error.error}"
                )

        if not plan.blocks:
            raise ConfigurationError(
                "Subscription has no readable blocks"
            )

        return AsyncSubscription(
            self,
            plan,
            options,
        )

    @staticmethod
    def _positions(subscription):
        return (
            subscription.plan.request_count
            * subscription.options.capacity
        )

    @staticmethod
    def _elements(subscription):
        # Conservative logical element reservation:
        # pending delivery, comparison baseline,
        # latest cached result and last good result.
        #
        # Shared definitions may consume less memory
        # than this reservation.
        return (
            sum(
                item.spec.count
                for item in subscription.plan.items
            )
            * (
                subscription.options.capacity
                + 3
            )
        )
    def _register(self, subscription):
        loop = self._check_loop()

        if self._closed:
            raise DriverClosed(
                "Subscription manager is closed"
            )

        if len(self._active) >= MAX_SUBSCRIPTIONS:
            raise QueueFullError(
                "Active subscription limit reached"
            )

        positions = sum(
            self._positions(active)
            for active in self._active
        )

        if (
            positions
            + self._positions(subscription)
            > MAX_BUFFERED_POSITIONS
        ):
            raise QueueFullError(
                "Subscription delivery budget "
                "exceeded"
            )

        elements = sum(
            self._elements(active)
            for active in self._active
        )

        if (
            elements
            + self._elements(subscription)
            > MAX_RETAINED_ELEMENTS
        ):
            raise QueueFullError(
                "Subscription value element budget "
                "exceeded"
            )

        self._cache.retain(
            subscription.plan
        )
        subscription._started = True
        subscription._due = loop.time()

        self._active[subscription] = None

        self._shared_plans.clear()

        self._wake.set()

        if self._worker is None:
            self._worker = loop.create_task(
                self._run()
            )

            self._worker.add_done_callback(
                self._worker_finished
            )

    def _remove(self, subscription):
        """Remove registration without an await boundary."""

        subscription._buffer.close()

        if subscription in self._active:
            del self._active[subscription]
            self._cache.release(
                subscription.plan
            )

            self._shared_plans.clear()

            self._wake.set()

        task = self._batch_task

        if (
            task is not None
            and subscription in self._batch_members
            and not task.done()
            and not any(
                member in self._active
                for member in self._batch_members
            )
        ):
            # No remaining consumer needs the
            # acquisition. Cancellation follows
            # the existing session's read policy.
            task.cancel()

            return task

        return None

    def _fail(self, subscription, error):
        subscription._failure = (
            "Subscription acquisition failed: "
            f"{type(error).__name__}: {error}"
        )

        self._remove(subscription)

    def _worker_finished(self, task):
        """Observe unexpected scheduler termination."""

        error = None

        if not task.cancelled():
            error = task.exception()

        if not self._closed:
            if error is None:
                error = RuntimeError(
                    "Polling scheduler stopped"
                )

            self._closed = True

            for subscription in tuple(
                self._active
            ):
                self._fail(
                    subscription,
                    error,
                )

    def _select_group(self, now):
        """Choose a bounded compatible due group."""

        due = sorted(
            (
                subscription
                for subscription in self._active
                if subscription._due <= now
            ),
            key=lambda subscription: (
                subscription._due
            ),
        )

        if not due:
            return ()

        first = due[0]
        key = compatibility_key(first.plan)

        if key is None:
            return (first,)

        group = [first]
        count = first.plan.request_count

        for candidate in due[1:]:
            if len(group) >= DEFAULT_MAX_CALLERS:
                break

            if (
                compatibility_key(candidate.plan)
                != key
            ):
                continue

            candidate_count = (
                candidate.plan.request_count
            )

            if (
                count + candidate_count
                > DEFAULT_MAX_REQUESTS
            ):
                continue

            group.append(candidate)

            count += candidate_count

        # Canonical membership order makes cache
        # reuse independent of minor due-time
        # differences among group members.
        selected = set(group)

        return tuple(
            member
            for member in self._active
            if member in selected
        )

    def _plan_for(self, group):
        if len(group) == 1:
            return group[0].plan

        combined = self._shared_plans.get(
            group
        )

        if combined is None:
            combined = combine_plans(
                *(
                    member.plan
                    for member in group
                )
            ).plan

            self._shared_plans[group] = (
                combined
            )

            if (
                len(self._shared_plans)
                > MAX_SHARED_PLANS
            ):
                self._shared_plans.popitem(
                    last=False
                )

        else:
            self._shared_plans.move_to_end(
                group
            )

        return combined

    async def _acquire_group(
        self,
        group,
    ):
        plan = self._plan_for(group)

        self._planned_transfers += (
            plan.transfer_count
        )

        self._planned_transfers_saved += max(
            0,
            sum(
                member.plan.transfer_count
                for member in group
            )
            - plan.transfer_count,
        )

        results = await self._acquire(plan)

        if isinstance(results, Result):
            results = (results,)

        else:
            results = tuple(results)

        if len(results) != plan.request_count:
            raise ConfigurationError(
                "Shared acquisition returned "
                "an incorrect result count"
            )

        if any(
            not isinstance(result, Result)
            or result.write_outcome is not None
            for result in results
        ):
            raise ConfigurationError(
                "Shared acquisition requires "
                "read Results"
            )

        return results

    async def _wait_until_due(self):
        self._wake.clear()

        if not self._active:
            await self._wake.wait()
            return

        due = min(
            subscription._due
            for subscription in self._active
        )

        delay = due - self._loop.time()

        if delay <= 0:
            return

        try:
            await asyncio.wait_for(
                self._wake.wait(),
                delay,
            )

        except asyncio.TimeoutError:
            pass

    async def _run(self):
        loop = self._loop

        while not self._closed:
            now = loop.time()

            group = self._select_group(now)

            if not group:
                await self._wait_until_due()
                continue

            started = loop.time()
            self._acquisitions_started += 1

            if len(group) > 1:
                self._shared_acquisitions += 1

            self._last_schedule_lag = max(
                0.0,
                max(
                    started - member._due
                    for member in group
                ),
            )

            self._max_schedule_lag = max(
                self._max_schedule_lag,
                self._last_schedule_lag,
            )

            self._batch_members = group

            task = loop.create_task(
                self._acquire_group(group)
            )

            self._batch_task = task

            try:
                results = await task

            except asyncio.CancelledError:
                self._acquisitions_cancelled += 1

                if self._closed:
                    raise

                # The final interested subscriber
                # departed during this acquisition.
                # New registrations remain usable.
                continue

            except Exception as error:
                self._acquisition_exceptions += 1

                for subscription in group:
                    if subscription in self._active:
                        self._fail(
                            subscription,
                            error,
                        )

                continue

            finally:
                self._batch_task = None
                self._batch_members = ()

                self._last_cycle_duration = (
                    loop.time() - started
                )

                self._max_cycle_duration = max(
                    self._max_cycle_duration,
                    self._last_cycle_duration,
                )

            finished = loop.time()

            self._acquisitions_completed += 1

            failures = sum(
                not result.ok
                for result in results
            )

            self._logical_results += len(
                results
            )

            self._failed_results += failures

            if failures:
                self._acquisitions_with_errors += 1

            offset = 0

            for subscription in group:
                count = (
                    subscription.plan.request_count
                )

                batch = results[
                    offset:offset + count
                ]

                offset += count

                if subscription not in self._active:
                    continue

                try:
                    # Cache all acquisitions, even
                    # when delivery filters every
                    # result in this batch.
                    self._cache.observe(
                        subscription.plan,
                        batch,
                        sampled_at=started,
                    )

                    subscription._buffer.publish(
                        batch
                    )

                except Exception as error:
                    self._fail(
                        subscription,
                        error,
                    )

                    continue

                # Start-to-start scheduling aligns
                # subscriptions acquired together.
                # Overruns skip catch-up bursts.
                due = (
                    started
                    + subscription.options.interval
                )

                if due <= finished:
                    due = (
                        finished
                        + subscription.options.interval
                    )

                subscription._due = due

    async def _drain(self, worker):
        if worker is not None:
            await asyncio.gather(
                worker,
                return_exceptions=True,
            )

    async def close(self):
        """Stop polling and reject further registration."""

        loop = self._check_loop()

        if self._close_task is None:
            self._closed = True

            for subscription in tuple(
                self._active
            ):
                self._remove(subscription)

            self._shared_plans.clear()

            worker = self._worker

            if (
                worker is not None
                and not worker.done()
            ):
                worker.cancel()

            self._close_task = loop.create_task(
                self._drain(worker)
            )

        await asyncio.shield(
            self._close_task
        )