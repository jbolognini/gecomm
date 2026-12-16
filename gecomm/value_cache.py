"""Subscription value cache and immutable snapshots.

Cache entries are keyed by complete physical TagSpec,
including datatype and element count.

The owning polling manager serializes access.
This module does not perform communication.
"""

from __future__ import annotations

from dataclasses import dataclass, replace

from .results import Result
from .subscription import _finite_number
from .tags import TagSpec


@dataclass(frozen=True)
class CacheSnapshot:
    """Cached acquisition state at the time of inspection.

    Ages are measured in seconds using a monotonic
    clock. They do not advance on this immutable
    snapshot after it has been returned.

    Latest may be a failed read. Last_good is
    historical data and is never substituted
    automatically for a failed acquisition.
    """

    spec: TagSpec

    latest: Result | None = None
    last_good: Result | None = None

    age: float | None = None
    last_good_age: float | None = None

    def is_fresh(self, max_age):
        """Whether the latest read succeeded recently."""

        limit = _finite_number(
            max_age,
            "Maximum cache age",
        )

        return (
            self.latest is not None
            and self.latest.ok
            and self.age is not None
            and self.age <= limit
        )


@dataclass(frozen=True)
class PollingDiagnostics:
    """Manager-wide polling and cache statistics."""

    active_subscriptions: int = 0
    cached_definitions: int = 0
    populated_definitions: int = 0

    cached_plans: int = 0

    acquisitions_started: int = 0
    acquisitions_completed: int = 0
    acquisitions_cancelled: int = 0
    acquisition_exceptions: int = 0

    acquisitions_with_errors: int = 0

    shared_acquisitions: int = 0

    logical_results: int = 0
    failed_results: int = 0

    planned_transfers: int = 0
    planned_transfers_saved: int = 0

    last_cycle_duration: float = 0.0
    max_cycle_duration: float = 0.0

    last_schedule_lag: float = 0.0
    max_schedule_lag: float = 0.0

    reserved_delivery_positions: int = 0
    reserved_value_elements: int = 0

    closed: bool = False


@dataclass
class _CacheRecord:
    references: int = 0

    latest: Result | None = None
    last_good: Result | None = None

    sampled_at: float | None = None
    good_at: float | None = None


def _with_label(result, label):
    if result is None or result.tag == label:
        return result

    return replace(
        result,
        tag=label,
    )


def _age(now, observed):
    if observed is None:
        return None

    return max(
        0.0,
        now - observed,
    )


class ValueCache:
    """Reference-counted exact typed acquisition cache.

    Only active subscription definitions are retained.

    Distinct interpretations of overlapping memory
    are independent entries. No values are inferred
    from differently typed or sized cached results.
    """

    def __init__(self):
        self._records = {}

    @property
    def definition_count(self):
        return len(self._records)

    @property
    def populated_count(self):
        return sum(
            record.latest is not None
            for record in self._records.values()
        )

    def retain(self, plan):
        for item in plan.items:
            record = self._records.get(
                item.spec
            )

            if record is None:
                record = _CacheRecord()

                self._records[item.spec] = (
                    record
                )

            record.references += 1

    def release(self, plan):
        for item in plan.items:
            record = self._records[
                item.spec
            ]

            record.references -= 1

            if record.references == 0:
                del self._records[item.spec]

    def observe(
        self,
        plan,
        results,
        *,
        sampled_at,
    ):
        """Record acquisition results before delivery.

        sampled_at is the acquisition's monotonic
        start time, including queue residence.

        This provides a conservative age estimate
        without relying on wall-clock adjustments.
        """

        for item, result in zip(
            plan.items,
            results,
        ):
            record = self._records.get(
                item.spec
            )

            if record is None:
                continue

            record.latest = result
            record.sampled_at = sampled_at

            if result.ok:
                record.last_good = result
                record.good_at = sampled_at

    def snapshot(self, plan, *, now):
        """Return results in original logical order."""

        snapshots = []

        for item in plan.items:
            record = self._records[
                item.spec
            ]

            snapshots.append(
                CacheSnapshot(
                    spec=item.spec,
                    latest=_with_label(
                        record.latest,
                        item.label,
                    ),
                    last_good=_with_label(
                        record.last_good,
                        item.label,
                    ),
                    age=_age(
                        now,
                        record.sampled_at,
                    ),
                    last_good_age=_age(
                        now,
                        record.good_at,
                    ),
                )
            )

        return tuple(snapshots)