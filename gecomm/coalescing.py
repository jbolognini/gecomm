"""Offline composition of compatible read plans.

This module does not own network communication,
logical admission, caller deadlines or cancellation.

The scheduler determines which callers may share
an acquisition before invoking plan composition.
"""

from __future__ import annotations

from dataclasses import dataclass

from .exceptions import ConfigurationError
from .planner import ReadPlan, _compile_items


DEFAULT_MAX_CALLERS = 32
DEFAULT_MAX_REQUESTS = 4096


@dataclass(frozen=True)
class CallerSlice:
    """Original logical result positions for one caller."""

    start: int
    stop: int

    @property
    def count(self):
        return self.stop - self.start


@dataclass(frozen=True)
class CombinedRead:
    """Immutable combined plan and caller mappings."""

    plan: ReadPlan
    callers: tuple[CallerSlice, ...]
    source_transfers: int

    @property
    def caller_count(self):
        return len(self.callers)

    @property
    def transfers_saved(self):
        return (
            self.source_transfers
            - self.plan.transfer_count
        )

    def partition(self, results):
        """Restore original result groups.

        Acquisition results must correspond to the
        combined plan's original logical item order.

        This does not adjust individual caller timing
        or deadline metadata. That belongs to the
        scheduler integration.
        """

        results = tuple(results)

        if len(results) != self.plan.request_count:
            raise ConfigurationError(
                "Combined result count mismatch"
            )

        return tuple(
            results[caller.start:caller.stop]
            for caller in self.callers
        )


def _positive_limit(value, name):
    if type(value) is not int or value <= 0:
        raise ConfigurationError(
            f"{name} must be a positive integer"
        )


def compatibility_key(plan):
    """Return the initial coalescing compatibility key.

    Failure isolation is deliberately excluded.

    Combining independent fallback budgets would
    otherwise change their failure semantics.
    """

    if not isinstance(plan, ReadPlan):
        raise ConfigurationError(
            "Expected a compiled ReadPlan"
        )

    if plan.fallback_reads or plan.fallback_statuses:
        return None

    return (
        plan.max_payload,
        plan.merge_gap_bytes,
    )


def combine_plans(
    *plans,
    max_callers=DEFAULT_MAX_CALLERS,
    max_requests=DEFAULT_MAX_REQUESTS,
):
    """Compose compatible plans without parsing addresses.

    Caller limits constrain the size of one combined
    acquisition, not the session's admission capacity.

    This function assumes the input plans were created
    by the normal validated compiler.

    No network operations occur.
    """

    _positive_limit(
        max_callers, "max_callers"
    )

    _positive_limit(
        max_requests, "max_requests"
    )

    if not plans:
        raise ConfigurationError(
            "At least one read plan is required"
        )

    if len(plans) > max_callers:
        raise ConfigurationError(
            "Combined caller limit exceeded"
        )

    key = compatibility_key(plans[0])

    if key is None:
        raise ConfigurationError(
            "Failure-isolation plans cannot "
            "currently be coalesced"
        )

    for plan in plans:
        if compatibility_key(plan) != key:
            raise ConfigurationError(
                "Incompatible read planning policies"
            )

    total = sum(
        plan.request_count
        for plan in plans
    )

    if total > max_requests:
        raise ConfigurationError(
            "Combined logical request limit exceeded"
        )

    items = []
    callers = []

    for plan in plans:
        start = len(items)

        items.extend(plan.items)

        callers.append(
            CallerSlice(
                start=start,
                stop=len(items),
            )
        )

    source_transfers = sum(
        plan.transfer_count
        for plan in plans
    )

    # Reuse the existing plan for one caller.
    if len(plans) == 1:
        combined = plans[0]

    else:
        combined = _compile_items(
            tuple(items),
            max_payload=key[0],
            merge_gap_bytes=key[1],
        )

    return CombinedRead(
        plan=combined,
        callers=tuple(callers),
        source_transfers=source_transfers,
    )