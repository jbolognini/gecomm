"""Immutable physical read planning.

Compile application requests into optimized physical
memory transfers without opening a PLC connection.

The planner is independent of sockets, session state,
sequence allocation, and application scheduling.

Word-oriented ranges use physical word addresses.
Discrete ranges are aligned to physical memory bytes.

Original application element boundaries are retained
when splitting or combining physical transfers.
"""

from __future__ import annotations

from dataclasses import dataclass, replace

from .exceptions import (
    AddressError,
    ConfigurationError,
    DataTypeError,
    ProtocolError,
)

from .execution import (
    ReadItem,
    plan_transfers,
    prepare_reads,
    status_from_error,
)

from .protocol import (
    DEFAULT_MAX_PAYLOAD,
    DiscreteRead,
    WordRead,
)


@dataclass(frozen=True)
class ReadFragment:
    """Map part of a physical transfer to one result.

    item_index identifies the original application
    request, including duplicate request positions.

    element_offset is the zero-based destination
    offset in the reconstructed application array.

    start and stop describe the requested physical
    range using native memory units.

    stop is exclusive.
    """

    item_index: int
    element_offset: int
    element_count: int
    start: int
    stop: int


@dataclass(frozen=True)
class ReadBlock:
    """One physical read with immutable result mappings."""

    transfer: WordRead | DiscreteRead
    fragments: tuple[ReadFragment, ...]

    @property
    def area(self):
        return self.transfer.area

    @property
    def payload_size(self):
        return self.transfer.payload_size


@dataclass(frozen=True)
class PlanStatistics:
    """Estimated successful-path physical read cost.

    Counts exclude initialization, retries and
    connection recovery.
    """

    logical_requests: int
    valid_requests: int
    invalid_requests: int

    unoptimized_transfers: int
    optimized_transfers: int

    unoptimized_payload_bytes: int
    optimized_payload_bytes: int

    @property
    def transfers_saved(self):
        return (
            self.unoptimized_transfers
            - self.optimized_transfers
        )

    @property
    def transfer_reduction(self):
        if not self.unoptimized_transfers:
            return 0.0

        return (
            self.transfers_saved
            / self.unoptimized_transfers
        )


@dataclass(frozen=True)
class ReadPlan:
    """Reusable immutable read compilation.

    The plan contains no connection-specific state.

    Physical block order is deterministic, but may
    differ from original application request order.

    Result fragments preserve original request
    ordering, data types, and array element offsets.

    Plans remain compatible only with sessions whose
    physical capabilities satisfy their requirements.
    """

    items: tuple[ReadItem, ...]
    blocks: tuple[ReadBlock, ...]

    max_payload: int
    merge_gap_bytes: int

    statistics: PlanStatistics
    fallback_reads: int = 0
    fallback_statuses: tuple[tuple[int, int], ...] = ()

    @property
    def request_count(self):
        return len(self.items)

    @property
    def transfer_count(self):
        return len(self.blocks)


@dataclass(frozen=True)
class _Span:
    """Intermediate physical range.

    For discrete memory, start and stop are aligned
    to complete physical bytes using bit addresses.

    For word memory, they are ordinary word addresses.
    """

    area: str
    discrete: bool
    start: int
    stop: int
    fragment: ReadFragment


def _validate_options(
    max_payload,
    merge_gap_bytes,
):
    if (
        type(max_payload) is not int
        or not 1 <= max_payload <= DEFAULT_MAX_PAYLOAD
    ):
        raise ConfigurationError(
            "Invalid planner payload limit"
        )

    if (
        type(merge_gap_bytes) is not int
        or not 0 <= merge_gap_bytes <= DEFAULT_MAX_PAYLOAD
    ):
        raise ConfigurationError(
            "merge_gap_bytes must be an integer "
            "between 0 and 1024"
        )


def _validate_fallback(
    fallback_reads,
    fallback_statuses,
):
    """Validate an explicitly enabled fallback policy."""

    if (
        type(fallback_reads) is not int
        or not 0 <= fallback_reads <= 64
    ):
        raise ConfigurationError(
            "fallback_reads must be an integer "
            "between 0 and 64"
        )

    if not isinstance(
        fallback_statuses, (tuple, list)
    ):
        raise ConfigurationError(
            "fallback_statuses must contain "
            "major/minor status pairs"
        )

    normalized = []

    for pair in fallback_statuses:
        if (
            not isinstance(pair, (tuple, list))
            or len(pair) != 2
            or any(
                type(value) is not int
                or not 0 <= value <= 255
                for value in pair
            )
            or tuple(pair) == (0, 0)
        ):
            raise ConfigurationError(
                "Invalid fallback service status pair"
            )

        normalized.append(tuple(pair))

    if bool(fallback_reads) != bool(normalized):
        raise ConfigurationError(
            "Fallback requires both a positive "
            "read budget and explicit service statuses"
        )

    return tuple(sorted(set(normalized)))
def _range_bytes(
    discrete,
    start,
    stop,
):
    if discrete:
        return (stop - start) // 8

    return (stop - start) * 2


def _make_block(
    area,
    discrete,
    start,
    stop,
    fragments,
):
    if discrete:
        transfer = DiscreteRead(
            area,
            start,
            stop - start,
        )

    else:
        transfer = WordRead(
            area,
            start,
            stop - start,
        )

    return ReadBlock(
        transfer=transfer,
        fragments=tuple(fragments),
    )


def _collect_spans(
    items,
    max_payload,
):
    """Validate complete items before contributing spans.

    An invalid logical request must not contribute
    partially valid physical transfers.
    """

    validated = list(items)

    spans = []

    baseline_bytes = 0

    for index, item in enumerate(items):
        if item.error is not None:
            continue

        spec = item.spec

        candidate_spans = []

        candidate_bytes = 0

        element_offset = 0

        try:
            for transfer, elements in plan_transfers(
                spec,
                max_payload,
            ):
                discrete = isinstance(
                    transfer, DiscreteRead
                )

                fragment = ReadFragment(
                    item_index=index,
                    element_offset=element_offset,
                    element_count=elements,
                    start=transfer.start,
                    stop=transfer.start + transfer.count,
                )

                if discrete:
                    start = transfer.aligned_start
                    stop = transfer.aligned_stop

                else:
                    start = fragment.start
                    stop = fragment.stop

                candidate_spans.append(
                    _Span(
                        area=transfer.area,
                        discrete=discrete,
                        start=start,
                        stop=stop,
                        fragment=fragment,
                    )
                )

                candidate_bytes += (
                    transfer.payload_size
                )

                element_offset += elements

        except (
            AddressError,
            ConfigurationError,
            DataTypeError,
        ) as error:
            validated[index] = replace(
                item,
                error=status_from_error(error),
            )

            continue

        spans.extend(candidate_spans)

        baseline_bytes += candidate_bytes

    return (
        tuple(validated),
        spans,
        baseline_bytes,
    )


def _merge_spans(
    spans,
    max_payload,
    merge_gap_bytes,
):
    """Greedily combine compatible complete spans.

    Never split an existing application fragment
    merely to fill a physical transfer.

    This preserves multiword value boundaries.

    The algorithm is deterministic and intentionally
    conservative rather than globally optimal.
    """

    ordered = sorted(
        spans,
        key=lambda span: (
            span.area,
            span.start,
            span.stop,
            span.fragment.item_index,
            span.fragment.element_offset,
        ),
    )

    blocks = []

    current = None

    fragments = []

    for span in ordered:
        if current is None:
            current = (
                span.area,
                span.discrete,
                span.start,
                span.stop,
            )

            fragments = [
                span.fragment
            ]

            continue

        area, discrete, start, stop = current

        compatible = (
            area == span.area
            and discrete == span.discrete
        )

        if compatible:
            gap_units = max(
                0,
                span.start - stop,
            )

            gap_bytes = (
                gap_units // 8
                if discrete
                else gap_units * 2
            )

            merged_stop = max(
                stop,
                span.stop,
            )

            merged_size = _range_bytes(
                discrete,
                start,
                merged_stop,
            )

            compatible = (
                gap_bytes <= merge_gap_bytes
                and merged_size <= max_payload
            )

        if compatible:
            current = (
                area,
                discrete,
                start,
                merged_stop,
            )

            fragments.append(
                span.fragment
            )

            continue

        blocks.append(
            _make_block(
                area,
                discrete,
                start,
                stop,
                fragments,
            )
        )

        current = (
            span.area,
            span.discrete,
            span.start,
            span.stop,
        )

        fragments = [
            span.fragment
        ]

    if current is not None:
        blocks.append(
            _make_block(
                *current,
                fragments,
            )
        )

    return tuple(blocks)


def compile_read(
    *requests,
    dtype=None,
    count=None,
    max_payload=DEFAULT_MAX_PAYLOAD,
    merge_gap_bytes=0,
    fallback_reads=0,
    fallback_statuses=(),
    catalog=None,
):
    """Compile physical references into a reusable plan.

    The default policy combines overlapping,
    duplicate and adjacent physical ranges without
    reading additional unrequested gap bytes.

    Discrete memory always uses physical byte
    alignment, even when only one bit is requested.

    merge_gap_bytes optionally permits small gaps
    between requested physical ranges.

    No network communication occurs.
    """

    _validate_options(
        max_payload,
        merge_gap_bytes,
    )

    fallback_statuses = _validate_fallback(
        fallback_reads,
        fallback_statuses,
    )
    items = prepare_reads(
        requests,
        dtype=dtype,
        count=count,
        catalog=catalog,
    )

    return _compile_items(
        items,
        max_payload=max_payload,
        merge_gap_bytes=merge_gap_bytes,
        fallback_reads=fallback_reads,
        fallback_statuses=fallback_statuses,
    )


def _compile_items(
    items,
    *,
    max_payload,
    merge_gap_bytes,
    fallback_reads=0,
    fallback_statuses=(),
):
    """Compile already normalized immutable read items.

    Internal entry point used by plan composition.

    Callers must validate planner options before
    invoking this function.
    """

    items, spans, baseline_bytes = _collect_spans(
        items,
        max_payload,
    )

    blocks = _merge_spans(
        spans,
        max_payload,
        merge_gap_bytes,
    )

    valid = sum(
        item.error is None
        for item in items
    )

    statistics = PlanStatistics(
        logical_requests=len(items),
        valid_requests=valid,
        invalid_requests=len(items) - valid,
        unoptimized_transfers=len(spans),
        optimized_transfers=len(blocks),
        unoptimized_payload_bytes=baseline_bytes,
        optimized_payload_bytes=sum(
            block.payload_size
            for block in blocks
        ),
    )

    return ReadPlan(
        items=items,
        blocks=blocks,
        max_payload=max_payload,
        merge_gap_bytes=merge_gap_bytes,
        statistics=statistics,
        fallback_reads=fallback_reads,
        fallback_statuses=fallback_statuses,
    )


def isolation_blocks(block: ReadBlock):
    """Recover original requested physical footprints.

    Duplicate footprints share one fallback read.

    Unlike the original optimized block, these
    ranges do not include optional gap bytes.

    Multiword elements remain intact.

    Discrete footprints retain required physical
    byte alignment.

    This does not recursively split an individual
    application fragment into smaller pieces.
    """

    transfer = block.transfer

    discrete = isinstance(
        transfer, DiscreteRead
    )

    groups = {}

    for fragment in block.fragments:
        start = fragment.start
        stop = fragment.stop

        if discrete:
            start = (
                ((start - 1) // 8) * 8
                + 1
            )

            stop = (
                ((stop - 1 + 7) // 8) * 8
                + 1
            )

        groups.setdefault(
            (start, stop), []
        ).append(fragment)

    return tuple(
        _make_block(
            transfer.area,
            discrete,
            start,
            stop,
            groups[(start, stop)],
        )
        for start, stop in sorted(groups)
    )
def decode_fragment(
    plan: ReadPlan,
    block: ReadBlock,
    fragment: ReadFragment,
    payload: bytes,
):
    """Decode one fragment from an acquired block.

    Returns a tuple of application elements even
    when the fragment contains one element.

    The eventual execution layer assembles these
    elements using item_index and element_offset.

    Physical payload bytes are independent of the
    requested application interpretation.
    """

    if not isinstance(
        payload,
        (bytes, bytearray, memoryview),
    ):
        raise ProtocolError(
            "Read block payload must be bytes-like"
        )

    payload = bytes(payload)

    if len(payload) != block.payload_size:
        raise ProtocolError(
            "Read block payload length mismatch"
        )

    item = plan.items[
        fragment.item_index
    ]

    spec = item.spec

    transfer = block.transfer

    if (
        fragment.start < transfer.start
        or fragment.stop
        > transfer.start + transfer.count
    ):
        raise ProtocolError(
            "Read fragment lies outside its block"
        )

    if isinstance(transfer, DiscreteRead):
        relative = (
            fragment.start
            - transfer.start
        )

        first_byte, shift = divmod(
            relative, 8
        )

        size = (
            shift
            + fragment.element_count
            + 7
        ) // 8

        encoded = payload[
            first_byte:first_byte + size
        ]

        packed = int.from_bytes(
            encoded, "little"
        )

        mask = (
            1 << fragment.element_count
        ) - 1

        normalized = (
            (packed >> shift)
            & mask
        )

        encoded = normalized.to_bytes(
            (fragment.element_count + 7) // 8,
            "little",
        )

    else:
        offset = (
            fragment.start
            - transfer.start
        ) * 2

        size = (
            fragment.stop
            - fragment.start
        ) * 2

        encoded = payload[
            offset:offset + size
        ]

    return spec.data_type.decode_array(
        encoded,
        fragment.element_count,
    )