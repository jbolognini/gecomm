"""Shared typed-read execution engine.

Both public drivers use this module.

Physical transfer splitting is implemented here.
Cross-tag merging and compiled polling plans
are subsequent optimization features.
"""

from __future__ import annotations

import time

from dataclasses import dataclass
from datetime import datetime, timezone

from .addressing import Reference
from .exceptions import (
    AddressError,
    ConfigurationError,
    ConnectionFailed,
    DataTypeError,
    DriverClosed,
    NotConnected,
    OperationCancelled,
    OperationDeadlineExceeded,
    PLCServiceError,
    ProtocolError,
    QueueFullError,
    RequestTimeout,
    TransportError,
)

from .protocol import (
    DiscreteRead,
    WordRead,
)

from .requests import parse_tag

from .results import (
    Result,
    Status,
    StatusCode,
)

from .tags import TagSpec


@dataclass(frozen=True)
class ReadItem:
    """One prepared application read request."""

    label: str
    spec: TagSpec | None
    error: Status | None = None


def prepare_reads(
    requests,
    *,
    dtype=None,
    count=None,
    catalog=None,
):
    """Normalize requests without initiating communication.

    Invalid individual requests remain in the batch
    so output ordering is preserved.
    """

    from .addressing import parse_address
    from .catalog import _validate_catalog

    _validate_catalog(catalog)
    if not requests:
        raise ConfigurationError(
            "At least one read request is required"
        )

    items = []

    for request in requests:
        if isinstance(request, str):
            label = request

        elif isinstance(request, (Reference, TagSpec)):
            label = str(request)

        else:
            label = (
                f"<{type(request).__name__}>"
            )

        try:
            resolved = request

            if (
                catalog is not None
                and isinstance(request, str)
                and not request.strip().startswith("%")
            ):
                symbolic = catalog._resolve_if_known(
                    request
                )

                if symbolic is not None:
                    # Never silently choose between
                    # a physical reference and an
                    # equally named catalog entry.
                    try:
                        physical = parse_address(request)

                    except AddressError:
                        resolved = symbolic

                    else:
                        raise AddressError(
                            f"Ambiguous request {request!r}: "
                            "matches a symbolic name and a "
                            "physical reference. Use "
                            f"{physical} for physical access "
                            "or catalog.resolve(name) for "
                            "explicit symbolic resolution."
                        )

            spec = parse_tag(
                resolved,
                dtype=dtype,
                count=count,
            )

        except (
            AddressError,
            DataTypeError,
        ) as error:

            items.append(
                ReadItem(
                    label=label,
                    spec=None,
                    error=Status(
                        StatusCode.INVALID_REQUEST,
                        str(error),
                    ),
                )
            )

        else:
            items.append(
                ReadItem(
                    label=label,
                    spec=spec,
                )
            )

    return tuple(items)


def plan_transfers(spec, max_payload):
    """Yield physical transfers and element counts.

    Validate the complete logical range before
    yielding the first physical transfer.

    Multiword application values are never split
    across physical reads.

    Discrete transfers account for alignment bytes.
    """

    if not isinstance(spec, TagSpec):
        raise ConfigurationError(
            "Expected a TagSpec"
        )

    if (
        type(max_payload) is not int
        or not 1 <= max_payload <= 1024
    ):
        raise ConfigurationError(
            "Invalid transfer payload limit"
        )

    start = spec.start
    remaining = spec.count

    if spec.reference.is_word:
        if spec.stop > 65537:
            raise AddressError(
                "Requested word range exceeds "
                "the wire address space"
            )

        units = spec.native_units // spec.count

        capacity = max_payload // (units * 2)

        if capacity < 1:
            raise ConfigurationError(
                "Payload limit cannot accommodate "
                "one application element"
            )

        while remaining:
            elements = min(
                remaining, capacity
            )

            words = elements * units

            yield (
                WordRead(
                    spec.area,
                    start,
                    words,
                ),
                elements,
            )

            start += words
            remaining -= elements

    else:
        if spec.stop > 524289:
            raise AddressError(
                "Requested discrete range exceeds "
                "the wire address space"
            )

        while remaining:
            shift = (start - 1) % 8

            capacity = (
                max_payload * 8 - shift
            )

            elements = min(
                remaining, capacity
            )

            yield (
                DiscreteRead(
                    spec.area,
                    start,
                    elements,
                ),
                elements,
            )

            start += elements
            remaining -= elements


def status_from_error(error):
    """Map expected operational failures to status."""

    if isinstance(error, PLCServiceError):
        return Status(
            StatusCode.PLC_ERROR,
            str(error),
            major=error.major,
            minor=error.minor,
        )

    mappings = (
        (AddressError, StatusCode.INVALID_REQUEST),
        (DataTypeError, StatusCode.INVALID_REQUEST),
        (ConfigurationError, StatusCode.INVALID_REQUEST),
        (DriverClosed, StatusCode.CLOSED),
        (QueueFullError, StatusCode.QUEUE_FULL),
        (OperationCancelled, StatusCode.CANCELLED),
        (
            OperationDeadlineExceeded,
            StatusCode.DEADLINE_EXCEEDED,
        ),
        (RequestTimeout, StatusCode.TIMEOUT),
        (ConnectionFailed, StatusCode.CONNECTION_FAILED),
        (NotConnected, StatusCode.NOT_CONNECTED),
        (ProtocolError, StatusCode.PROTOCOL_ERROR),
        (TransportError, StatusCode.TRANSPORT_ERROR),
    )

    for exception_type, code in mappings:
        if isinstance(error, exception_type):
            return Status(code, str(error))

    # Programming errors are not disguised as
    # routine communication failures.
    raise error


_OPERATION_ERRORS = (
    AddressError,
    DataTypeError,
    ConfigurationError,
    DriverClosed,
    QueueFullError,
    OperationCancelled,
    OperationDeadlineExceeded,
    PLCServiceError,
    ProtocolError,
    TransportError,
)


def _elapsed(started):
    return max(
        0.0,
        time.monotonic() - started,
    )


def failed_result(item, status, started):
    spec = item.spec

    return Result(
        tag=item.label,
        type=(
            spec.dtype
            if spec is not None
            else None
        ),
        address=(
            str(spec.reference)
            if spec is not None
            else None
        ),
        status=status,
        duration=_elapsed(started),
    )


def failed_batch(items, error, started):
    """Resolve a batch that failed before admission."""

    status = status_from_error(error)

    return tuple(
        failed_result(
            item,
            status
            if item.error is None
            else item.error,
            started,
        )
        for item in items
    )


async def _read_item(
    session,
    item,
    started,
    deadline,
):
    if item.error is not None:
        return failed_result(
            item,
            item.error,
            started,
        )

    spec = item.spec

    values = []

    try:
        for transfer, elements in plan_transfers(
            spec,
            session.max_payload,
        ):
            remaining = (
                deadline - time.monotonic()
            )

            if remaining <= 0:
                raise OperationDeadlineExceeded(
                    "Logical read deadline expired"
                )

            reply = await session.read(
                transfer,
                timeout=remaining,
            )

            payload = reply.payload

            if isinstance(
                transfer, DiscreteRead
            ):
                payload = transfer.normalize(
                    payload
                )

            values.extend(
                spec.data_type.decode_array(
                    payload,
                    elements,
                )
            )

        if time.monotonic() >= deadline:
            raise OperationDeadlineExceeded(
                "Logical read deadline expired"
            )

    except _OPERATION_ERRORS as error:
        return failed_result(
            item,
            status_from_error(error),
            started,
        )

    value = (
        values[0]
        if spec.count == 1
        else tuple(values)
    )

    return Result(
        tag=item.label,
        value=value,
        type=spec.dtype,
        address=str(spec.reference),
        timestamp=datetime.now(timezone.utc),
        duration=_elapsed(started),
    )


async def execute_reads(
    session,
    items,
    *,
    started,
    deadline,
):
    """Execute one ordered application read batch.

    The batch shares one absolute operation deadline.

    Every successful logical item is reconstructed
    independently from its physical transfers.

    An incomplete logical item never exposes a
    partially reconstructed value.

    Other items retain their independent outcomes.

    This is not a transactional PLC snapshot.

    Public logical operations execute in admission
    order without interleaving their transfers.

    The session actor remains the exclusive
    owner of physical communication.
    """

    results = []

    try:
        await session.start()

        async with session.logical_operation(
            deadline
        ):
            for item in items:
                result = await _read_item(
                    session,
                    item,
                    started,
                    deadline,
                )

                results.append(result)

    except (
        DriverClosed,
        QueueFullError,
        OperationDeadlineExceeded,
    ) as error:
        # Preserve any completed item outcomes.
        # Admission failures usually occur before
        # the first item has started.
        results.extend(
            failed_batch(
                items[len(results):],
                error,
                started,
            )
        )

    return tuple(results)


def shape_results(results):
    """One request returns Result; multiple return list."""

    if len(results) == 1:
        return results[0]

    return list(results)