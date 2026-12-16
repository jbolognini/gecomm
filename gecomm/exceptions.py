"""Public exception hierarchy."""



class GecommError(Exception):
    """Base exception for library operations."""


class AddressError(GecommError, ValueError):
    """Invalid or unsupported PLC reference."""


class DataTypeError(GecommError, ValueError):
    """Unsupported data type or invalid typed value."""


class ConfigurationError(GecommError, ValueError):
    """Invalid driver configuration."""


class TransportError(GecommError):
    """TCP communication failure."""


class ConnectionFailed(TransportError):
    """Unable to establish a connection."""


class NotConnected(TransportError):
    """No initialized communication session."""


class RequestTimeout(TransportError):
    """A communication deadline expired."""


class ProtocolError(GecommError):
    """Malformed or unexpected SRTP message."""


class PLCServiceError(GecommError):
    """A valid PLC response rejected a service."""

    def __init__(self, major, minor, message=None):
        self.major = major
        self.minor = minor

        super().__init__(
            message or (
                f"PLC service error: "
                f"major=0x{major:02X}, "
                f"minor=0x{minor:02X}"
            )
        )


class WritePermissionError(GecommError):
    """The requested write is not authorized."""


class UncertainWriteError(GecommError):
    """A transmitted write may have been applied."""


class VerificationError(GecommError):
    """An acknowledged write could not be verified."""


class OperationDeadlineExceeded(GecommError):
    """The overall operation deadline expired."""


class QueueFullError(GecommError):
    """Pending-operation capacity is exhausted."""


class OperationCancelled(GecommError):
    """An operation was cancelled."""


class DriverClosed(GecommError):
    """The driver is closed or shutting down."""


class WriteCancelled(GecommError):
    """An admitted asynchronous write wait was cancelled.

    The result attribute contains the settled outcome.

    This deliberately does not inherit from
    asyncio.CancelledError. Asyncio task machinery
    may replace cancellation exceptions and discard
    their custom attributes.

    Once a write is admitted, preserving its actual
    outcome takes precedence over reporting the
    task as cancelled.
    """

    def __init__(self, result):
        self.result = result

        super().__init__(
            "Write wait cancelled; inspect result "
            "for the actual operation outcome"
        )


class WritePendingError(UncertainWriteError):
    """The synchronous write wait expired before
    terminal completion could be delivered.
    """

    def __init__(self, pending):
        self.pending = pending

        super().__init__(
            "Write completion is pending; "
            "do not automatically repeat the write"
        )
class ConcurrencyError(GecommError):
    """Invalid thread or event-loop ownership."""