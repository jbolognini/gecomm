"""Dependency-free GE SRTP communication library."""

from .addressing import Reference, parse_address
from .datatypes import DataType, get_dtype
from .tags import TagSpec
from .requests import parse_tag
from .runtime import CommunicationRuntime
from .client import SrtpDriver, AsyncSrtpDriver
from .catalog import CatalogEntry, TagCatalog
from .pme import (
    PmeImportIssue,
    PmeImportReport,
    import_pme,
)
from .planner import (
    ReadPlan,
    ReadBlock,
    ReadFragment,
    PlanStatistics,
    compile_read,
)
from .subscription import (
    DeliveryMode,
    OverflowPolicy,
    SubscriptionOptions,
    SubscriptionDiagnostics,
)
from .subscription_manager import AsyncSubscription
from .sync_subscription import SyncSubscription
from .value_cache import (
    CacheSnapshot,
    PollingDiagnostics,
)
from .write_execution import PendingWrite
from .exceptions import WriteCancelled, WritePendingError
from .results import (
    Result,
    Status,
    StatusCode,
    Quality,
    WriteOutcome,
)
from .exceptions import (
    GecommError,
    AddressError,
    DataTypeError,
    ConfigurationError,
    TransportError,
    ConnectionFailed,
    NotConnected,
    RequestTimeout,
    ProtocolError,
    PLCServiceError,
    WritePermissionError,
    UncertainWriteError,
    VerificationError,
    OperationDeadlineExceeded,
    QueueFullError,
    OperationCancelled,
    DriverClosed,
    ConcurrencyError,
)

__version__ = "0.1.0.dev0"

__all__ = [
    "Reference",
    "parse_address",
    "DataType",
    "get_dtype",
    "TagSpec",
    "parse_tag",
    "CommunicationRuntime",
    "SrtpDriver",
    "AsyncSrtpDriver",
    "CatalogEntry",
    "TagCatalog",
    "PmeImportIssue",
    "PmeImportReport",
    "import_pme",
    "ReadPlan",
    "ReadBlock",
    "ReadFragment",
    "PlanStatistics",
    "compile_read",
    "DeliveryMode",
    "OverflowPolicy",
    "SubscriptionOptions",
    "AsyncSubscription",
    "SyncSubscription",
    "CacheSnapshot",
    "PollingDiagnostics",
    "SubscriptionDiagnostics",
    "PendingWrite",
    "WriteCancelled",
    "WritePendingError",
    "Result",
    "Status",
    "StatusCode",
    "Quality",
    "WriteOutcome",
    "GecommError",
    "AddressError",
    "DataTypeError",
    "ConfigurationError",
    "TransportError",
    "ConnectionFailed",
    "NotConnected",
    "RequestTimeout",
    "ProtocolError",
    "PLCServiceError",
    "WritePermissionError",
    "UncertainWriteError",
    "VerificationError",
    "OperationDeadlineExceeded",
    "QueueFullError",
    "OperationCancelled",
    "DriverClosed",
    "ConcurrencyError",
    "__version__",
]