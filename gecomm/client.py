"""Public synchronous and asynchronous GE SRTP drivers."""

from __future__ import annotations

import threading
import time

from .exceptions import (
    ConfigurationError,
    DriverClosed,
    QueueFullError,
)

from .execution import (
    execute_reads,
    failed_batch,
    prepare_reads,
    shape_results,
)

from .write_execution import (
    execute_write,
    prepare_write,
    write_admission_failure,
    write_preflight,
)

from .exceptions import OperationDeadlineExceeded
from .catalog import _validate_catalog
from .planner import (
    ReadPlan,
    compile_read as _compile_read,
    _validate_fallback,
    _validate_options,
)
from .plan_execution import (
    execute_read_plan,
    validate_plan,
)
from .protocol import DEFAULT_PORT
from .runtime import CommunicationRuntime
from .session import AsyncSession
from .transport import _positive_timeout


def _budget(default, timeout):
    if timeout is None:
        return default

    return _positive_timeout(
        timeout, "timeout"
    )


def _verify_flag(value):
    if type(value) is not bool:
        raise ConfigurationError(
            "Write verification must be Boolean"
        )

    return value


def _resolve_verify(default, requested):
    if requested is None:
        return default

    return _verify_flag(requested)
def _prepare_read_operation(
    session,
    requests,
    *,
    catalog,
    dtype,
    count,
    optimize,
    merge_gap_bytes,
    fallback_reads,
    fallback_statuses,
):
    """Select the shared logical read execution path."""

    if type(optimize) is not bool:
        raise ConfigurationError(
            "optimize must be Boolean"
        )

    _validate_options(
        session.max_payload,
        merge_gap_bytes,
    )

    fallback_statuses = _validate_fallback(
        fallback_reads,
        fallback_statuses,
    )

    if not optimize:
        if merge_gap_bytes or fallback_reads:
            raise ConfigurationError(
                "Gap merging and failure isolation "
                "require optimized reads"
            )

        return prepare_reads(
            requests,
            dtype=dtype,
            count=count,
            catalog=catalog,
        )

    # A single logical request cannot benefit from
    # cross-tag merging. Retain the lightweight
    # existing execution path when no planner-specific
    # options have been requested.
    if (
        len(requests) == 1
        and merge_gap_bytes == 0
        and fallback_reads == 0
        and not session.coalesce_reads
    ):
        return prepare_reads(
            requests,
            dtype=dtype,
            count=count,
            catalog=catalog,
        )

    return _compile_read(
        *requests,
        dtype=dtype,
        count=count,
        max_payload=session.max_payload,
        catalog=catalog,
        merge_gap_bytes=merge_gap_bytes,
        fallback_reads=fallback_reads,
        fallback_statuses=fallback_statuses,
    )
class AsyncSrtpDriver:
    """Native asyncio GE SRTP read driver.

    Concurrent tasks may share one instance
    within its owning event loop.

    The first read establishes the SRTP connection.

    The driver is permanently closed by close().
    """

    def __init__(
        self,
        host: str,
        port: int = DEFAULT_PORT,
        *,
        verify_writes: bool = False,
        catalog=None,
        **options,
    ):
        self._catalog = _validate_catalog(
            catalog
        )

        self._verify_writes = _verify_flag(
            verify_writes
        )

        self._session = AsyncSession(
            host,
            port,
            **options,
        )

        from .subscription_manager import (
            SubscriptionManager,
        )

        self._subscriptions = SubscriptionManager(
            self._execute_poll,
            self._session._check_loop,
        )

    async def open(self):
        """Start the session actor without connecting."""

        await self._session.start()

        return self

    async def read(
        self,
        *requests,
        dtype=None,
        count=None,
        timeout=None,
        optimize=True,
        merge_gap_bytes=0,
        fallback_reads=0,
        fallback_statuses=(),
    ):
        """Read one or more typed physical references.

        One request returns Result.
        Multiple requests return a list of Result.

        Arrays are returned as tuples.
        """

        started = time.monotonic()

        budget = _budget(
            self._session.operation_timeout,
            timeout,
        )

        await self.open()

        items = _prepare_read_operation(
            self._session,
            requests,
            catalog=self._catalog,
            dtype=dtype,
            count=count,
            optimize=optimize,
            merge_gap_bytes=merge_gap_bytes,
            fallback_reads=fallback_reads,
            fallback_statuses=fallback_statuses,
        )

        executor = (
            execute_read_plan
            if isinstance(items, ReadPlan)
            else execute_reads
        )

        results = await executor(
            self._session,
            items,
            started=started,
            deadline=started + budget,
        )

        return shape_results(results)

    @property
    def catalog(self):
        """The immutable catalog associated with this driver."""

        return self._catalog

    def compile_read(
        self,
        *requests,
        dtype=None,
        count=None,
        merge_gap_bytes=0,
        fallback_reads=0,
        fallback_statuses=(),
    ):
        """Compile a reusable plan without network I/O.

        Compilation is independent of event-loop
        ownership and connection state.
        """

        return _compile_read(
            *requests,
            dtype=dtype,
            count=count,
            max_payload=self._session.max_payload,
            catalog=self._catalog,
            merge_gap_bytes=merge_gap_bytes,
            fallback_reads=fallback_reads,
            fallback_statuses=fallback_statuses,
        )

    async def execute(
        self,
        plan,
        *,
        timeout=None,
    ):
        """Execute an immutable compiled read plan."""

        started = time.monotonic()

        budget = _budget(
            self._session.operation_timeout,
            timeout,
        )

        validate_plan(
            plan,
            self._session.max_payload,
        )

        await self.open()

        results = await execute_read_plan(
            self._session,
            plan,
            started=started,
            deadline=started + budget,
        )

        return shape_results(results)
    async def write(
        self,
        request,
        value,
        *,
        dtype=None,
        timeout=None,
        verify=None,
    ):
        """Write one typed register value.

        Requires allow_write=True.

        Returns a Result containing the write outcome.
        """

        started = time.monotonic()

        budget = _budget(
            self._session.operation_timeout,
            timeout,
        )

        await self.open()

        item = prepare_write(
            request,
            value,
            catalog=self._catalog,
            dtype=dtype,
            verify=_resolve_verify(
                self._verify_writes,
                verify,
            ),
        )

        return await execute_write(
            self._session,
            item,
            started=started,
            deadline=started + budget,
        )
    def subscribe(
        self,
        *requests,
        options=None,
        dtype=None,
        count=None,
        merge_gap_bytes=0,
        **delivery_options,
    ):
        """Create a client-managed polling subscription.

        Use as an asynchronous context manager or
        explicitly await start() and close().

        A subscription compiles its read plan once.
        Connection ownership remains with the driver.
        """

        from .subscription import SubscriptionOptions

        if not 1 <= len(requests) <= 4096:
            raise ConfigurationError(
                "Subscription requires between "
                "1 and 4096 logical requests"
            )

        if options is None:
            options = SubscriptionOptions(
                **delivery_options
            )

        elif delivery_options:
            raise ConfigurationError(
                "Use SubscriptionOptions or "
                "individual delivery options, "
                "not both"
            )

        plan = self.compile_read(
            *requests,
            dtype=dtype,
            count=count,
            merge_gap_bytes=merge_gap_bytes,
        )

        return self._subscriptions.create(
            plan,
            options,
        )

    @property
    def subscription_count(self):
        """Number of registered polling subscriptions."""

        return self._subscriptions.active_count
    @property
    def polling_diagnostics(self):
        """Snapshot of polling scheduler statistics.

        Access on the driver's owning asyncio loop.
        """

        return self._subscriptions.diagnostics
    async def _execute_poll(self, plan):
        """Internal background acquisition execution."""

        from .plan_execution import (
            execute_poll_plan,
        )

        started = time.monotonic()

        deadline = (
            started
            + self._session.operation_timeout
        )

        await self.open()

        return await execute_poll_plan(
            self._session,
            plan,
            started=started,
            deadline=deadline,
        )
    async def close(self):
        """Close subscriptions and the underlying session."""

        try:
            await self._subscriptions.close()

        finally:
            await self._session.close()

    async def __aenter__(self):
        return await self.open()

    async def __aexit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ):
        await self.close()


class SrtpDriver:
    """Thread-safe synchronous GE SRTP read driver.

    This driver uses the native asynchronous
    communication engine through a runtime.

    Multiple ordinary Python threads may call
    read() concurrently.

    An externally supplied runtime is never
    closed by this driver.

    The first read establishes the PLC connection.

    The driver is permanently closed by close().
    """

    def __init__(
        self,
        host: str,
        port: int = DEFAULT_PORT,
        *,
        runtime: CommunicationRuntime | None = None,
        verify_writes: bool = False,
        catalog=None,
        **options,
    ):
        self._catalog = _validate_catalog(
            catalog
        )

        self._verify_writes = _verify_flag(
            verify_writes
        )

        if (
            runtime is not None
            and not isinstance(
                runtime, CommunicationRuntime
            )
        ):
            raise ConfigurationError(
                "Invalid communication runtime"
            )

        self._lock = threading.Lock()

        self._closed = False

        self._owns_runtime = runtime is None

        if runtime is None:
            runtime = CommunicationRuntime()

        self._runtime = runtime

        try:
            self._session = runtime.open_session(
                host,
                port,
                **options,
            )

        except BaseException:
            if self._owns_runtime:
                runtime.close()

            raise

    def _check_open(self):
        with self._lock:
            if self._closed:
                raise DriverClosed(
                    "SRTP driver is closed"
                )

        self._runtime._check_thread()

        if self._runtime.closing:
            raise DriverClosed(
                "Communication runtime is closing"
            )

    def open(self):
        """Check that the driver remains usable.

        Network initialization is lazy.
        """

        self._check_open()

        return self

    def read(
        self,
        *requests,
        dtype=None,
        count=None,
        timeout=None,
        optimize=True,
        merge_gap_bytes=0,
        fallback_reads=0,
        fallback_statuses=(),
    ):
        """Read one or more typed physical references."""

        started = time.monotonic()

        self._check_open()

        budget = _budget(
            self._session.operation_timeout,
            timeout,
        )

        items = _prepare_read_operation(
            self._session,
            requests,
            catalog=self._catalog,
            dtype=dtype,
            count=count,
            optimize=optimize,
            merge_gap_bytes=merge_gap_bytes,
            fallback_reads=fallback_reads,
            fallback_statuses=fallback_statuses,
        )

        try:
            results = self._runtime._read_tags(
                self._session,
                items,
                started=started,
                deadline=started + budget,
            )

        except QueueFullError as error:
            # Rejected before execution: every
            # valid item receives an admission error.
            results = failed_batch(
                items.items
                if isinstance(items, ReadPlan)
                else items,
                error,
                started,
            )

        return shape_results(results)

    @property
    def catalog(self):
        """The immutable catalog associated with this driver."""

        return self._catalog

    def compile_read(
        self,
        *requests,
        dtype=None,
        count=None,
        merge_gap_bytes=0,
        fallback_reads=0,
        fallback_statuses=(),
    ):
        """Compile a reusable plan without network I/O."""

        return _compile_read(
            *requests,
            dtype=dtype,
            count=count,
            max_payload=self._session.max_payload,
            catalog=self._catalog,
            merge_gap_bytes=merge_gap_bytes,
            fallback_reads=fallback_reads,
            fallback_statuses=fallback_statuses,
        )

    def execute(
        self,
        plan,
        *,
        timeout=None,
    ):
        """Execute a compiled plan through the runtime."""

        started = time.monotonic()

        self._check_open()

        budget = _budget(
            self._session.operation_timeout,
            timeout,
        )

        validate_plan(
            plan,
            self._session.max_payload,
        )

        try:
            results = self._runtime._read_tags(
                self._session,
                plan,
                started=started,
                deadline=started + budget,
            )

        except QueueFullError as error:
            results = failed_batch(
                plan.items,
                error,
                started,
            )

        return shape_results(results)
    def write(
        self,
        request,
        value,
        *,
        dtype=None,
        timeout=None,
        verify=None,
    ):
        """Write one typed register value.

        Requires allow_write=True.

        The synchronous wait includes bounded
        additional time for outcome settlement.
        """

        started = time.monotonic()

        self._check_open()

        budget = _budget(
            self._session.operation_timeout,
            timeout,
        )

        item = prepare_write(
            request,
            value,
            catalog=self._catalog,
            dtype=dtype,
            verify=_resolve_verify(
                self._verify_writes,
                verify,
            ),
        )

        failure = write_preflight(
            self._session,
            item,
            started,
        )

        if failure is not None:
            return failure

        try:
            return self._runtime._write_tag(
                self._session,
                item,
                started=started,
                deadline=started + budget,
            )

        except (
            QueueFullError,
            DriverClosed,
            OperationDeadlineExceeded,
        ) as error:
            return write_admission_failure(
                item,
                error,
                started,
            )
    def subscribe(
        self,
        *requests,
        options=None,
        dtype=None,
        count=None,
        merge_gap_bytes=0,
        **delivery_options,
    ):
        """Create an inactive synchronous subscription.

        Use as a context manager or explicitly
        call start() and close().

        Acquisition uses this driver's existing
        runtime and session.
        """

        from .subscription import SubscriptionOptions
        from .sync_subscription import SyncSubscription

        self._check_open()

        if not 1 <= len(requests) <= 4096:
            raise ConfigurationError(
                "Subscription requires between "
                "1 and 4096 logical requests"
            )

        if options is None:
            options = SubscriptionOptions(
                **delivery_options
            )

        elif delivery_options:
            raise ConfigurationError(
                "Use SubscriptionOptions or "
                "individual delivery options, "
                "not both"
            )

        plan = self.compile_read(
            *requests,
            dtype=dtype,
            count=count,
            merge_gap_bytes=merge_gap_bytes,
        )

        subscription = (
            self._runtime._subscription_call(
                self._session,
                lambda: (
                    self._runtime._create_subscription(
                        self._session,
                        plan,
                        options,
                    )
                ),
            )
        )

        return SyncSubscription(
            self._runtime,
            self._session,
            subscription,
        )

    @property
    def polling_diagnostics(self):
        """Retrieve manager-wide polling statistics."""

        self._check_open()

        return self._runtime._subscription_call(
            self._session,
            lambda: self._runtime._polling_diagnostics(
                self._session
            ),
        )

    @property
    def subscription_count(self):
        return (
            self.polling_diagnostics
            .active_subscriptions
        )
    def close(self):
        """Permanently close this driver.

        The runtime ownership policy determines
        which resources are shut down.

        Repeated close calls are harmless and may
        retry a previously timed-out shutdown.
        """

        self._runtime._check_thread()

        with self._lock:
            self._closed = True

        if self._owns_runtime:
            self._runtime.close()

        else:
            self._runtime.close_session(
                self._session
            )

    def __enter__(self):
        return self.open()

    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ):
        self.close()