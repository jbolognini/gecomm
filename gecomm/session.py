"""Single-owner asynchronous SRTP session actor.

Concurrent callers submit physical read operations
to one bounded queue.

Only the actor task may access the transport.

This layer is independent of the public synchronous
facade, typed result reconstruction and polling.
"""

from __future__ import annotations

import asyncio
import time

from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import Enum

from .exceptions import (
    ConcurrencyError,
    ConfigurationError,
    DriverClosed,
    OperationCancelled,
    OperationDeadlineExceeded,
    PLCServiceError,
    ProtocolError,
    QueueFullError,
    TransportError,
)

from .protocol import (
    DEFAULT_MAX_PAYLOAD,
    DEFAULT_PORT,
    DiscreteRead,
    ReadReply,
    WordRead,
    decode_memory_read,
    encode_memory_read,
    initialization_request,
    validate_initialization,
)

from .scheduler import LogicalGate
from .write_lifecycle import WriteReceipt
from .exceptions import WritePermissionError
from .protocol import (
    BitWrite,
    WordWrite,
    decode_memory_write,
    encode_memory_write,
)
from .transport import (
    AsyncTransport,
    _positive_timeout,
)


class SessionState(str, Enum):

    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    INITIALIZING = "initializing"
    READY = "ready"
    CLOSING = "closing"
    CLOSED = "closed"


@dataclass(frozen=True)
class _ReadOperation:
    """Internal physical read submission."""

    request: WordRead | DiscreteRead
    deadline: float
    future: asyncio.Future
    settled: asyncio.Future


@dataclass(frozen=True)
class _WriteOperation:
    """Immutable physical write submission."""

    request: WordWrite | BitWrite
    deadline: float
    receipt: WriteReceipt

    @property
    def future(self):
        return self.receipt._future
class AsyncSession:
    """Task-owned SRTP connection with concurrent admission.

    All public asynchronous methods must be called
    from the same event loop.

    The bounded pending limit includes the currently
    executing operation.

    The actor returns raw physical memory bytes.
    Discrete normalization and application-level
    data type decoding belong to higher layers.

    start() starts the actor but does not establish
    a network connection until the first read.

    close() permanently closes this session object.
    """

    def __init__(
        self,
        host: str,
        port: int = DEFAULT_PORT,
        *,
        connect_timeout: float = 5.0,
        request_timeout: float = 2.0,
        operation_timeout: float = 10.0,
        close_timeout: float = 1.0,
        max_payload: int = DEFAULT_MAX_PAYLOAD,
        max_pending: int = 256,
        read_retries: int = 1,
        allow_write: bool = False,
        coalesce_reads: bool = False,
        reconnect_min: float = 0.1,
        reconnect_max: float = 5.0,
    ):
        if (
            type(max_pending) is not int
            or max_pending < 1
        ):
            raise ConfigurationError(
                "max_pending must be a positive integer"
            )

        if (
            type(read_retries) is not int
            or not 0 <= read_retries <= 10
        ):
            raise ConfigurationError(
                "read_retries must be between 0 and 10"
            )

        self._operation_timeout = _positive_timeout(
            operation_timeout,
            "operation_timeout",
        )

        self._reconnect_min = _positive_timeout(
            reconnect_min,
            "reconnect_min",
        )

        self._reconnect_max = _positive_timeout(
            reconnect_max,
            "reconnect_max",
        )

        if self._reconnect_min > self._reconnect_max:
            raise ConfigurationError(
                "Invalid reconnection backoff range"
            )

        if (
            type(max_payload) is not int
            or max_payload < 1
        ):
            raise ConfigurationError(
                "Session payload limit must be positive"
            )

        self._transport = AsyncTransport(
            host,
            port,
            connect_timeout=connect_timeout,
            request_timeout=request_timeout,
            close_timeout=close_timeout,
            max_payload=max_payload,
        )

        self._max_pending = max_pending
        self._logical_gate = LogicalGate(
            max_pending
        )
        self._read_retries = read_retries
        if type(allow_write) is not bool:
            raise ConfigurationError(
                "allow_write must be Boolean"
            )

        self._allow_write = allow_write
        if type(coalesce_reads) is not bool:
            raise ConfigurationError(
                "coalesce_reads must be Boolean"
            )

        self._coalesce_reads = coalesce_reads

        self._loop = None
        self._queue = None

        self._worker = None
        self._shutdown = None

        self._pending = 0
        self._active = None
        self._abandoned_reads = set()

        self._state = SessionState.DISCONNECTED
        self._closing = False

        self._sequence = 0

        self._retry_delay = self._reconnect_min
        self._next_connect = 0.0

    @property
    def state(self):
        """Local session state.

        READY does not guarantee the remote PLC
        remains reachable until the next exchange.
        """

        return self._state

    @property
    def pending(self):
        """Admitted operations, including active work."""

        return self._pending

    @property
    def operation_timeout(self):
        return self._operation_timeout

    @property
    def max_payload(self):
        return self._transport.max_payload

    @property
    def max_pending(self):
        return self._max_pending

    @property
    def ready(self):
        return (
            self._state == SessionState.READY
            and self._transport.connected
        )

    @property
    def logical_pending(self):
        """Logical admission count on the owning loop."""

        return self._logical_gate.pending

    @property
    def allow_write(self):
        """Immutable driver-level write authorization."""

        return self._allow_write
    @property
    def coalesce_reads(self):
        return self._coalesce_reads

    async def coalesced_read(
        self,
        plan,
        *,
        started,
        deadline,
        acquire,
    ):
        self._check_loop()
        self._check_open()

        async def acquire_after_settlement(
            plan, *, started, deadline,
        ):
            await self._wait_for_abandoned_capacity(deadline)
            return await acquire(
                plan, started=started, deadline=deadline,
            )

        return await self._logical_gate.coalesced_read(
            plan,
            started=started,
            deadline=deadline,
            acquire=acquire_after_settlement,
        )

    async def _wait_for_abandoned_capacity(self, deadline):
        """Wait only for abandoned reads occupying physical capacity.

        The caller already owns bounded logical admission. A direct
        physical submission still rejects a full queue immediately.
        Neither cancellation nor timeout of this waiter cancels the
        actor's settlement futures.
        """
        while (
            self._pending >= self._max_pending
            and self._abandoned_reads
        ):
            self._check_open()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise OperationDeadlineExceeded(
                    "Operation expired waiting for abandoned read settlement"
                )

            done, _ = await asyncio.wait(
                tuple(self._abandoned_reads),
                timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not done:
                raise OperationDeadlineExceeded(
                    "Operation expired waiting for abandoned read settlement"
                )

        self._check_open()
        if time.monotonic() >= deadline:
            raise OperationDeadlineExceeded(
                "Operation expired before physical admission"
            )

    @asynccontextmanager
    async def _hold_logical(self, admission, deadline):
        async with admission:
            await self._wait_for_abandoned_capacity(deadline)
            yield

    def logical_operation(self, deadline):
        """Reserve the application operation slot.

        Internal physical reads bypass this gate.

        Public logical execution must hold it for
        the entire operation.
        """

        self._check_loop()
        self._check_open()

        return self._hold_logical(
            self._logical_gate.hold(deadline), deadline,
        )

    def background_operation(self, deadline):
        """Reserve one managed polling read boundary."""

        self._check_loop()
        self._check_open()

        return self._hold_logical(
            self._logical_gate.hold_background(deadline), deadline,
        )

    def _check_loop(self):
        loop = asyncio.get_running_loop()

        if self._loop is None:
            self._loop = loop

        elif self._loop is not loop:
            raise ConcurrencyError(
                "Session belongs to another event loop"
            )

        return loop

    def _check_open(self):
        if (
            self._closing
            or self._state == SessionState.CLOSED
        ):
            raise DriverClosed(
                "SRTP session is closed"
            )

    async def start(self):
        """Start the connection-owning actor."""

        self._check_loop()
        self._check_open()

        if self._worker is None:
            self._queue = asyncio.Queue(
                maxsize=self._max_pending
            )

            self._worker = asyncio.create_task(
                self._run(),
                name="gecomm-session",
            )

        return self

    def _remaining(self, operation):
        if isinstance(operation, _WriteOperation):
            operation.receipt._check_cancelled()
        if operation.future.cancelled():
            raise OperationCancelled(
                "Read operation was abandoned"
            )

        remaining = (
            operation.deadline
            - self._loop.time()
        )

        if remaining <= 0:
            raise OperationDeadlineExceeded(
                "Read operation deadline expired"
            )

        return remaining

    def _next_sequence(self):
        self._sequence = (
            self._sequence + 1
        ) & 0xFF

        return self._sequence

    def _reset_backoff(self):
        self._retry_delay = self._reconnect_min
        self._next_connect = 0.0

    def _schedule_backoff(self):
        self._next_connect = (
            self._loop.time()
            + self._retry_delay
        )

        self._retry_delay = min(
            self._retry_delay * 2,
            self._reconnect_max,
        )

    async def _ensure_ready(self, operation):
        self._remaining(operation)

        if self.ready:
            return

        self._state = SessionState.DISCONNECTED

        delay = (
            self._next_connect
            - self._loop.time()
        )

        if delay > 0:
            remaining = self._remaining(
                operation
            )

            if delay >= remaining:
                raise OperationDeadlineExceeded(
                    "Insufficient time for reconnection"
                )

            await asyncio.sleep(delay)

        self._state = SessionState.CONNECTING

        await self._transport.connect(
            timeout=self._remaining(operation)
        )

        self._state = SessionState.INITIALIZING

        reply = await self._transport.exchange(
            initialization_request(),
            timeout=self._remaining(operation),
        )

        validate_initialization(reply)

        self._sequence = 0
        self._state = SessionState.READY

    async def _disconnect(self):
        self._state = SessionState.DISCONNECTED

        await self._transport.close()

    async def _execute_read(
        self,
        operation: _ReadOperation,
    ) -> ReadReply:

        for attempt in range(
            self._read_retries + 1
        ):
            self._remaining(operation)

            try:
                await self._ensure_ready(
                    operation
                )

                # Check the deadline and cancellation
                # again before another transmission.
                remaining = self._remaining(
                    operation
                )

                sequence = self._next_sequence()

                frame = encode_memory_read(
                    operation.request,
                    sequence,
                )

                reply = await self._transport.exchange(
                    frame,
                    timeout=remaining,
                )

                result = decode_memory_read(
                    reply,
                    operation.request,
                    sequence,
                )

                self._reset_backoff()

                # The response has been fully consumed.
                # An abandoned caller does not require
                # disconnecting a synchronized session.
                self._remaining(operation)

                return result

            except PLCServiceError:
                # A valid PLC service rejection
                # leaves the connection synchronized.
                self._reset_backoff()
                raise

            except (
                TransportError,
                ProtocolError,
            ):
                # Correlation failures and malformed
                # responses must never be followed by
                # another request on the same socket.
                await self._disconnect()

                self._schedule_backoff()

                if attempt >= self._read_retries:
                    raise

                self._remaining(operation)

            except (
                OperationCancelled,
                OperationDeadlineExceeded,
            ):
                # Initialization may have started
                # before the operation was abandoned.
                # Never retain a half-initialized
                # connection.
                if self._state in (
                    SessionState.CONNECTING,
                    SessionState.INITIALIZING,
                ):
                    await self._disconnect()

                raise

    async def _execute_write(
        self,
        operation: _WriteOperation,
    ):
        """Execute at most one physical write transmission.

        Unlike a read, a write never enters the
        automatic retry loop.

        The write receipt is settled only after a
        valid response or failure handling.
        """

        self._remaining(operation)

        receipt = operation.receipt

        receipt._prepare()

        try:
            await self._ensure_ready(
                operation
            )

            remaining = self._remaining(
                operation
            )

            sequence = self._next_sequence()

            frame = encode_memory_write(
                operation.request,
                sequence,
            )

            def before_send():
                # Check cancellation and the absolute
                # deadline at the last possible point
                # before passing bytes to TCP.
                self._remaining(operation)

                receipt._mark_started(
                    sequence
                )

            reply = await self._transport.exchange(
                frame,
                timeout=remaining,
                _before_send=before_send,
            )

            decode_memory_write(
                reply,
                operation.request,
                sequence,
            )

            self._reset_backoff()

            # Do not reclassify a valid acknowledgment
            # as a timeout merely because the caller
            # has stopped waiting.
            return receipt._confirmed()

        except PLCServiceError:
            self._reset_backoff()

            # A correlated service rejection is a
            # terminal result, never a retry request.
            raise

        except Exception:
            # For a failed write, conservatively
            # invalidate the connection.
            #
            # The receipt records whether transmission
            # may have started.
            await self._disconnect()

            self._schedule_backoff()

            raise

    @staticmethod
    def _complete(
        operation,
        *,
        result=None,
        error=None,
    ):
        future = operation.future
        if isinstance(operation, _WriteOperation):
            receipt = operation.receipt

            if error is not None:
                result = receipt._failed(error)

            receipt._settle(result)

            return

        if future.done():
            return

        if error is None:
            future.set_result(result)
        else:
            # Never expose live actor coroutine frames
            # through an exception delivered to a caller.
            #
            # In particular, unittest.assertRaises
            # clears traceback frames and can finalize
            # suspended coroutines on older Python
            # versions.
            #
            # Preserve exception identity, type,
            # message, structured attributes and chained
            # causes, but detach their tracebacks.
            pending = [error]
            visited = set()

            while pending:
                current = pending.pop()

                if id(current) in visited:
                    continue

                visited.add(id(current))

                current.__traceback__ = None

                if current.__cause__ is not None:
                    pending.append(
                        current.__cause__
                    )

                if current.__context__ is not None:
                    pending.append(
                        current.__context__
                    )

            future.set_exception(error)

    def _finish(self, operation):
        self._pending -= 1

        self._queue.task_done()

        if self._active is operation:
            self._active = None

        if isinstance(operation, _ReadOperation):
            self._abandoned_reads.discard(operation.settled)
            operation.settled.set_result(None)

    def _drain_queue(self):
        if self._queue is None:
            return

        while True:
            try:
                operation = (
                    self._queue.get_nowait()
                )

            except asyncio.QueueEmpty:
                break

            self._complete(
                operation,
                error=DriverClosed(
                    "SRTP session closed before execution"
                ),
            )

            self._finish(operation)

    async def _run(self):
        """The sole connection-owning task."""

        try:
            while True:
                operation = await self._queue.get()

                self._active = operation

                try:
                    if operation.future.cancelled():
                        continue

                    if isinstance(
                        operation, _WriteOperation
                    ):
                        result = await self._execute_write(
                            operation
                        )

                    else:
                        result = await self._execute_read(
                            operation
                        )

                    self._complete(
                        operation,
                        result=result,
                    )

                except asyncio.CancelledError:
                    self._complete(
                        operation,
                        error=DriverClosed(
                            "SRTP session closed during operation"
                        ),
                    )

                    raise

                except Exception as ex:
                    self._complete(
                        operation,
                        error=ex,
                    )

                finally:
                    self._finish(operation)

        finally:
            self._closing = True
            self._state = SessionState.CLOSING

            self._logical_gate.close()

            self._drain_queue()

            try:
                await self._transport.close()

            finally:
                self._state = SessionState.CLOSED

    async def read(
        self,
        request: WordRead | DiscreteRead,
        *,
        timeout=None,
    ) -> ReadReply:
        """Submit one physical memory read.

        Multiple tasks may call read concurrently.

        Timeout includes queue residence, connection
        establishment, backoff and wire exchanges.

        Queue saturation rejects a new submission
        immediately.

        Cancellation of a waiting caller abandons its
        result without cancelling the session actor.
        """

        loop = self._check_loop()
        self._check_open()

        if not isinstance(
            request,
            (WordRead, DiscreteRead),
        ):
            raise ConfigurationError(
                "Expected a memory read descriptor"
            )

        if request.payload_size > (
            self._transport.max_payload
        ):
            raise ConfigurationError(
                "Read exceeds session payload limit"
            )

        budget = self._operation_timeout

        if timeout is not None:
            budget = _positive_timeout(
                timeout, "timeout"
            )

        deadline = loop.time() + budget

        await self.start()

        if self._pending >= self._max_pending:
            raise QueueFullError(
                "SRTP session queue is full"
            )

        future = loop.create_future()

        operation = _ReadOperation(
            request=request,
            deadline=deadline,
            future=future,
            settled=loop.create_future(),
        )

        # No await occurs between the capacity check
        # and admission. Both run on the owning loop.
        self._queue.put_nowait(operation)
        self._pending += 1

        try:
            remaining = (
                deadline - loop.time()
            )

            if remaining <= 0:
                raise OperationDeadlineExceeded(
                    "Read expired before execution"
                )

            done, _ = await asyncio.wait(
                (future,),
                timeout=remaining,
            )

            if not done:
                raise OperationDeadlineExceeded(
                    "Read operation deadline expired"
                )

            return future.result()

        finally:
            if not future.done():
                # The actor will skip queued work or
                # finish draining an active exchange. Track its
                # occupied capacity until the actor actually settles.
                future.cancel()
                self._abandoned_reads.add(operation.settled)

            elif not future.cancelled():
                # Consume any exception if the caller
                # was cancelled concurrently with
                # operation completion.
                future.exception()

    async def submit_write(
        self,
        request: WordWrite | BitWrite,
        *,
        timeout=None,
    ) -> WriteReceipt:
        """Admit one internal physical write operation.

        This is not the public write interface.

        The future logical-write executor must retain
        its ordering barrier until the returned
        receipt has settled.

        The operation is not automatically cancelled
        merely because a receipt waiter is cancelled.
        """

        loop = self._check_loop()
        self._check_open()

        if not self._allow_write:
            raise WritePermissionError(
                "Writes are disabled for this session"
            )

        if not isinstance(
            request, (WordWrite, BitWrite)
        ):
            raise ConfigurationError(
                "Expected a physical write descriptor"
            )

        if request.payload_size > self.max_payload:
            raise ConfigurationError(
                "Write exceeds session payload limit"
            )

        budget = self._operation_timeout

        if timeout is not None:
            budget = _positive_timeout(
                timeout, "timeout"
            )

        deadline = loop.time() + budget

        await self.start()

        if self._pending >= self._max_pending:
            raise QueueFullError(
                "SRTP session queue is full"
            )

        receipt = WriteReceipt(loop)

        operation = _WriteOperation(
            request=request,
            deadline=deadline,
            receipt=receipt,
        )

        self._queue.put_nowait(operation)

        self._pending += 1

        return receipt
    async def _close_impl(self):
        try:
            try:
                # The synchronous runtime owns any
                # subscriptions attached to this
                # session. Retire polling and wake
                # consumers before runtime jobs
                # are drained.
                manager = getattr(
                    self,
                    "_runtime_subscriptions",
                    None,
                )

                if manager is not None:
                    await manager.close()

            finally:
                if self._worker is not None:
                    self._worker.cancel()

                    await asyncio.gather(
                        self._worker,
                        return_exceptions=True,
                    )

        finally:
            # Also covers shutdown before the worker
            # coroutine has entered its try/finally.
            self._drain_queue()

            try:
                # Physical operations have settled.
                # Finish internally owned logical
                # read groups before completing shutdown.
                await self._logical_gate.drain_read_groups()

            finally:
                self._state = SessionState.CLOSED

    async def close(self):
        """Permanently close the session.

        Concurrent close callers share one shutdown
        task. Cancelling one caller does not cancel
        the shared shutdown operation.
        """

        self._check_loop()

        if self._shutdown is None:
            self._closing = True

            self._logical_gate.close()

            self._state = SessionState.CLOSING

            self._shutdown = asyncio.create_task(
                self._close_impl(),
                name="gecomm-session-shutdown",
            )

        await asyncio.shield(
            self._shutdown
        )

    async def __aenter__(self):
        return await self.start()

    async def __aexit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ):
        await self.close()
