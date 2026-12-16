"""Native asyncio SRTP byte-stream transport.

This module owns TCP framing and communication
deadlines, but does not interpret service responses
or allocate SRTP sequence numbers.

All mutable connection state belongs to one
asyncio task.

The eventual session actor is responsible for
calling this transport from its owning task.
"""

from __future__ import annotations

import asyncio
import math

from .exceptions import (
    ConcurrencyError,
    ConfigurationError,
    ConnectionFailed,
    NotConnected,
    ProtocolError,
    RequestTimeout,
    TransportError,
)
from .protocol import (
    DEFAULT_MAX_PAYLOAD,
    DEFAULT_PORT,
    HEADER_SIZE,
    frame_length,
)


def _positive_timeout(value, name):
    if type(value) not in (int, float):
        raise ConfigurationError(
            f"{name} must be a positive finite number"
        )

    try:
        value = float(value)
    except OverflowError as ex:
        raise ConfigurationError(
            f"Invalid {name}"
        ) from ex

    if not math.isfinite(value) or value <= 0:
        raise ConfigurationError(
            f"{name} must be a positive finite number"
        )

    return value


class AsyncTransport:
    """Exclusive-owner asynchronous TCP transport.

    This is an internal communication component,
    not the public thread-safe driver.

    The first operation establishes task ownership.

    The same owning task may connect, exchange,
    close and reconnect.

    A cancelled or failed wire exchange invalidates
    the TCP connection.
    """

    def __init__(
        self,
        host: str,
        port: int = DEFAULT_PORT,
        *,
        connect_timeout: float = 5.0,
        request_timeout: float = 2.0,
        close_timeout: float = 1.0,
        max_payload: int = DEFAULT_MAX_PAYLOAD,
    ):
        if (
            not isinstance(host, str)
            or not host.strip()
        ):
            raise ConfigurationError(
                "Host must be a nonempty string"
            )

        if (
            type(port) is not int
            or not 1 <= port <= 65535
        ):
            raise ConfigurationError(
                "Port must be between 1 and 65535"
            )

        if (
            type(max_payload) is not int
            or not 0 <= max_payload <= DEFAULT_MAX_PAYLOAD
        ):
            raise ConfigurationError(
                "Invalid transport payload limit"
            )

        self._host = host.strip()
        self._port = port

        self._connect_timeout = _positive_timeout(
            connect_timeout, "connect_timeout"
        )

        self._request_timeout = _positive_timeout(
            request_timeout, "request_timeout"
        )

        self._close_timeout = _positive_timeout(
            close_timeout, "close_timeout"
        )

        self._max_payload = max_payload

        self._owner = None
        self._reader = None
        self._writer = None

    @property
    def host(self):
        return self._host

    @property
    def port(self):
        return self._port

    @property
    def connected(self):
        """Local TCP state, not SRTP session readiness."""

        return (
            self._reader is not None
            and self._writer is not None
            and not self._writer.is_closing()
            and not self._reader.at_eof()
        )

    @property
    def max_payload(self):
        return self._max_payload

    def _check_owner(self):
        task = asyncio.current_task()

        if task is None:
            raise ConcurrencyError(
                "Transport requires an asyncio task"
            )

        if self._owner is None:
            self._owner = task

        elif self._owner is not task:
            raise ConcurrencyError(
                "Transport accessed by a non-owning task"
            )

    def _detach(self):
        """Remove the connection from usable state."""

        writer = self._writer

        self._reader = None
        self._writer = None

        return writer

    def _abort(self):
        """Discard an unusable or ambiguous connection."""

        writer = self._detach()

        if writer is not None:
            writer.transport.abort()

    async def connect(self, *, timeout=None):
        """Establish TCP communication.

        SRTP initialization is performed separately
        by the session layer.

        Repeated connect calls on a locally usable
        connection are harmless.
        """

        self._check_owner()

        limit = self._connect_timeout

        if timeout is not None:
            limit = min(
                limit,
                _positive_timeout(
                    timeout, "timeout"
                ),
            )

        if self.connected:
            return

        self._abort()

        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(
                    self._host,
                    self._port,
                    limit=max(
                        8192,
                        HEADER_SIZE + self._max_payload,
                    ),
                ),
                timeout=limit,
            )

        except asyncio.TimeoutError as ex:
            raise ConnectionFailed(
                f"Connection timed out: "
                f"{self._host}:{self._port}"
            ) from ex

        except OSError as ex:
            raise ConnectionFailed(
                f"Cannot connect to "
                f"{self._host}:{self._port}: {ex}"
            ) from ex

        self._reader = reader
        self._writer = writer

    async def _receive_frame(self):
        """Read a complete frame independently of TCP
        segmentation.
        """

        header = await self._reader.readexactly(
            HEADER_SIZE
        )

        size = frame_length(
            header,
            max_payload=self._max_payload,
        )

        extra = size - HEADER_SIZE

        if not extra:
            return header

        payload = await self._reader.readexactly(
            extra
        )

        return header + payload

    async def _exchange(
        self,
        frame,
        before_send=None,
    ):
        # This hook is internal to the session layer.
        # No await occurs between recording the
        # transmission boundary and writer.write().
        if before_send is not None:
            before_send()

        self._writer.write(frame)

        await self._writer.drain()

        return await self._receive_frame()

    async def exchange(
        self,
        frame,
        *,
        timeout=None,
        _before_send=None,
    ):
        """Transmit one complete frame and receive one
        complete response.

        The timeout covers both transmission and
        reception, including all response fragments.

        A caller may supply a shorter remaining
        operation deadline.

        A transport failure after transmission
        begins does not establish whether the PLC
        processed the request.
        """

        self._check_owner()

        limit = self._request_timeout

        if timeout is not None:
            limit = min(
                limit,
                _positive_timeout(
                    timeout, "timeout"
                ),
            )

        if not isinstance(
            frame,
            (bytes, bytearray, memoryview),
        ):
            raise ProtocolError(
                "Expected a bytes-like request frame"
            )

        frame = bytes(frame)

        if len(frame) < HEADER_SIZE:
            raise ProtocolError(
                "Incomplete outgoing SRTP header"
            )

        expected = frame_length(
            frame[:HEADER_SIZE],
            max_payload=self._max_payload,
        )

        if len(frame) != expected:
            raise ProtocolError(
                "Incorrect outgoing SRTP frame length"
            )

        # Local validation happens before transmission.
        # Invalid caller arguments do not damage a
        # healthy TCP connection.

        if not self.connected:
            self._abort()

            raise NotConnected(
                "TCP transport is not connected"
            )

        try:
            return await asyncio.wait_for(
                self._exchange(
                    frame,
                    _before_send,
                ),
                timeout=limit,
            )

        except asyncio.CancelledError:
            # A response may still arrive after the
            # caller stops waiting. Never reuse this
            # potentially desynchronized connection.
            self._abort()
            raise

        except asyncio.TimeoutError as ex:
            self._abort()

            raise RequestTimeout(
                "SRTP wire exchange timed out"
            ) from ex

        except asyncio.IncompleteReadError as ex:
            self._abort()

            raise TransportError(
                f"Connection closed while receiving "
                f"SRTP data: received "
                f"{len(ex.partial)} of "
                f"{ex.expected} expected bytes"
            ) from ex

        except ProtocolError:
            self._abort()
            raise

        except OSError as ex:
            self._abort()

            raise TransportError(
                f"SRTP TCP communication failed: {ex}"
            ) from ex

        except BaseException:
            # Even an unexpected local failure must
            # not leave an ambiguous exchange active.
            self._abort()
            raise

    async def close(self):
        """Close the connection with bounded waiting.

        Only the owning task may close this transport.

        Closing an already detached connection is
        harmless.
        """

        self._check_owner()

        writer = self._detach()

        if writer is None:
            return

        try:
            writer.close()

            await asyncio.wait_for(
                writer.wait_closed(),
                timeout=self._close_timeout,
            )

        except asyncio.CancelledError:
            writer.transport.abort()
            raise

        except (
            asyncio.TimeoutError,
            OSError,
        ):
            writer.transport.abort()

        except BaseException:
            writer.transport.abort()
            raise

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ):
        await self.close()