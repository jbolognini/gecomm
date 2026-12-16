"""Stateless GE SRTP reference-memory wire codec.

Initial scope:

- Session initialization.
- Contiguous word-memory read requests.
- Aligned discrete-memory read requests.
- Short and extended read acknowledgments.
- Service error interpretation.
- Bounded frame-length inspection.

No sockets, asynchronous state or sequence allocation
belong in this module.

Protocol interpretations are documented in
docs/protocol.md.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from types import MappingProxyType

from .exceptions import (
    ConfigurationError,
    PLCServiceError,
    ProtocolError,
)


DEFAULT_PORT = 18245
HEADER_SIZE = 56

INITIALIZE = 0x00
INITIALIZE_ACK = 0x01
REQUEST = 0x02
RESPONSE = 0x03

SHORT_REQUEST = 0xC0
SHORT_ACK = 0xD4
SHORT_ERROR = 0xD1
EXTENDED_ACK = 0x94

READ_MEMORY = 0x04
WRITE_MEMORY = 0x07

# Initial short-write profile supports one or
# two physical words per request.
MAX_SHORT_WRITE_WORDS = 2

SHORT_DATA_CAPACITY = 6

# Implementation safety ceiling, not a verified
# universal controller transfer limit.
DEFAULT_MAX_PAYLOAD = 1024

WORD_SELECTORS = MappingProxyType({
    "R": 0x08,
    "AI": 0x0A,
    "AQ": 0x0C,
})

BYTE_SELECTORS = MappingProxyType({
    "I": 0x10,
    "Q": 0x12,
    "T": 0x14,
    "M": 0x16,
    "SA": 0x18,
    "SB": 0x1A,
    "SC": 0x1C,
    "S": 0x1E,
    "G": 0x38,
})

# Inventory only. Native bit transactions are
# not enabled merely by defining these selectors.
BIT_SELECTORS = MappingProxyType({
    "I": 0x46,
    "Q": 0x48,
    "T": 0x4A,
    "M": 0x4C,
    "SA": 0x4E,
    "SB": 0x50,
    "SC": 0x52,
    "S": 0x54,
    "G": 0x56,
})
_U16 = struct.Struct("<H")


def _bounded_integer(value, name, low, high):
    if (
        type(value) is not int
        or not low <= value <= high
    ):
        raise ConfigurationError(
            f"{name} must be an integer "
            f"between {low} and {high}"
        )

    return value


def _as_bytes(value):
    if not isinstance(
        value, (bytes, bytearray, memoryview)
    ):
        raise ProtocolError(
            "Expected a bytes-like SRTP frame"
        )

    return bytes(value)


def frame_length(
    header,
    *,
    max_payload=DEFAULT_MAX_PAYLOAD,
):
    """Calculate total frame length from a base header.

    The transport must acquire the entire 56-byte
    header before calling this function.

    This function only determines framing. It does
    not establish whether a message is supported.
    """

    _bounded_integer(
        max_payload, "max_payload", 0, 65535
    )

    header = _as_bytes(header)

    if len(header) != HEADER_SIZE:
        raise ProtocolError(
            "Expected exactly 56 header bytes"
        )

    extra = _U16.unpack_from(header, 4)[0]

    if extra > max_payload:
        raise ProtocolError(
            f"SRTP payload length {extra} "
            f"exceeds limit {max_payload}"
        )

    return HEADER_SIZE + extra


def _complete_frame(
    frame,
    *,
    max_payload=DEFAULT_MAX_PAYLOAD,
):
    frame = _as_bytes(frame)

    if len(frame) < HEADER_SIZE:
        raise ProtocolError(
            "Truncated SRTP header"
        )

    expected = frame_length(
        frame[:HEADER_SIZE],
        max_payload=max_payload,
    )

    if len(frame) != expected:
        raise ProtocolError(
            f"Incorrect SRTP frame length: "
            f"expected {expected}, got {len(frame)}"
        )

    return frame


def initialization_request() -> bytes:
    """Construct the initial session request."""

    return bytes(HEADER_SIZE)


def validate_initialization(frame):
    """Validate a complete initialization reply.

    Do not assign meanings to undocumented fields.
    """

    frame = _complete_frame(
        frame, max_payload=0
    )

    if frame[0] != INITIALIZE_ACK:
        raise ProtocolError(
            "Unexpected initialization response"
        )


@dataclass(frozen=True)
class WordRead:
    """One contiguous word-memory read.

    start is the public one-based register address.

    count is the number of physical 16-bit words,
    not the number of application data values.
    """

    area: str
    start: int
    count: int = 1

    def __post_init__(self):
        if (
            not isinstance(self.area, str)
            or self.area not in WORD_SELECTORS
        ):
            raise ConfigurationError(
                f"Unsupported word area: {self.area!r}"
            )

        _bounded_integer(
            self.start, "start", 1, 65536
        )

        _bounded_integer(
            self.count,
            "count",
            1,
            DEFAULT_MAX_PAYLOAD // 2,
        )

        if self.start + self.count - 1 > 65536:
            raise ConfigurationError(
                "Word range exceeds wire address space"
            )

    @property
    def selector(self):
        return WORD_SELECTORS[self.area]

    @property
    def offset(self):
        return self.start - 1

    @property
    def payload_size(self):
        return self.count * 2


@dataclass(frozen=True)
class DiscreteRead:
    """One logical discrete range acquired by bytes.

    start is the one-based PLC bit reference.

    count is the number of requested Boolean values.

    The wire offset and count are expressed in
    bytes, not individual bits.

    The returned wire payload may include neighboring
    bits. normalize() extracts only requested bits.
    """

    area: str
    start: int
    count: int = 1

    def __post_init__(self):
        if (
            not isinstance(self.area, str)
            or self.area not in BYTE_SELECTORS
        ):
            raise ConfigurationError(
                f"Unsupported discrete area: {self.area!r}"
            )

        _bounded_integer(
            self.start, "start", 1, 65536 * 8
        )

        _bounded_integer(
            self.count,
            "count",
            1,
            DEFAULT_MAX_PAYLOAD * 8,
        )

        if self.start + self.count - 1 > 65536 * 8:
            raise ConfigurationError(
                "Discrete range exceeds wire address space"
            )

        if self.payload_size > DEFAULT_MAX_PAYLOAD:
            raise ConfigurationError(
                "Aligned discrete transfer exceeds "
                "payload limit"
            )

    @property
    def selector(self):
        return BYTE_SELECTORS[self.area]

    @property
    def offset(self):
        """Zero-based byte offset."""

        return (self.start - 1) // 8

    @property
    def bit_shift(self):
        """Requested start within the first byte."""

        return (self.start - 1) % 8

    @property
    def payload_size(self):
        """Number of physical bytes acquired."""

        return (
            self.bit_shift + self.count + 7
        ) // 8

    @property
    def normalized_size(self):
        """Number of bytes after extracting requested bits."""

        return (self.count + 7) // 8

    @property
    def aligned_start(self):
        """First physical bit acquired."""

        return self.offset * 8 + 1

    @property
    def aligned_stop(self):
        """Exclusive physical bit boundary."""

        return (
            self.aligned_start
            + self.payload_size * 8
        )

    def normalize(self, payload):
        """Return requested bits packed from bit zero.

        This conversion is independent of any
        unaligned native bit-selector conventions.
        """

        payload = _as_bytes(payload)

        if len(payload) != self.payload_size:
            raise ProtocolError(
                "Incorrect discrete memory payload size"
            )

        raw = int.from_bytes(payload, "little")

        selected = (
            raw >> self.bit_shift
        ) & ((1 << self.count) - 1)

        return selected.to_bytes(
            self.normalized_size,
            "little",
        )


@dataclass(frozen=True)
class ReadReply:
    """Validated raw physical-memory response."""

    sequence: int
    payload: bytes


def encode_memory_read(
    request: WordRead | DiscreteRead,
    sequence: int,
) -> bytes:
    """Construct a short SRTP memory read request.

    A short read request may produce an extended
    response when the requested payload is large.
    """

    if not isinstance(
        request, (WordRead, DiscreteRead)
    ):
        raise ConfigurationError(
            "Expected a memory read descriptor"
        )

    _bounded_integer(
        sequence, "sequence", 0, 255
    )

    frame = bytearray(HEADER_SIZE)

    frame[0] = REQUEST
    frame[2] = sequence

    # Conventional request header values observed
    # in publicly available implementations.
    frame[9] = 1
    frame[17] = 1

    frame[30] = sequence
    frame[31] = SHORT_REQUEST

    # Conventional reference-memory mailbox.
    frame[36:40] = bytes.fromhex(
        "100e0000"
    )

    frame[40:42] = b"\x01\x01"

    frame[42] = READ_MEMORY
    frame[43] = request.selector

    _U16.pack_into(
        frame, 44, request.offset
    )

    wire_count = (
        request.count
        if isinstance(request, WordRead)
        else request.payload_size
    )

    _U16.pack_into(
        frame, 46, wire_count
    )

    return bytes(frame)


def decode_memory_read(
    frame,
    request: WordRead | DiscreteRead,
    sequence: int,
) -> ReadReply:
    """Validate short or extended memory responses.

    The provisional extended profile uses the common
    acknowledgment status and packet fields documented
    by the published CISA parser.

    Unrecognized extended header variants and
    multipart messages require further validation.
    """

    if not isinstance(
        request, (WordRead, DiscreteRead)
    ):
        raise ConfigurationError(
            "Expected a memory read descriptor"
        )

    _bounded_integer(
        sequence, "sequence", 0, 255
    )

    frame = _complete_frame(frame)

    if frame[0] != RESPONSE:
        raise ProtocolError(
            "Unexpected SRTP response type"
        )

    if frame[2] != sequence:
        raise ProtocolError(
            f"SRTP sequence mismatch: expected "
            f"{sequence}, got {frame[2]}"
        )

    mailbox = frame[31]

    if mailbox not in (
        SHORT_ACK,
        SHORT_ERROR,
        EXTENDED_ACK,
    ):
        raise ProtocolError(
            f"Unsupported response mailbox "
            f"0x{mailbox:02X}"
        )

    if (
        mailbox != EXTENDED_ACK
        and len(frame) != HEADER_SIZE
    ):
        raise ProtocolError(
            "Unexpected short-response payload"
        )

    if frame[40:42] != b"\x01\x01":
        raise ProtocolError(
            "Unsupported multipart response"
        )

    major = frame[42]
    minor = frame[43]

    if major or minor:
        raise PLCServiceError(
            major, minor
        )

    if mailbox == SHORT_ERROR:
        raise ProtocolError(
            "Error response has no status code"
        )

    expected_size = request.payload_size

    if mailbox == EXTENDED_ACK:
        payload = frame[HEADER_SIZE:]

        if len(payload) != expected_size:
            raise ProtocolError(
                f"Incorrect extended memory payload: "
                f"expected {expected_size} bytes, "
                f"got {len(payload)}"
            )

    else:
        if expected_size > SHORT_DATA_CAPACITY:
            raise ProtocolError(
                "Short response cannot contain "
                "requested memory range"
            )

        payload = frame[
            44:44 + expected_size
        ]

    return ReadReply(
        sequence=sequence,
        payload=payload,
    )


@dataclass(frozen=True)
class WordWrite:
    """Immutable short register-write descriptor.

    The initial write profile supports R memory
    and exactly one or two physical words.

    start is a one-based physical register address.

    payload is already encoded in PLC memory byte
    order. Application data type interpretation
    belongs to the execution layer.

    Constructing this descriptor does not authorize
    or transmit a write.
    """

    area: str
    start: int
    payload: bytes

    def __post_init__(self):
        if self.area != "R":
            raise ConfigurationError(
                "Initial write profile supports "
                "R memory only"
            )

        _bounded_integer(
            self.start, "start", 1, 65536
        )

        if not isinstance(
            self.payload,
            (bytes, bytearray, memoryview),
        ):
            raise ConfigurationError(
                "Write payload must be bytes-like"
            )

        payload = bytes(self.payload)

        if len(payload) not in (2, 4):
            raise ConfigurationError(
                "Short register writes require "
                "exactly one or two words"
            )

        object.__setattr__(
            self, "payload", payload
        )

        if self.start + self.count - 1 > 65536:
            raise ConfigurationError(
                "Write range exceeds wire address space"
            )

    @property
    def count(self):
        return len(self.payload) // 2

    @property
    def offset(self):
        return self.start - 1

    @property
    def selector(self):
        return WORD_SELECTORS[self.area]

    @property
    def payload_size(self):
        return len(self.payload)


@dataclass(frozen=True)
class BitWrite:
    """Immutable native single-bit write descriptor.

    The initial discrete-write profile permits
    M memory only.

    Unlike aligned byte-oriented discrete reads,
    the native bit selector addresses a single
    physical bit directly.
    """

    area: str
    start: int
    value: bool

    def __post_init__(self):
        if self.area != "M":
            raise ConfigurationError(
                "Native bit writes currently "
                "support M memory only"
            )

        _bounded_integer(
            self.start, "start", 1, 65536
        )

        if type(self.value) is not bool:
            raise ConfigurationError(
                "BitWrite value must be Boolean"
            )

    @property
    def selector(self):
        return BIT_SELECTORS[self.area]

    @property
    def offset(self):
        return self.start - 1

    @property
    def count(self):
        return 1

    @property
    def payload_size(self):
        return 1

    @property
    def payload(self):
        """Normalized application representation."""

        return bytes((int(self.value),))


@dataclass(frozen=True)
class WriteReply:
    """A structurally valid write acknowledgment.

    This represents acknowledgment under the
    selected protocol profile, not independently
    verified PLC memory contents.
    """

    sequence: int


def encode_word_write(
    request: WordWrite,
    sequence: int,
) -> bytes:
    """Encode one short register-write request.

    The short write shares the conventional
    physical-memory request header.

    The service code distinguishes a write from
    a read. The encoded value occupies the
    inline request data field.
    """

    if not isinstance(request, WordWrite):
        raise ConfigurationError(
            "Expected a WordWrite descriptor"
        )

    frame = bytearray(
        encode_memory_read(
            WordRead(
                request.area,
                request.start,
                request.count,
            ),
            sequence,
        )
    )

    frame[42] = WRITE_MEMORY

    frame[
        48:48 + request.payload_size
    ] = request.payload

    return bytes(frame)


def decode_word_write(
    frame,
    request: WordWrite,
    sequence: int,
) -> WriteReply:
    """Validate a short write acknowledgment.

    A malformed response is not proof that the
    write failed or that the PLC rejected it.

    The execution layer must classify that
    situation as uncertain when transmission
    may already have started.
    """

    if not isinstance(request, WordWrite):
        raise ConfigurationError(
            "Expected a WordWrite descriptor"
        )

    return _decode_short_write_ack(
        frame, sequence
    )


def _decode_short_write_ack(
    frame,
    sequence,
):
    """Common short physical-write acknowledgment."""

    _bounded_integer(
        sequence, "sequence", 0, 255
    )

    frame = _complete_frame(
        frame, max_payload=0
    )

    if frame[0] != RESPONSE:
        raise ProtocolError(
            "Unexpected write response type"
        )

    if frame[2] != sequence:
        raise ProtocolError(
            f"Write response sequence mismatch: "
            f"expected {sequence}, got {frame[2]}"
        )

    mailbox = frame[31]

    if mailbox not in (
        SHORT_ACK,
        SHORT_ERROR,
    ):
        raise ProtocolError(
            f"Unsupported write response mailbox "
            f"0x{mailbox:02X}"
        )

    if frame[40:42] != b"\x01\x01":
        raise ProtocolError(
            "Unsupported multipart write response"
        )

    major = frame[42]
    minor = frame[43]

    if major or minor:
        raise PLCServiceError(
            major, minor
        )

    if mailbox != SHORT_ACK:
        raise ProtocolError(
            "Write error response has no status code"
        )

    # Inline acknowledgment bytes are not assumed
    # to contain an echo of the requested value.
    #
    # Actual readback verification is a separate
    # physical memory acquisition.

    return WriteReply(
        sequence=sequence
    )
def encode_bit_write(
    request: BitWrite,
    sequence: int,
) -> bytes:
    """Encode one native marker-bit write.

    The request addresses one individual bit.

    No neighboring bits are read, reconstructed
    or included in the write.
    """

    if not isinstance(request, BitWrite):
        raise ConfigurationError(
            "Expected a BitWrite descriptor"
        )

    frame = bytearray(
        encode_memory_read(
            WordRead("R", 1),
            sequence,
        )
    )

    frame[42] = WRITE_MEMORY
    frame[43] = request.selector

    frame[44:46] = request.offset.to_bytes(
        2, "little"
    )

    frame[46:48] = b"\x01\x00"

    # Native bit-write representation differs
    # from the normalized packed BOOL datatype.
    frame[48] = (
        0xFF if request.value else 0x00
    )

    return bytes(frame)


def decode_bit_write(
    frame,
    request: BitWrite,
    sequence: int,
) -> WriteReply:
    """Decode a native bit-write acknowledgment."""

    if not isinstance(request, BitWrite):
        raise ConfigurationError(
            "Expected a BitWrite descriptor"
        )

    return _decode_short_write_ack(
        frame, sequence
    )


def encode_memory_write(
    request: WordWrite | BitWrite,
    sequence: int,
) -> bytes:
    """Dispatch an implemented physical write."""

    if isinstance(request, WordWrite):
        return encode_word_write(
            request, sequence
        )

    if isinstance(request, BitWrite):
        return encode_bit_write(
            request, sequence
        )

    raise ConfigurationError(
        "Unsupported physical write descriptor"
    )


def decode_memory_write(
    frame,
    request: WordWrite | BitWrite,
    sequence: int,
) -> WriteReply:
    """Dispatch physical write acknowledgment decoding."""

    if isinstance(request, WordWrite):
        return decode_word_write(
            frame, request, sequence
        )

    if isinstance(request, BitWrite):
        return decode_bit_write(
            frame, request, sequence
        )

    raise ConfigurationError(
        "Unsupported physical write descriptor"
    )
def encode_word_read(
    request: WordRead,
    sequence: int,
) -> bytes:
    """Word-specific convenience encoder."""

    if not isinstance(request, WordRead):
        raise ConfigurationError(
            "Expected a WordRead descriptor"
        )

    return encode_memory_read(
        request, sequence
    )


def decode_word_read(
    frame,
    request: WordRead,
    sequence: int,
) -> ReadReply:
    """Word-specific convenience decoder."""

    if not isinstance(request, WordRead):
        raise ConfigurationError(
            "Expected a WordRead descriptor"
        )

    return decode_memory_read(
        frame, request, sequence
    )


def encode_discrete_read(
    request: DiscreteRead,
    sequence: int,
) -> bytes:
    """Encode an aligned byte acquisition."""

    if not isinstance(request, DiscreteRead):
        raise ConfigurationError(
            "Expected a DiscreteRead descriptor"
        )

    return encode_memory_read(
        request, sequence
    )


def decode_discrete_read(
    frame,
    request: DiscreteRead,
    sequence: int,
) -> ReadReply:
    """Decode and normalize the requested Boolean range."""

    if not isinstance(request, DiscreteRead):
        raise ConfigurationError(
            "Expected a DiscreteRead descriptor"
        )

    reply = decode_memory_read(
        frame, request, sequence
    )

    return ReadReply(
        sequence=reply.sequence,
        payload=request.normalize(reply.payload),
    )