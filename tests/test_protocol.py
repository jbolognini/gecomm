"""Independent synthetic SRTP short-message fixtures."""

import unittest

from gecomm import (
    ConfigurationError,
    PLCServiceError,
    ProtocolError,
)

from gecomm.protocol import (
    HEADER_SIZE,
    WordRead,
    decode_word_read,
    encode_word_read,
    frame_length,
    initialization_request,
    validate_initialization,
)


# Fixed fixtures are not constructed by the
# production encoder.
#
# Request: read one word at R100, sequence 6.
READ_R100 = bytes.fromhex(
    "0200060000000000"
    "0001000000000000"
    "0001000000000000"
    "00000000000006c0"
    "00000000100e0000"
    "0101040863000100"
    "0000000000000000"
)

# Synthetic reply containing 0x1234.
REPLY_R100 = bytes.fromhex(
    "0300060000000000"
    "0000000000000000"
    "0001000000000000"
    "00000000000006d4"
    "100e000000000000"
    "0101000034120000"
    "0000ff0000000000"
)


def modified(frame, offset, value):
    result = bytearray(frame)
    result[offset] = value
    return bytes(result)


class ProtocolTests(unittest.TestCase):

    def test_fixture_lengths(self):
        self.assertEqual(len(READ_R100), 56)
        self.assertEqual(len(REPLY_R100), 56)

    def test_initialization_request(self):
        self.assertEqual(
            initialization_request(),
            b"\x00" * 56,
        )

    def test_initialization_reply(self):
        reply = bytearray(56)
        reply[0] = 1
        reply[8] = 15

        validate_initialization(reply)

    def test_initialization_reserved_fields(self):
        reply = bytearray(56)
        reply[0] = 1
        reply[20] = 42

        validate_initialization(reply)

    def test_invalid_initialization(self):
        for reply in (
            bytes(56),
            b"\x01",
            b"\x03" + bytes(55),
            b"\x01" + bytes(56),
        ):
            with self.subTest(reply=reply):
                with self.assertRaises(ProtocolError):
                    validate_initialization(reply)

    def test_exact_read_request(self):
        self.assertEqual(
            encode_word_read(
                WordRead("R", 100), 6
            ),
            READ_R100,
        )

    def test_word_selectors(self):
        for area, selector in (
            ("R", 0x08),
            ("AI", 0x0A),
            ("AQ", 0x0C),
        ):
            frame = encode_word_read(
                WordRead(area, 1), 1
            )

            self.assertEqual(
                frame[43], selector
            )

    def test_zero_based_offset(self):
        frame = encode_word_read(
            WordRead("AI", 1), 1
        )

        self.assertEqual(
            frame[44:46], b"\x00\x00"
        )

    def test_multibyte_offset(self):
        frame = encode_word_read(
            WordRead("R", 257), 1
        )

        self.assertEqual(
            frame[44:46], b"\x00\x01"
        )

    def test_maximum_wire_offset(self):
        frame = encode_word_read(
            WordRead("R", 65536), 1
        )

        self.assertEqual(
            frame[44:46], b"\xff\xff"
        )

    def test_word_count(self):
        frame = encode_word_read(
            WordRead("R", 10, 3), 1
        )

        self.assertEqual(
            frame[46:48], b"\x03\x00"
        )

    def test_sequence_fields(self):
        for sequence in (0, 1, 127, 255):
            frame = encode_word_read(
                WordRead("R", 1), sequence
            )

            self.assertEqual(
                frame[2], sequence
            )

            self.assertEqual(
                frame[30], sequence
            )

            self.assertEqual(frame[3], 0)

    def test_invalid_sequence(self):
        for sequence in (
            -1, 256, True, "1", 1.5
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                encode_word_read(
                    WordRead("R", 1),
                    sequence,
                )

    def test_invalid_word_ranges(self):
        for start, count in (
            (0, 1),
            (-1, 1),
            (65537, 1),
            (65536, 2),
            (1, 0),
            (1, 513),
            (True, 1),
            (1, True),
        ):
            with self.subTest(
                start=start, count=count
            ):
                with self.assertRaises(
                    ConfigurationError
                ):
                    WordRead(
                        "R", start, count
                    )

    def test_invalid_word_area(self):
        for area in (
            "M", "I", "UNKNOWN", None
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                WordRead(area, 1)

    def test_short_frame_length(self):
        self.assertEqual(
            frame_length(REPLY_R100), 56
        )

    def test_extended_frame_length(self):
        frame = bytearray(REPLY_R100)
        frame[4:6] = b"\x00\x02"

        self.assertEqual(
            frame_length(frame),
            56 + 512,
        )

    def test_payload_limit(self):
        frame = bytearray(REPLY_R100)
        frame[4:6] = b"\x01\x04"

        with self.assertRaises(ProtocolError):
            frame_length(frame)

    def test_custom_payload_limit(self):
        frame = bytearray(REPLY_R100)
        frame[4] = 128

        with self.assertRaises(ProtocolError):
            frame_length(
                frame, max_payload=64
            )

        self.assertEqual(
            frame_length(
                frame, max_payload=128
            ),
            184,
        )

    def test_invalid_header_length(self):
        for size in (0, 4, 55, 57):
            with self.assertRaises(ProtocolError):
                frame_length(bytes(size))

    def test_decode_fixed_reply(self):
        result = decode_word_read(
            REPLY_R100,
            WordRead("R", 100),
            6,
        )

        self.assertEqual(
            result.payload, b"\x34\x12"
        )

        self.assertEqual(result.sequence, 6)

    def test_two_word_reply(self):
        frame = bytearray(REPLY_R100)
        frame[44:48] = bytes.fromhex(
            "0000803f"
        )

        result = decode_word_read(
            frame,
            WordRead("R", 100, 2),
            6,
        )

        self.assertEqual(
            result.payload,
            bytes.fromhex("0000803f"),
        )

    def test_three_word_reply(self):
        frame = bytearray(REPLY_R100)
        frame[44:50] = bytes.fromhex(
            "010002000300"
        )

        result = decode_word_read(
            frame,
            WordRead("R", 100, 3),
            6,
        )

        self.assertEqual(
            result.payload,
            bytes.fromhex("010002000300"),
        )

    def test_short_reply_padding_ignored(self):
        frame = bytearray(REPLY_R100)
        frame[46:50] = b"\xff" * 4

        result = decode_word_read(
            frame, WordRead("R", 100), 6
        )

        self.assertEqual(
            result.payload, b"\x34\x12"
        )

    def test_sequence_mismatch(self):
        with self.assertRaises(ProtocolError):
            decode_word_read(
                REPLY_R100,
                WordRead("R", 100),
                7,
            )

    def test_secondary_reply_sequence_not_assumed(self):
        reply = modified(
            REPLY_R100, 30, 99
        )

        result = decode_word_read(
            reply, WordRead("R", 100), 6
        )

        self.assertEqual(
            result.payload, b"\x34\x12"
        )

    def test_wrong_response_type(self):
        reply = modified(
            REPLY_R100, 0, 2
        )

        with self.assertRaises(ProtocolError):
            decode_word_read(
                reply, WordRead("R", 1), 6
            )

    def test_unknown_mailbox(self):
        reply = modified(
            REPLY_R100, 31, 0xFF
        )

        with self.assertRaises(ProtocolError):
            decode_word_read(
                reply, WordRead("R", 1), 6
            )

    def test_plc_error_status(self):
        reply = bytearray(REPLY_R100)
        reply[31] = 0xD1
        reply[42] = 1
        reply[43] = 0xE9

        with self.assertRaises(
            PLCServiceError
        ) as context:
            decode_word_read(
                reply, WordRead("R", 100), 6
            )

        self.assertEqual(
            context.exception.major, 1
        )

        self.assertEqual(
            context.exception.minor, 0xE9
        )

    def test_ack_with_error_status(self):
        reply = modified(
            REPLY_R100, 42, 1
        )

        with self.assertRaises(
            PLCServiceError
        ):
            decode_word_read(
                reply, WordRead("R", 1), 6
            )

    def test_error_without_status(self):
        reply = modified(
            REPLY_R100, 31, 0xD1
        )

        with self.assertRaises(ProtocolError):
            decode_word_read(
                reply, WordRead("R", 1), 6
            )

    def test_multipart_reply_rejected(self):
        reply = modified(
            REPLY_R100, 41, 2
        )

        with self.assertRaises(ProtocolError):
            decode_word_read(
                reply, WordRead("R", 1), 6
            )

    def test_truncated_reply(self):
        with self.assertRaises(ProtocolError):
            decode_word_read(
                REPLY_R100[:-1],
                WordRead("R", 1),
                6,
            )

    def test_trailing_bytes_rejected(self):
        with self.assertRaises(ProtocolError):
            decode_word_read(
                REPLY_R100 + b"\x00",
                WordRead("R", 1),
                6,
            )

    def test_extended_reply_wrong_size_rejected(self):
        reply = bytearray(REPLY_R100)
        reply[31] = 0x94
        reply[4] = 8
        reply.extend(bytes(8))

        with self.assertRaises(ProtocolError):
            decode_word_read(
                reply, WordRead("R", 1), 6
            )


if __name__ == "__main__":
    unittest.main()