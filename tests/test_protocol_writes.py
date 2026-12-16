"""Independent synthetic short-write codec fixtures.

No test opens a PLC connection or transmits
a write to a network endpoint.
"""

import unittest

from dataclasses import FrozenInstanceError

from gecomm import (
    ConfigurationError,
    PLCServiceError,
    ProtocolError,
    get_dtype,
)

from gecomm.protocol import (
    WordRead,
    WordWrite,
    WriteReply,
    decode_word_write,
    encode_word_write,
)


# Synthetic short request for one physical word.
WRITE_ONE_WORD = bytes.fromhex(
    "0200060000000000"
    "0001000000000000"
    "0001000000000000"
    "00000000000006c0"
    "00000000100e0000"
    "0101070863000100"
    "3412000000000000"
)

# Synthetic short request for two physical words.
WRITE_TWO_WORDS = bytes.fromhex(
    "0200060000000000"
    "0001000000000000"
    "0001000000000000"
    "00000000000006c0"
    "00000000100e0000"
    "0101070863000200"
    "0000803f00000000"
)

# Synthetic common short acknowledgment.
WRITE_ACK = bytes.fromhex(
    "0300060000000000"
    "0000000000000000"
    "0001000000000000"
    "00000000000006d4"
    "100e000000000000"
    "0101000000000000"
    "0000ff0000000000"
)


class WordWriteTests(unittest.TestCase):

    def setUp(self):
        self.request = WordWrite(
            "R",
            100,
            b"\x34\x12",
        )

    def test_fixture_lengths(self):
        for frame in (
            WRITE_ONE_WORD,
            WRITE_TWO_WORDS,
            WRITE_ACK,
        ):
            self.assertEqual(
                len(frame), 56
            )

    def test_exact_one_word_request(self):
        self.assertEqual(
            encode_word_write(
                self.request, 6
            ),
            WRITE_ONE_WORD,
        )

    def test_exact_two_word_request(self):
        request = WordWrite(
            "R",
            100,
            bytes.fromhex("0000803f"),
        )

        self.assertEqual(
            encode_word_write(
                request, 6
            ),
            WRITE_TWO_WORDS,
        )

    def test_descriptor_metadata(self):
        self.assertEqual(
            self.request.area, "R"
        )

        self.assertEqual(
            self.request.start, 100
        )

        self.assertEqual(
            self.request.offset, 99
        )

        self.assertEqual(
            self.request.count, 1
        )

        self.assertEqual(
            self.request.selector, 0x08
        )

        self.assertEqual(
            self.request.payload_size, 2
        )

    def test_descriptor_immutable(self):
        with self.assertRaises(
            FrozenInstanceError
        ):
            self.request.start = 200

    def test_payload_snapshot(self):
        original = bytearray(
            b"\x34\x12"
        )

        request = WordWrite(
            "R", 100, original
        )

        original[0] = 0

        self.assertEqual(
            request.payload,
            b"\x34\x12",
        )

        self.assertIsInstance(
            request.payload, bytes
        )

    def test_signed_word_encoding(self):
        payload = get_dtype(
            "INT"
        ).encode(-1234)

        request = WordWrite(
            "R", 1, payload
        )

        frame = encode_word_write(
            request, 6
        )

        self.assertEqual(
            frame[48:50],
            bytes.fromhex("2efb"),
        )

    def test_dint_encoding(self):
        request = WordWrite(
            "R",
            100,
            get_dtype("DINT").encode(
                -123456
            ),
        )

        frame = encode_word_write(
            request, 6
        )

        self.assertEqual(
            frame[46:48],
            b"\x02\x00",
        )

        self.assertEqual(
            frame[48:52],
            bytes.fromhex("c01dfeff"),
        )

    def test_real_encoding(self):
        request = WordWrite(
            "R",
            100,
            get_dtype("REAL").encode(
                1.0
            ),
        )

        self.assertEqual(
            encode_word_write(
                request, 6
            ),
            WRITE_TWO_WORDS,
        )

    def test_zero_word_encoding(self):
        request = WordWrite(
            "R",
            100,
            b"\x00\x00",
        )

        frame = encode_word_write(
            request, 6
        )

        self.assertEqual(
            frame[46:48],
            b"\x01\x00",
        )

        self.assertEqual(
            frame[48:50],
            b"\x00\x00",
        )

    def test_address_boundaries(self):
        request = WordWrite(
            "R",
            65536,
            b"\x00\x00",
        )

        frame = encode_word_write(
            request, 6
        )

        self.assertEqual(
            frame[44:46],
            b"\xff\xff",
        )

        with self.assertRaises(
            ConfigurationError
        ):
            WordWrite(
                "R",
                65536,
                bytes(4),
            )

    def test_invalid_address(self):
        for address in (
            0, -1, 65537,
            True, 1.5, "100",
        ):
            with self.subTest(address=address):
                with self.assertRaises(
                    ConfigurationError
                ):
                    WordWrite(
                        "R",
                        address,
                        bytes(2),
                    )

    def test_invalid_payload_size(self):
        for size in (
            0, 1, 3, 5, 6, 8, 1024,
        ):
            with self.subTest(size=size):
                with self.assertRaises(
                    ConfigurationError
                ):
                    WordWrite(
                        "R",
                        100,
                        bytes(size),
                    )

    def test_invalid_payload_type(self):
        for payload in (
            None, 1234, "1234",
            [1, 2], True,
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                WordWrite(
                    "R", 100, payload
                )

    def test_unsupported_write_areas(self):
        for area in (
            "AI", "AQ", "I", "Q",
            "M", "G", "S", "SA",
            "SB", "SC", "T", None,
        ):
            with self.subTest(area=area):
                with self.assertRaises(
                    ConfigurationError
                ):
                    WordWrite(
                        area,
                        100,
                        bytes(2),
                    )

    def test_sequence_range(self):
        for sequence in (
            0, 1, 127, 255
        ):
            frame = encode_word_write(
                self.request,
                sequence,
            )

            self.assertEqual(
                frame[2], sequence
            )

            self.assertEqual(
                frame[30], sequence
            )

        for sequence in (
            -1, 256, True, "6"
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                encode_word_write(
                    self.request,
                    sequence,
                )

    def test_descriptor_type_validation(self):
        with self.assertRaises(
            ConfigurationError
        ):
            encode_word_write(
                WordRead("R", 100),
                6,
            )

    def test_successful_acknowledgment(self):
        reply = decode_word_write(
            WRITE_ACK,
            self.request,
            6,
        )

        self.assertIsInstance(
            reply, WriteReply
        )

        self.assertEqual(
            reply.sequence, 6
        )

    def test_acknowledgment_not_value_echo(self):
        frame = bytearray(WRITE_ACK)

        frame[44:50] = (
            b"\xff" * 6
        )

        reply = decode_word_write(
            frame,
            self.request,
            6,
        )

        self.assertEqual(
            reply.sequence, 6
        )

    def test_plc_service_rejection(self):
        frame = bytearray(WRITE_ACK)

        frame[31] = 0xD1
        frame[42:44] = b"\x01\x07"

        with self.assertRaises(
            PLCServiceError
        ) as context:
            decode_word_write(
                frame,
                self.request,
                6,
            )

        self.assertEqual(
            context.exception.major, 1
        )

        self.assertEqual(
            context.exception.minor, 7
        )

    def test_nonzero_ack_status(self):
        frame = bytearray(WRITE_ACK)

        frame[42:44] = b"\x01\x07"

        with self.assertRaises(
            PLCServiceError
        ):
            decode_word_write(
                frame,
                self.request,
                6,
            )

    def test_error_without_status(self):
        frame = bytearray(WRITE_ACK)

        frame[31] = 0xD1

        with self.assertRaises(
            ProtocolError
        ):
            decode_word_write(
                frame,
                self.request,
                6,
            )

    def test_sequence_mismatch(self):
        with self.assertRaises(
            ProtocolError
        ):
            decode_word_write(
                WRITE_ACK,
                self.request,
                7,
            )

    def test_wrong_response_type(self):
        frame = bytearray(WRITE_ACK)

        frame[0] = 2

        with self.assertRaises(
            ProtocolError
        ):
            decode_word_write(
                frame,
                self.request,
                6,
            )

    def test_unknown_mailbox(self):
        frame = bytearray(WRITE_ACK)

        frame[31] = 0xFF

        with self.assertRaises(
            ProtocolError
        ):
            decode_word_write(
                frame,
                self.request,
                6,
            )

    def test_multipart_acknowledgment(self):
        frame = bytearray(WRITE_ACK)

        frame[41] = 2

        with self.assertRaises(
            ProtocolError
        ):
            decode_word_write(
                frame,
                self.request,
                6,
            )

    def test_extended_acknowledgment_unsupported(self):
        frame = bytearray(WRITE_ACK)

        frame[31] = 0x94
        frame[4:6] = b"\x02\x00"
        frame.extend(b"\x00\x00")

        with self.assertRaises(
            ProtocolError
        ):
            decode_word_write(
                frame,
                self.request,
                6,
            )

    def test_malformed_frame_lengths(self):
        for frame in (
            b"",
            WRITE_ACK[:-1],
            WRITE_ACK + b"\x00",
        ):
            with self.assertRaises(
                ProtocolError
            ):
                decode_word_write(
                    frame,
                    self.request,
                    6,
                )


if __name__ == "__main__":
    unittest.main()