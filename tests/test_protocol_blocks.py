"""Synthetic block-read and discrete-memory fixtures.

No fixture is constructed by the production encoder.
"""

import unittest

from gecomm import (
    ConfigurationError,
    PLCServiceError,
    ProtocolError,
    get_dtype,
)

from gecomm.protocol import (
    BIT_SELECTORS,
    BYTE_SELECTORS,
    DiscreteRead,
    WordRead,
    decode_discrete_read,
    decode_memory_read,
    decode_word_read,
    encode_discrete_read,
    encode_memory_read,
    encode_word_read,
    frame_length,
)


# Read 100 words beginning at R100.
READ_100_WORDS = bytes.fromhex(
    "0200060000000000"
    "0001000000000000"
    "0001000000000000"
    "00000000000006c0"
    "00000000100e0000"
    "0101040863006400"
    "0000000000000000"
)

# Extended response containing four words:
# 0x1234, 0x5678, 0x0001, 0xFFFF.
REPLY_FOUR_WORDS = bytes.fromhex(
    "0300060008000000"
    "0000000000000000"
    "0001000000000000"
    "0000000000000694"
    "100e000000000000"
    "0101000000000000"
    "0101040800000000"
    "341278560100ffff"
)

# Read I7 through I16 as two aligned bytes.
READ_I7_TO_I16 = bytes.fromhex(
    "0200060000000000"
    "0001000000000000"
    "0001000000000000"
    "00000000000006c0"
    "00000000100e0000"
    "0101041000000200"
    "0000000000000000"
)

# Input bytes C8 08.
REPLY_INPUT_BYTES = bytes.fromhex(
    "0300060000000000"
    "0000000000000000"
    "0001000000000000"
    "00000000000006d4"
    "100e000000000000"
    "01010000c8080000"
    "0000ff0000000000"
)


def extended_fixture(payload):
    """Independent synthetic acknowledgment builder."""

    header = bytearray(
        REPLY_FOUR_WORDS[:56]
    )

    header[4:6] = len(payload).to_bytes(
        2, "little"
    )

    return bytes(header) + payload


class BlockProtocolTests(unittest.TestCase):

    def test_exact_block_request(self):
        self.assertEqual(
            encode_word_read(
                WordRead("R", 100, 100), 6
            ),
            READ_100_WORDS,
        )

    def test_block_request_remains_short(self):
        request = WordRead("R", 1, 512)

        frame = encode_memory_read(
            request, 6
        )

        self.assertEqual(len(frame), 56)
        self.assertEqual(
            frame[4:6], b"\x00\x00"
        )
        self.assertEqual(
            frame[46:48], b"\x00\x02"
        )

    def test_extended_fixed_reply(self):
        reply = decode_word_read(
            REPLY_FOUR_WORDS,
            WordRead("R", 100, 4),
            6,
        )

        self.assertEqual(
            get_dtype("WORD").decode_array(
                reply.payload, 4
            ),
            (4660, 22136, 1, 65535),
        )

    def test_extended_real_array(self):
        payload = bytes.fromhex(
            "0000803f000000c00000cc41"
        )

        reply = decode_word_read(
            extended_fixture(payload),
            WordRead("R", 100, 6),
            6,
        )

        self.assertEqual(
            get_dtype("REAL").decode_array(
                reply.payload, 3
            ),
            (1.0, -2.0, 25.5),
        )

    def test_maximum_payload(self):
        payload = bytes(range(256)) * 4

        reply = decode_word_read(
            extended_fixture(payload),
            WordRead("R", 1, 512),
            6,
        )

        self.assertEqual(
            reply.payload, payload
        )

    def test_short_extended_response(self):
        # A small payload in an extended
        # acknowledgment is accepted if its
        # exact length matches the request.
        payload = b"\x34\x12"

        reply = decode_word_read(
            extended_fixture(payload),
            WordRead("R", 100),
            6,
        )

        self.assertEqual(
            reply.payload, payload
        )

    def test_extended_frame_length(self):
        self.assertEqual(
            frame_length(
                REPLY_FOUR_WORDS[:56]
            ),
            64,
        )

    def test_extended_length_mismatch(self):
        for count in (3, 5, 10):
            with self.subTest(count=count):
                with self.assertRaises(
                    ProtocolError
                ):
                    decode_word_read(
                        REPLY_FOUR_WORDS,
                        WordRead("R", 100, count),
                        6,
                    )

    def test_extended_truncation(self):
        with self.assertRaises(ProtocolError):
            decode_word_read(
                REPLY_FOUR_WORDS[:-1],
                WordRead("R", 100, 4),
                6,
            )

    def test_extended_trailing_data(self):
        with self.assertRaises(ProtocolError):
            decode_word_read(
                REPLY_FOUR_WORDS + b"\x00",
                WordRead("R", 100, 4),
                6,
            )

    def test_extended_sequence_mismatch(self):
        with self.assertRaises(ProtocolError):
            decode_word_read(
                REPLY_FOUR_WORDS,
                WordRead("R", 100, 4),
                7,
            )

    def test_extended_multipart_rejected(self):
        frame = bytearray(REPLY_FOUR_WORDS)
        frame[41] = 2

        with self.assertRaises(ProtocolError):
            decode_word_read(
                frame,
                WordRead("R", 100, 4),
                6,
            )

    def test_extended_status_failure(self):
        frame = bytearray(REPLY_FOUR_WORDS)
        frame[42:44] = b"\x05\xe9"

        with self.assertRaises(
            PLCServiceError
        ) as context:
            decode_word_read(
                frame,
                WordRead("R", 100, 4),
                6,
            )

        self.assertEqual(
            context.exception.major, 5
        )
        self.assertEqual(
            context.exception.minor, 0xE9
        )

    def test_short_response_for_large_read(self):
        with self.assertRaises(ProtocolError):
            decode_word_read(
                REPLY_INPUT_BYTES,
                WordRead("R", 100, 4),
                6,
            )

    def test_word_range_at_wire_boundary(self):
        request = WordRead(
            "R", 65533, 4
        )

        self.assertEqual(
            request.offset, 65532
        )

        with self.assertRaises(
            ConfigurationError
        ):
            WordRead("R", 65534, 4)

    def test_exact_discrete_request(self):
        self.assertEqual(
            encode_discrete_read(
                DiscreteRead("I", 7, 10),
                6,
            ),
            READ_I7_TO_I16,
        )

    def test_discrete_byte_boundaries(self):
        for address, offset, shift in (
            (1, 0, 0),
            (5, 0, 4),
            (8, 0, 7),
            (9, 1, 0),
            (16, 1, 7),
            (17, 2, 0),
        ):
            with self.subTest(address=address):
                request = DiscreteRead(
                    "M", address
                )

                self.assertEqual(
                    request.offset, offset
                )
                self.assertEqual(
                    request.bit_shift, shift
                )
                self.assertEqual(
                    request.payload_size, 1
                )

    def test_discrete_wire_count(self):
        request = DiscreteRead(
            "M", 8, 2
        )

        frame = encode_memory_read(
            request, 6
        )

        self.assertEqual(
            frame[43], 0x16
        )
        self.assertEqual(
            frame[44:46], b"\x00\x00"
        )
        self.assertEqual(
            frame[46:48], b"\x02\x00"
        )

    def test_all_discrete_selectors(self):
        for area, selector in (
            ("I", 0x10),
            ("Q", 0x12),
            ("T", 0x14),
            ("M", 0x16),
            ("SA", 0x18),
            ("SB", 0x1A),
            ("SC", 0x1C),
            ("S", 0x1E),
            ("G", 0x38),
        ):
            with self.subTest(area=area):
                frame = encode_discrete_read(
                    DiscreteRead(area, 1),
                    6,
                )

                self.assertEqual(
                    frame[43], selector
                )

    def test_bit_selector_inventory(self):
        expected = {
            "I": 0x46,
            "Q": 0x48,
            "T": 0x4A,
            "M": 0x4C,
            "SA": 0x4E,
            "SB": 0x50,
            "SC": 0x52,
            "S": 0x54,
            "G": 0x56,
        }

        self.assertEqual(
            dict(BIT_SELECTORS), expected
        )

    def test_selector_tables_immutable(self):
        for table in (
            BYTE_SELECTORS,
            BIT_SELECTORS,
        ):
            with self.assertRaises(TypeError):
                table["OTHER"] = 0

    def test_raw_discrete_reply(self):
        reply = decode_memory_read(
            REPLY_INPUT_BYTES,
            DiscreteRead("I", 7, 10),
            6,
        )

        self.assertEqual(
            reply.payload, b"\xc8\x08"
        )

    def test_normalized_unaligned_reply(self):
        reply = decode_discrete_read(
            REPLY_INPUT_BYTES,
            DiscreteRead("I", 7, 10),
            6,
        )

        self.assertEqual(
            reply.payload, b"\x23\x00"
        )

        self.assertEqual(
            get_dtype("BOOL").decode_array(
                reply.payload, 10
            ),
            (
                True, True, False, False,
                False, True, False, False,
                False, False,
            ),
        )

    def test_individual_boolean_extraction(self):
        for index, expected in (
            (1, False),
            (4, True),
            (5, False),
            (7, True),
            (8, True),
        ):
            with self.subTest(index=index):
                reply = decode_discrete_read(
                    REPLY_INPUT_BYTES,
                    DiscreteRead("I", index),
                    6,
                )

                self.assertIs(
                    get_dtype("BOOL").decode(
                        reply.payload
                    ),
                    expected,
                )

    def test_neighboring_bits_removed(self):
        request = DiscreteRead(
            "M", 7, 3
        )

        self.assertEqual(
            request.normalize(b"\xff\xff"),
            b"\x07",
        )

    def test_aligned_range_metadata(self):
        request = DiscreteRead(
            "I", 7, 10
        )

        self.assertEqual(
            request.aligned_start, 1
        )
        self.assertEqual(
            request.aligned_stop, 17
        )
        self.assertEqual(
            request.normalized_size, 2
        )

    def test_normalized_size_differs_from_wire_size(self):
        request = DiscreteRead(
            "M", 8, 2
        )

        self.assertEqual(
            request.payload_size, 2
        )
        self.assertEqual(
            request.normalized_size, 1
        )

        self.assertEqual(
            request.normalize(b"\x80\x01"),
            b"\x03",
        )

    def test_extended_discrete_reply(self):
        payload = b"\xff" * 125

        reply = decode_discrete_read(
            extended_fixture(payload),
            DiscreteRead("M", 1, 1000),
            6,
        )

        values = get_dtype(
            "BOOL"
        ).decode_array(
            reply.payload, 1000
        )

        self.assertEqual(len(values), 1000)
        self.assertTrue(all(values))

    def test_extended_unaligned_discrete_reply(self):
        request = DiscreteRead(
            "M", 8, 64
        )

        self.assertEqual(
            request.payload_size, 9
        )

        reply = decode_discrete_read(
            extended_fixture(b"\xff" * 9),
            request,
            6,
        )

        self.assertEqual(
            reply.payload, b"\xff" * 8
        )

    def test_discrete_payload_limit(self):
        request = DiscreteRead(
            "M", 1, 8192
        )

        self.assertEqual(
            request.payload_size, 1024
        )

        with self.assertRaises(
            ConfigurationError
        ):
            DiscreteRead("M", 2, 8192)

    def test_discrete_wire_boundary(self):
        request = DiscreteRead(
            "M", 524288
        )

        self.assertEqual(
            request.offset, 65535
        )
        self.assertEqual(
            request.bit_shift, 7
        )

        with self.assertRaises(
            ConfigurationError
        ):
            DiscreteRead("M", 524288, 2)

    def test_invalid_discrete_ranges(self):
        for area, start, count in (
            ("R", 1, 1),
            ("UNKNOWN", 1, 1),
            ("M", 0, 1),
            ("M", True, 1),
            ("M", 1, 0),
            ("M", 1, True),
            ("M", 1, 8193),
        ):
            with self.subTest(
                area=area,
                start=start,
                count=count,
            ):
                with self.assertRaises(
                    ConfigurationError
                ):
                    DiscreteRead(
                        area, start, count
                    )

    def test_invalid_normalized_payload(self):
        request = DiscreteRead(
            "M", 8, 2
        )

        for payload in (
            b"", b"\x00", b"\x00" * 3
        ):
            with self.assertRaises(
                ProtocolError
            ):
                request.normalize(payload)

    def test_descriptor_type_mismatch(self):
        with self.assertRaises(
            ConfigurationError
        ):
            encode_word_read(
                DiscreteRead("M", 1),
                6,
            )

        with self.assertRaises(
            ConfigurationError
        ):
            encode_discrete_read(
                WordRead("R", 1),
                6,
            )


if __name__ == "__main__":
    unittest.main()