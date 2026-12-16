import math
import unittest

from gecomm import DataTypeError, get_dtype
from gecomm.datatypes import TYPES


class DataTypeTests(unittest.TestCase):

    def test_registry(self):
        self.assertEqual(
            set(TYPES),
            {
                "BOOL", "WORD", "UINT", "INT",
                "DWORD", "UDINT", "DINT", "REAL",
            },
        )

    def test_registry_immutable(self):
        with self.assertRaises(TypeError):
            TYPES["OTHER"] = None

    def test_case_insensitive_lookup(self):
        self.assertIs(
            get_dtype(" real "),
            get_dtype("REAL"),
        )

    def test_unknown_types(self):
        for value in (
            "STRING", "BYTE", "", None, 1
        ):
            with self.subTest(value=value):
                with self.assertRaises(DataTypeError):
                    get_dtype(value)

    def test_scalar_wire_independent_fixtures(self):
        fixtures = (
            ("BOOL", True, "01"),
            ("BOOL", False, "00"),
            ("WORD", 4660, "3412"),
            ("UINT", 65535, "ffff"),
            ("INT", -32768, "0080"),
            ("INT", -1, "ffff"),
            ("DWORD", 305419896, "78563412"),
            ("UDINT", 4294967295, "ffffffff"),
            ("DINT", -2147483648, "00000080"),
            ("DINT", -2, "feffffff"),
            ("REAL", 1.0, "0000803f"),
            ("REAL", 25.5, "0000cc41"),
            ("REAL", -2.5, "000020c0"),
        )

        for dtype, value, expected in fixtures:
            with self.subTest(dtype=dtype, value=value):
                spec = get_dtype(dtype)

                self.assertEqual(
                    spec.encode(value),
                    bytes.fromhex(expected),
                )

                self.assertEqual(
                    spec.decode(bytes.fromhex(expected)),
                    value,
                )

    def test_signed_unsigned_interpretation(self):
        self.assertEqual(
            get_dtype("WORD").decode(b"\xff\xff"),
            65535,
        )

        self.assertEqual(
            get_dtype("INT").decode(b"\xff\xff"),
            -1,
        )

    def test_integer_boundaries(self):
        for name, minimum, maximum in (
            ("INT", -32768, 32767),
            ("WORD", 0, 65535),
            ("UINT", 0, 65535),
            ("DINT", -2147483648, 2147483647),
            ("DWORD", 0, 4294967295),
            ("UDINT", 0, 4294967295),
        ):
            dtype = get_dtype(name)

            for value in (minimum, maximum):
                self.assertEqual(
                    dtype.decode(dtype.encode(value)),
                    value,
                )

            for value in (
                minimum - 1,
                maximum + 1,
                1.5,
                "1",
                True,
            ):
                with self.subTest(
                    dtype=name, value=value
                ):
                    with self.assertRaises(
                        DataTypeError
                    ):
                        dtype.encode(value)

    def test_real_special_values(self):
        dtype = get_dtype("REAL")

        self.assertTrue(
            math.isnan(
                dtype.decode(
                    bytes.fromhex("0000c07f")
                )
            )
        )

        self.assertEqual(
            dtype.decode(
                bytes.fromhex("0000807f")
            ),
            float("inf"),
        )

    def test_real_overflow(self):
        with self.assertRaises(DataTypeError):
            get_dtype("REAL").encode(1e100)

    def test_real_invalid_values(self):
        for value in (True, "1.0", None, 1j):
            with self.assertRaises(DataTypeError):
                get_dtype("REAL").encode(value)

    def test_word_array(self):
        dtype = get_dtype("WORD")

        expected = bytes.fromhex(
            "01003412ffff"
        )

        self.assertEqual(
            dtype.encode_array((1, 4660, 65535)),
            expected,
        )

        self.assertEqual(
            dtype.decode_array(expected, 3),
            (1, 4660, 65535),
        )

    def test_real_array(self):
        dtype = get_dtype("REAL")

        expected = bytes.fromhex(
            "0000803f000000c0"
        )

        self.assertEqual(
            dtype.encode_array((1.0, -2.0)),
            expected,
        )

        self.assertEqual(
            dtype.decode_array(expected, 2),
            (1.0, -2.0),
        )

    def test_boolean_packing(self):
        dtype = get_dtype("BOOL")

        values = (
            False, False, False, True,
            False, False, True, True,
            False, False, False, True,
            False, False, False, False,
        )

        self.assertEqual(
            dtype.encode_array(values),
            bytes.fromhex("c808"),
        )

        self.assertEqual(
            dtype.decode_array(
                bytes.fromhex("c808"), 16
            ),
            values,
        )

    def test_boolean_partial_byte(self):
        dtype = get_dtype("BOOL")

        self.assertEqual(
            dtype.encode_array((True, False, True)),
            b"\x05",
        )

        # Ignore padding bits outside the requested
        # normalized Boolean count.
        self.assertEqual(
            dtype.decode_array(b"\xfd", 3),
            (True, False, True),
        )

    def test_boolean_scalar_type(self):
        dtype = get_dtype("BOOL")

        self.assertIs(
            dtype.decode(b"\x01"), True
        )

        self.assertIs(
            dtype.decode(b"\x00"), False
        )

        self.assertEqual(
            dtype.encode(1), b"\x01"
        )

        self.assertEqual(
            dtype.encode(0), b"\x00"
        )

    def test_invalid_boolean_values(self):
        for value in (
            -1, 2, 255, 1.0, "true", None
        ):
            with self.assertRaises(DataTypeError):
                get_dtype("BOOL").encode(value)

    def test_native_units(self):
        self.assertEqual(
            get_dtype("BOOL").native_units, 1
        )

        self.assertEqual(
            get_dtype("INT").native_units, 1
        )

        self.assertEqual(
            get_dtype("REAL").native_units, 2
        )

    def test_payload_sizes(self):
        for count, expected in (
            (1, 1), (8, 1),
            (9, 2), (16, 2), (17, 3),
        ):
            self.assertEqual(
                get_dtype("BOOL").payload_size(count),
                expected,
            )

        self.assertEqual(
            get_dtype("INT").payload_size(100),
            200,
        )

        self.assertEqual(
            get_dtype("REAL").payload_size(100),
            400,
        )

    def test_invalid_counts(self):
        for count in (
            0, -1, True, 1.5, "1"
        ):
            with self.assertRaises(DataTypeError):
                get_dtype("INT").payload_size(count)

    def test_invalid_payload_lengths(self):
        for payload in (
            b"", b"\x00", b"\x00\x00\x00"
        ):
            with self.assertRaises(DataTypeError):
                get_dtype("WORD").decode(payload)

    def test_invalid_payload_type(self):
        for payload in (None, 2, [1, 2], "ab"):
            with self.assertRaises(DataTypeError):
                get_dtype("WORD").decode(payload)

    def test_empty_array(self):
        with self.assertRaises(DataTypeError):
            get_dtype("WORD").encode_array(())

    def test_invalid_array(self):
        for value in (
            "123", b"\x01", None, 123
        ):
            with self.assertRaises(DataTypeError):
                get_dtype("WORD").encode_array(value)


if __name__ == "__main__":
    unittest.main()