import unittest

from gecomm import (
    AddressError,
    DataTypeError,
    Reference,
    TagSpec,
    parse_tag,
)


class RequestTests(unittest.TestCase):

    def test_default_request(self):
        self.assertEqual(
            parse_tag("%R100"),
            TagSpec("%R100", "WORD", 1),
        )

    def test_explicit_type_and_count(self):
        self.assertEqual(
            parse_tag(
                "%R100",
                dtype="REAL",
                count=20,
            ),
            TagSpec("%R100", "REAL", 20),
        )

    def test_array_notation(self):
        tag = parse_tag(
            "%R100{20}", dtype="REAL"
        )

        self.assertEqual(tag.count, 20)
        self.assertEqual(tag.native_units, 40)
        self.assertEqual(tag.payload_size, 80)

    def test_boolean_array(self):
        tag = parse_tag("%M5{64}")

        self.assertEqual(tag.dtype, "BOOL")
        self.assertEqual(tag.count, 64)
        self.assertEqual(tag.payload_size, 8)

    def test_normalization(self):
        self.assertEqual(
            parse_tag(" r0001{0020} "),
            TagSpec("%R1", "WORD", 20),
        )

    def test_existing_spec(self):
        spec = TagSpec("%R1", "REAL", 10)

        self.assertIs(parse_tag(spec), spec)

        self.assertIs(
            parse_tag(
                spec, dtype="real", count=10
            ),
            spec,
        )

    def test_conflicting_spec_options(self):
        spec = TagSpec("%R1", "INT", 10)

        with self.assertRaises(DataTypeError):
            parse_tag(spec, dtype="WORD")

        with self.assertRaises(DataTypeError):
            parse_tag(spec, count=20)

    def test_existing_reference(self):
        ref = Reference("AI", 10)

        tag = parse_tag(
            ref, dtype="INT", count=5
        )

        self.assertIs(tag.reference, ref)
        self.assertEqual(tag.count, 5)

    def test_matching_array_count(self):
        self.assertEqual(
            parse_tag("%R1{10}", count=10),
            TagSpec("%R1", count=10),
        )

    def test_conflicting_array_count(self):
        with self.assertRaises(DataTypeError):
            parse_tag("%R1{10}", count=20)

    def test_invalid_array_notation(self):
        for value in (
            "%R1{}",
            "%R1{-1}",
            "%R1{1.5}",
            "%R1{10",
            "%R1{10}junk",
            "%R1{10}{20}",
            "%R1{{10}}",
            "%R1{abc}",
            "%R1{ 10 }",
            "%R1{\u0661}",
        ):
            with self.subTest(value=value):
                with self.assertRaises(AddressError):
                    parse_tag(value)

    def test_zero_array_count(self):
        with self.assertRaises(DataTypeError):
            parse_tag("%R1{0}")

    def test_invalid_explicit_count(self):
        for value in (True, -1, 0, 1.5, "1"):
            with self.assertRaises(DataTypeError):
                parse_tag("%R1", count=value)

    def test_invalid_type_and_area(self):
        with self.assertRaises(DataTypeError):
            parse_tag("%R1", dtype="BOOL")

        with self.assertRaises(DataTypeError):
            parse_tag("%M1", dtype="REAL")

    def test_physical_range(self):
        tag = parse_tag(
            "%R100{20}", dtype="REAL"
        )

        self.assertEqual(tag.area, "R")
        self.assertEqual(tag.start, 100)
        self.assertEqual(tag.stop, 140)
        self.assertEqual(
            tag.last_reference.index, 139
        )

    def test_discrete_range(self):
        tag = parse_tag("%I7{10}")

        self.assertEqual(tag.start, 7)
        self.assertEqual(tag.stop, 17)

    def test_large_logical_request(self):
        tag = parse_tag("%R1{100000}")

        self.assertEqual(
            tag.native_units, 100000
        )

        self.assertEqual(
            tag.payload_size, 200000
        )


if __name__ == "__main__":
    unittest.main()