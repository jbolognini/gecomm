import unittest

from gecomm import AddressError, Reference, parse_address


class AddressTests(unittest.TestCase):

    def test_all_memory_areas(self):
        for area in (
            "R", "AI", "AQ",
            "I", "Q", "M", "T", "G",
            "S", "SA", "SB", "SC",
        ):
            with self.subTest(area=area):
                ref = parse_address(f"%{area}123")

                self.assertEqual(ref.area, area)
                self.assertEqual(ref.index, 123)

    def test_normalization(self):
        examples = {
            "%r00010": "%R10",
            " ai0002 ": "%AI2",
            "aq12": "%AQ12",
            "%m5": "%M5",
            "sa001": "%SA1",
        }

        for original, expected in examples.items():
            with self.subTest(original=original):
                self.assertEqual(
                    str(parse_address(original)),
                    expected,
                )

    def test_word_areas(self):
        for area in ("R", "AI", "AQ"):
            with self.subTest(area=area):
                ref = parse_address(area + "1")

                self.assertTrue(ref.is_word)
                self.assertFalse(ref.is_discrete)
                self.assertEqual(
                    ref.default_dtype, "WORD"
                )

    def test_discrete_areas(self):
        for area in (
            "I", "Q", "M", "T", "G",
            "S", "SA", "SB", "SC",
        ):
            with self.subTest(area=area):
                ref = parse_address(area + "1")

                self.assertTrue(ref.is_discrete)
                self.assertFalse(ref.is_word)
                self.assertEqual(
                    ref.default_dtype, "BOOL"
                )

    def test_system_areas(self):
        for area in ("S", "SA", "SB", "SC"):
            self.assertTrue(
                parse_address(area + "1").is_system
            )

        for area in (
            "R", "AI", "AQ", "I", "Q", "M", "T", "G"
        ):
            self.assertFalse(
                parse_address(area + "1").is_system
            )

    def test_invalid_addresses(self):
        for value in (
            "",
            "%",
            "%R",
            "%R0",
            "%R-1",
            "%R+1",
            "%R1.5",
            "%R1junk",
            "prefix%R1",
            "%R1%R2",
            "%%R1",
            "%X1",
            "% R1",
            "%R 1",
            "%R1[2]",
            "@R100",
            "%R\u0661",
            None,
            100,
            True,
        ):
            with self.subTest(value=value):
                with self.assertRaises(AddressError):
                    parse_address(value)

    def test_invalid_constructor_arguments(self):
        for area, index in (
            ("UNKNOWN", 1),
            ("R", 0),
            ("R", -1),
            ("R", True),
            ("R", 1.5),
            ("R", "1"),
            (None, 1),
        ):
            with self.subTest(area=area, index=index):
                with self.assertRaises(AddressError):
                    Reference(area, index)

    def test_reference_equality(self):
        self.assertEqual(
            parse_address("%r0001"),
            Reference("R", 1),
        )

    def test_existing_reference(self):
        ref = Reference("AI", 10)

        self.assertIs(
            parse_address(ref), ref
        )

    def test_hashing(self):
        refs = {
            parse_address("%M5"),
            parse_address("m0005"),
        }

        self.assertEqual(len(refs), 1)

    def test_native_unit_displacement(self):
        self.assertEqual(
            str(parse_address("%R100").advance(2)),
            "%R102",
        )

        self.assertEqual(
            str(parse_address("%I7").advance(3)),
            "%I10",
        )

        self.assertEqual(
            str(parse_address("%M5").advance(-4)),
            "%M1",
        )

    def test_invalid_displacement(self):
        ref = parse_address("%R1")

        for displacement in (-1, 1.5, True, "1"):
            with self.subTest(value=displacement):
                with self.assertRaises(AddressError):
                    ref.advance(displacement)

    def test_no_assumed_hardware_capacity(self):
        # Capacity and wire encoding are separate
        # responsibilities from address syntax.
        self.assertEqual(
            parse_address("%R65536").index,
            65536,
        )


if __name__ == "__main__":
    unittest.main()