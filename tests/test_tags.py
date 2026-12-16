import unittest
from dataclasses import FrozenInstanceError

from gecomm import (
    AddressError,
    DataTypeError,
    Reference,
    TagSpec,
)


class TagSpecTests(unittest.TestCase):

    def test_default_word(self):
        tag = TagSpec("%R100")

        self.assertEqual(tag.dtype, "WORD")
        self.assertEqual(tag.count, 1)
        self.assertEqual(tag.native_units, 1)
        self.assertEqual(tag.payload_size, 2)

    def test_default_boolean(self):
        tag = TagSpec("%M5")

        self.assertEqual(tag.dtype, "BOOL")
        self.assertEqual(tag.native_units, 1)
        self.assertEqual(tag.payload_size, 1)

    def test_real_footprint(self):
        tag = TagSpec("%R100", "REAL")

        self.assertEqual(tag.native_units, 2)
        self.assertEqual(tag.payload_size, 4)

        self.assertEqual(
            str(tag.first_reference), "%R100"
        )

        self.assertEqual(
            str(tag.last_reference), "%R101"
        )

    def test_real_array_footprint(self):
        tag = TagSpec("%R100", "REAL", 20)

        self.assertEqual(tag.native_units, 40)
        self.assertEqual(tag.payload_size, 80)

        self.assertEqual(
            str(tag.last_reference), "%R139"
        )

    def test_word_array_footprint(self):
        tag = TagSpec("%AI1", "INT", 100)

        self.assertEqual(tag.native_units, 100)
        self.assertEqual(tag.payload_size, 200)

        self.assertEqual(
            str(tag.last_reference), "%AI100"
        )

    def test_boolean_array_footprint(self):
        tag = TagSpec("%I7", "BOOL", 10)

        self.assertEqual(tag.native_units, 10)
        self.assertEqual(tag.payload_size, 2)

        self.assertEqual(
            str(tag.last_reference), "%I16"
        )

    def test_normalization(self):
        tag = TagSpec("r0001", " int ")

        self.assertEqual(
            tag.reference,
            Reference("R", 1),
        )

        self.assertEqual(tag.dtype, "INT")

    def test_reference_instance(self):
        ref = Reference("R", 10)

        tag = TagSpec(ref, "DINT")

        self.assertIs(tag.reference, ref)

    def test_hashing_and_equality(self):
        tags = {
            TagSpec("%r0001", "int"),
            TagSpec("%R1", "INT"),
        }

        self.assertEqual(len(tags), 1)

    def test_immutable(self):
        tag = TagSpec("%R1")

        with self.assertRaises(FrozenInstanceError):
            tag.count = 2

    def test_invalid_reference(self):
        with self.assertRaises(AddressError):
            TagSpec("%R0")

    def test_invalid_type(self):
        with self.assertRaises(DataTypeError):
            TagSpec("%R1", "UNKNOWN")

    def test_numeric_on_discrete_area(self):
        for dtype in (
            "INT", "WORD", "REAL", "DINT"
        ):
            with self.assertRaises(DataTypeError):
                TagSpec("%I1", dtype)

    def test_boolean_on_word_area(self):
        with self.assertRaises(DataTypeError):
            TagSpec("%R1", "BOOL")

    def test_invalid_count(self):
        for count in (
            0, -1, True, 1.5, "1"
        ):
            with self.assertRaises(DataTypeError):
                TagSpec("%R1", count=count)

    def test_system_memory_metadata(self):
        self.assertTrue(
            TagSpec("%SA1").is_system
        )

        self.assertFalse(
            TagSpec("%M1").is_system
        )

    def test_large_logical_array(self):
        # A large application request is valid
        # before physical transfer planning.
        tag = TagSpec("%R1", "INT", 10000)

        self.assertEqual(tag.native_units, 10000)
        self.assertEqual(tag.payload_size, 20000)

    def test_display(self):
        self.assertEqual(
            str(TagSpec("%R100", "REAL", 20)),
            "%R100{20}:REAL",
        )


if __name__ == "__main__":
    unittest.main()