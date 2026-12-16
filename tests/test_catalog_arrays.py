"""Symbolic array access and catalog persistence tests."""

import tempfile
import unittest

from pathlib import Path

from gecomm import (
    CatalogEntry,
    TagCatalog,
    TagSpec,
    compile_read,
    import_pme,
)

from gecomm.exceptions import (
    AddressError,
    ConfigurationError,
)

from gecomm.execution import prepare_reads
from gecomm.write_execution import prepare_write

from test_pme_import import variable

import xml.etree.ElementTree as ET


def make_catalog():
    return TagCatalog([
        CatalogEntry(
            "Words",
            TagSpec("%R100", "WORD", 10),
        ),
        CatalogEntry(
            "Levels",
            TagSpec("%R200", "REAL", 10),
            "Tank levels",
        ),
        CatalogEntry(
            "Markers",
            TagSpec("%M7", "BOOL", 12),
        ),
        CatalogEntry(
            "Scalar",
            TagSpec("%R500", "INT"),
        ),
    ])


class ArrayResolutionTests(unittest.TestCase):

    def setUp(self):
        self.catalog = make_catalog()

    def test_zero_based_element(self):
        self.assertEqual(
            self.catalog.resolve("Words[0]"),
            TagSpec("%R100", "WORD"),
        )

        self.assertEqual(
            self.catalog.resolve("Words[9]"),
            TagSpec("%R109", "WORD"),
        )

    def test_real_element_native_width(self):
        self.assertEqual(
            self.catalog.resolve("levels[2]"),
            TagSpec("%R204", "REAL"),
        )

    def test_boolean_element_native_width(self):
        self.assertEqual(
            self.catalog.resolve("Markers[3]"),
            TagSpec("%M10", "BOOL"),
        )

    def test_end_exclusive_slice(self):
        self.assertEqual(
            self.catalog.resolve("Levels[2:5]"),
            TagSpec("%R204", "REAL", 3),
        )

        self.assertEqual(
            self.catalog.resolve("Words[0:10]"),
            self.catalog.resolve("Words"),
        )

    def test_one_element_slice(self):
        self.assertEqual(
            self.catalog.resolve("Words[2:3]"),
            self.catalog.resolve("Words[2]"),
        )

    def test_explicit_methods(self):
        self.assertEqual(
            self.catalog.element("Levels", 3),
            TagSpec("%R206", "REAL"),
        )

        self.assertEqual(
            self.catalog.slice("Levels", 3, 6),
            TagSpec("%R206", "REAL", 3),
        )

    def test_invalid_subscripts(self):
        for name in (
            "Words[-1]",
            "Words[10]",
            "Words[2:2]",
            "Words[4:2]",
            "Words[0:11]",
            "Words[:3]",
            "Words[3:]",
            "Words[1:3:2]",
            "Words[1][2]",
            "Scalar[0]",
            "Missing[1]",
        ):
            with self.subTest(name=name):
                with self.assertRaises(AddressError):
                    self.catalog.resolve(name)

    def test_strict_explicit_indices(self):
        for index in (
            True, False, 1.0, "1", -1, 10,
        ):
            with self.subTest(index=index):
                with self.assertRaises(AddressError):
                    self.catalog.element(
                        "Words", index
                    )

    def test_exact_exported_child_precedence(self):
        child = CatalogEntry(
            "Words[2]",
            TagSpec("%R900", "WORD"),
        )

        catalog = TagCatalog(
            (*self.catalog.entries, child)
        )

        self.assertEqual(
            catalog.resolve("Words[2]"),
            child.spec,
        )

        with self.assertRaises(AddressError):
            catalog.element("Words", 2)

        with self.assertRaises(AddressError):
            catalog.resolve("Words[1:4]")

        self.assertEqual(
            catalog.resolve("Words[4:6]"),
            TagSpec("%R104", "WORD", 2),
        )

    def test_matching_explicit_child(self):
        catalog = TagCatalog([
            *self.catalog.entries,
            CatalogEntry(
                "WORDS[02]",
                TagSpec("%R102", "WORD"),
            ),
        ])

        self.assertEqual(
            catalog.resolve("Words[1:4]"),
            TagSpec("%R101", "WORD", 3),
        )

    def test_restricted_derivation_policy(self):
        catalog = TagCatalog(
            self.catalog.entries,
            allow_derived=False,
        )

        self.assertEqual(
            catalog.resolve("Words"),
            self.catalog.resolve("Words"),
        )

        with self.assertRaises(AddressError):
            catalog.resolve("Words[1]")

        with self.assertRaises(AddressError):
            catalog.slice("Words", 1, 3)

    def test_restricted_exact_child_allowed(self):
        catalog = TagCatalog(
            [
                *self.catalog.entries,
                CatalogEntry(
                    "Words[1]",
                    TagSpec("%R101", "WORD"),
                ),
            ],
            allow_derived=False,
        )

        self.assertEqual(
            catalog.resolve("Words[1]"),
            TagSpec("%R101", "WORD"),
        )

        with self.assertRaises(AddressError):
            catalog.resolve("Words[2]")

    def test_driver_request_preparation(self):
        items = prepare_reads(
            (
                "Levels[2]",
                "Words[1:4]",
                "%R500",
                "Words[99]",
            ),
            catalog=self.catalog,
        )

        self.assertEqual(
            items[0].label,
            "Levels[2]",
        )

        self.assertEqual(
            items[0].spec,
            TagSpec("%R204", "REAL"),
        )

        self.assertEqual(
            items[1].spec,
            TagSpec("%R101", "WORD", 3),
        )

        self.assertIsNone(items[3].spec)

        self.assertIsNotNone(items[3].error)

    def test_compiled_array_requests(self):
        plan = compile_read(
            "Levels[2]",
            "Levels[3:5]",
            catalog=self.catalog,
        )

        self.assertEqual(
            plan.transfer_count,
            1,
        )

        self.assertEqual(
            plan.items[0].label,
            "Levels[2]",
        )

        self.assertEqual(
            plan.items[1].spec,
            TagSpec("%R206", "REAL", 2),
        )

    def test_symbolic_scalar_write_preparation(self):
        item = prepare_write(
            "Levels[2]",
            12.5,
            catalog=self.catalog,
        )

        self.assertIsNone(item.error)

        self.assertEqual(
            item.spec,
            TagSpec("%R204", "REAL"),
        )

    def test_multi_element_write_rejected(self):
        item = prepare_write(
            "Words[2:5]",
            (1, 2, 3),
            catalog=self.catalog,
        )

        self.assertIsNotNone(item.error)

    def test_conflicting_metadata_rejected(self):
        item = prepare_reads(
            ("Levels[2]",),
            dtype="INT",
            catalog=self.catalog,
        )[0]

        self.assertIsNotNone(item.error)

        item = prepare_reads(
            ("Levels[2:5]",),
            count=4,
            catalog=self.catalog,
        )[0]

        self.assertIsNotNone(item.error)


class CatalogFingerprintTests(unittest.TestCase):

    def test_deterministic_fingerprint(self):
        first = make_catalog()
        second = make_catalog()

        self.assertEqual(
            first.fingerprint,
            second.fingerprint,
        )

        self.assertRegex(
            first.fingerprint,
            r"^[0-9a-f]{64}$",
        )

    def test_order_is_significant(self):
        catalog = make_catalog()

        other = TagCatalog(
            reversed(catalog.entries)
        )

        self.assertNotEqual(
            catalog.fingerprint,
            other.fingerprint,
        )

    def test_definition_fields_are_significant(self):
        variants = [
            CatalogEntry(
                "Levels",
                TagSpec("%R200", "REAL", 10),
                "Tank levels",
            ),
            CatalogEntry(
                "LEVELS",
                TagSpec("%R200", "REAL", 10),
                "Tank levels",
            ),
            CatalogEntry(
                "Levels",
                TagSpec("%R202", "REAL", 10),
                "Tank levels",
            ),
            CatalogEntry(
                "Levels",
                TagSpec("%R200", "DINT", 10),
                "Tank levels",
            ),
            CatalogEntry(
                "Levels",
                TagSpec("%R200", "REAL", 11),
                "Tank levels",
            ),
            CatalogEntry(
                "Levels",
                TagSpec("%R200", "REAL", 10),
                "Different description",
            ),
        ]

        fingerprints = {
            TagCatalog([entry]).fingerprint
            for entry in variants
        }

        self.assertEqual(
            len(fingerprints),
            len(variants),
        )

    def test_policy_is_significant(self):
        catalog = make_catalog()

        restricted = TagCatalog(
            catalog.entries,
            allow_derived=False,
        )

        self.assertNotEqual(
            catalog.fingerprint,
            restricted.fingerprint,
        )

    def test_invalid_policy_rejected(self):
        with self.assertRaises(ConfigurationError):
            TagCatalog(allow_derived=1)


class CatalogPersistenceTests(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()

        self.addCleanup(directory.cleanup)

        self.root = Path(directory.name)

    def test_csv_round_trip(self):
        original = TagCatalog([
            *make_catalog().entries,
            CatalogEntry(
                "Special",
                TagSpec("%R901", "DINT"),
                'Café, "quoted"\nsecond line',
            ),
        ])

        path = self.root / "tags.csv"

        original.to_csv(path)

        restored = TagCatalog.from_csv(path)

        self.assertEqual(
            original.entries,
            restored.entries,
        )

        self.assertEqual(
            original.fingerprint,
            restored.fingerprint,
        )

    def test_empty_catalog_round_trip(self):
        path = self.root / "empty.csv"

        original = TagCatalog()

        original.to_csv(path)

        self.assertEqual(
            TagCatalog.from_csv(path).fingerprint,
            original.fingerprint,
        )

    def test_export_does_not_overwrite(self):
        path = self.root / "existing.csv"

        path.write_text("existing contents")

        with self.assertRaises(FileExistsError):
            make_catalog().to_csv(path)

        self.assertEqual(
            path.read_text(),
            "existing contents",
        )

    def test_restricted_export_rejected(self):
        path = self.root / "restricted.csv"

        catalog = TagCatalog(
            make_catalog().entries,
            allow_derived=False,
        )

        with self.assertRaises(ConfigurationError):
            catalog.to_csv(path)

        self.assertFalse(path.exists())

    def test_encoding_failure_before_creation(self):
        path = self.root / "ascii.csv"

        catalog = TagCatalog([
            CatalogEntry(
                "Example",
                TagSpec("%R100"),
                "Café",
            ),
        ])

        with self.assertRaises(UnicodeEncodeError):
            catalog.to_csv(
                path,
                encoding="ascii",
            )

        self.assertFalse(path.exists())

    def test_partial_pme_disables_derivation(self):
        root = ET.Element("Variables")

        root.append(
            variable(
                "Array",
                "%R100",
                dimension1=3,
                children=[
                    variable(
                        "Array[1]",
                        "%R999",
                    ),
                ],
            )
        )

        path = self.root / "variables.xml"

        ET.ElementTree(root).write(
            path,
            encoding="utf-8",
        )

        report = import_pme(path)

        self.assertFalse(report.complete)

        self.assertFalse(
            report.catalog.allow_derived
        )

        with self.assertRaises(AddressError):
            report.catalog.resolve("Array[1]")

    def test_orphan_xml_element_rejected(self):
        root = ET.Element("Variables")

        root.append(
            variable("Missing[2]", "%R100")
        )

        path = self.root / "orphan.xml"

        ET.ElementTree(root).write(
            path,
            encoding="utf-8",
        )

        report = import_pme(path)

        self.assertFalse(report.complete)

        self.assertEqual(
            report.imported_count,
            0,
        )

    def test_complete_pme_allows_derivation(self):
        root = ET.Element("Variables")

        root.append(
            variable(
                "Array",
                "%R100",
                dimension1=3,
            )
        )

        path = self.root / "complete.xml"

        ET.ElementTree(root).write(
            path,
            encoding="utf-8",
        )

        catalog = TagCatalog.from_pme(path)

        self.assertTrue(
            catalog.allow_derived
        )

        self.assertEqual(
            catalog.resolve("Array[2]"),
            TagSpec("%R102", "WORD"),
        )


if __name__ == "__main__":
    unittest.main()