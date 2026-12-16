"""Immutable catalog and portable CSV import tests."""

import tempfile
import unittest

from dataclasses import FrozenInstanceError
from pathlib import Path

from gecomm import (
    AddressError,
    CatalogEntry,
    ConfigurationError,
    TagCatalog,
    TagSpec,
    compile_read,
)


class CatalogTests(unittest.TestCase):

    @staticmethod
    def catalog():
        return TagCatalog(
            [
                CatalogEntry(
                    "Tank_Level",
                    TagSpec("%R100", "REAL"),
                    "Tank level",
                ),
                CatalogEntry(
                    "Pump_Running",
                    TagSpec("%M20"),
                ),
                CatalogEntry(
                    "Alarm_History",
                    TagSpec("%R200", "INT", 32),
                ),
            ]
        )

    def test_lookup_preserves_original_name(self):
        catalog = self.catalog()

        entry = catalog["tank_level"]

        self.assertEqual(
            entry.name, "Tank_Level"
        )

        self.assertEqual(
            entry.address, "%R100"
        )

        self.assertEqual(
            entry.dtype, "REAL"
        )

        self.assertEqual(
            entry.count, 1
        )

        self.assertEqual(
            entry.description, "Tank level"
        )

    def test_case_insensitive_resolution(self):
        catalog = self.catalog()

        self.assertEqual(
            catalog.resolve(" TANK_LEVEL "),
            TagSpec("%R100", "REAL"),
        )

        self.assertIs(
            catalog.resolve("Tank_Level"),
            catalog.resolve("tank_level"),
        )

    def test_ordered_mapping(self):
        catalog = self.catalog()

        self.assertEqual(
            tuple(catalog),
            (
                "Tank_Level",
                "Pump_Running",
                "Alarm_History",
            ),
        )

        self.assertEqual(len(catalog), 3)

        self.assertIn(
            "PUMP_RUNNING", catalog
        )

        self.assertIsNone(
            catalog.get("unknown")
        )

    def test_array_metadata(self):
        entry = self.catalog()["Alarm_History"]

        self.assertEqual(entry.count, 32)
        self.assertEqual(entry.dtype, "INT")
        self.assertEqual(entry.address, "%R200")

    def test_unknown_names(self):
        catalog = self.catalog()

        with self.assertRaises(KeyError):
            catalog["unknown"]

        with self.assertRaises(AddressError):
            catalog.resolve("unknown")

        with self.assertRaises(AddressError):
            catalog.resolve_many(
                "Tank_Level",
                "unknown",
            )

    def test_duplicate_names_rejected(self):
        with self.assertRaises(
            ConfigurationError
        ):
            TagCatalog(
                [
                    CatalogEntry(
                        "Level",
                        TagSpec("%R100"),
                    ),
                    CatalogEntry(
                        " level ",
                        TagSpec("%R200"),
                    ),
                ]
            )

    def test_physical_aliases_permitted(self):
        catalog = TagCatalog(
            [
                CatalogEntry(
                    "Signed",
                    TagSpec("%R100", "INT"),
                ),
                CatalogEntry(
                    "Unsigned",
                    TagSpec("%R100", "UINT"),
                ),
            ]
        )

        self.assertEqual(
            catalog.names_for("r00100"),
            ("Signed", "Unsigned"),
        )

        self.assertEqual(
            catalog.names_for("%R101"),
            (),
        )

        self.assertNotEqual(
            catalog.resolve("Signed"),
            catalog.resolve("Unsigned"),
        )

    def test_invalid_entry_names(self):
        for name in (
            "",
            " ",
            "%R100",
            "Array{5}",
            "Bad\nName",
            None,
            123,
        ):
            with self.subTest(name=name):
                with self.assertRaises(
                    ConfigurationError
                ):
                    CatalogEntry(
                        name,
                        TagSpec("%R100"),
                    )

    def test_invalid_entry_metadata(self):
        with self.assertRaises(
            ConfigurationError
        ):
            CatalogEntry(
                "Level", "%R100"
            )

        with self.assertRaises(
            ConfigurationError
        ):
            CatalogEntry(
                "Level",
                TagSpec("%R100"),
                description=None,
            )

        with self.assertRaises(
            ConfigurationError
        ):
            TagCatalog(["Level"])

    def test_catalog_is_immutable(self):
        source = list(
            self.catalog().entries
        )

        catalog = TagCatalog(source)

        source.clear()

        self.assertEqual(len(catalog), 3)

        with self.assertRaises(
            FrozenInstanceError
        ):
            catalog.entries = ()

        with self.assertRaises(
            FrozenInstanceError
        ):
            catalog["Tank_Level"].name = "Other"

        with self.assertRaises(TypeError):
            catalog._by_name["other"] = None

    def test_empty_catalog(self):
        catalog = TagCatalog()

        self.assertEqual(len(catalog), 0)
        self.assertEqual(tuple(catalog), ())
        self.assertEqual(catalog.entries, ())

    def test_resolved_tags_compile_normally(self):
        catalog = self.catalog()

        specs = catalog.resolve_many(
            "Tank_Level",
            "Pump_Running",
            "Tank_Level",
        )

        plan = compile_read(*specs)

        self.assertEqual(
            plan.request_count, 3
        )

        self.assertEqual(
            plan.transfer_count, 2
        )

        self.assertEqual(
            plan.items[0].spec,
            specs[0],
        )

        self.assertEqual(
            plan.items[2].spec,
            specs[2],
        )


class CatalogCsvTests(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()

        self.addCleanup(directory.cleanup)

        self.path = (
            Path(directory.name)
            / "catalog.csv"
        )

    def load(self, text):
        self.path.write_text(
            text,
            encoding="utf-8-sig",
        )

        return TagCatalog.from_csv(
            self.path
        )

    def test_full_csv(self):
        catalog = self.load(
            "name,address,dtype,count,description\n"
            'Level,%R100,REAL,1,"Level, feet"\n'
            "Running,%M20,BOOL,1,Pump running\n"
            "History,%R200,INT,32,Alarm history\n"
        )

        self.assertEqual(len(catalog), 3)

        self.assertEqual(
            catalog["Level"].description,
            "Level, feet",
        )

        self.assertEqual(
            catalog.resolve("History"),
            TagSpec("%R200", "INT", 32),
        )

    def test_minimal_csv_defaults(self):
        catalog = self.load(
            "name,address\n"
            "Register,%R100\n"
            "Marker,%M20\n"
        )

        self.assertEqual(
            catalog["Register"].dtype,
            "WORD",
        )

        self.assertEqual(
            catalog["Marker"].dtype,
            "BOOL",
        )

        self.assertEqual(
            catalog["Register"].count, 1
        )

    def test_blank_optional_columns(self):
        catalog = self.load(
            "name,address,dtype,count,description\n"
            "Level,%R100,,,\n"
        )

        self.assertEqual(
            catalog.resolve("Level"),
            TagSpec("%R100", "WORD", 1),
        )

    def test_header_only_csv(self):
        catalog = self.load(
            "name,address\n"
        )

        self.assertEqual(
            len(catalog), 0
        )

    def test_invalid_headers(self):
        for header in (
            "",
            "name\n",
            "address\n",
            "name,address,address\n",
            "name,address,unknown\n",
        ):
            with self.subTest(header=header):
                with self.assertRaises(
                    ConfigurationError
                ):
                    self.load(header)

    def test_malformed_row_column_counts(self):
        for row in (
            "Level\n",
            "Level,%R100,extra\n",
        ):
            with self.assertRaisesRegex(
                ConfigurationError,
                "line 2",
            ):
                self.load(
                    "name,address\n" + row
                )

    def test_invalid_row_types_and_addresses(self):
        for row in (
            "Level,%R0,WORD,1\n",
            "Level,%R100,UNKNOWN,1\n",
            "Level,%M1,REAL,1\n",
            "Level,%R100,WORD,0\n",
            "Level,%R100,WORD,-1\n",
            "Level,%R100,WORD,1.5\n",
            ",%R100,WORD,1\n",
        ):
            with self.subTest(row=row):
                with self.assertRaisesRegex(
                    ConfigurationError,
                    "line 2",
                ):
                    self.load(
                        "name,address,dtype,count\n"
                        + row
                    )

    def test_duplicate_csv_names_report_lines(self):
        with self.assertRaisesRegex(
            ConfigurationError,
            "line 3.*line 2",
        ):
            self.load(
                "name,address\n"
                "Level,%R100\n"
                "level,%R200\n"
            )

    def test_malformed_quoted_csv(self):
        with self.assertRaisesRegex(
            ConfigurationError,
            "Malformed catalog CSV",
        ):
            self.load(
                "name,address,description\n"
                'Level,%R100,"unclosed\n'
            )

    def test_unicode_description(self):
        catalog = self.load(
            "name,address,description\n"
            "Level,%R100,Temperatura °C\n"
        )

        self.assertEqual(
            catalog["Level"].description,
            "Temperatura °C",
        )


if __name__ == "__main__":
    unittest.main()