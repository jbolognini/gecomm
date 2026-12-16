"""Synthetic PME CSV and cross-format import tests."""

import csv
import tempfile
import unittest
import xml.etree.ElementTree as ET

from pathlib import Path

from gecomm import (
    ConfigurationError,
    TagCatalog,
    TagSpec,
    compile_read,
    import_pme,
)

from test_pme_import import variable


FIELDS = (
    "Name",
    "DataType",
    "Description",
    "DataTypeID",
    "Retentive",
    "Force2",
    "DisplayFormat",
    "ArrayDimension1",
    "ArrayDimension2",
    "Publish",
    "MarkAsUsed",
    "MaxLength",
    "InitialValue",
    "DataSource",
    "DataSourceClsid",
    "IOAddress",
    "IOAddressOffset",
    "IOAddressAlias",
    "Input_VTL",
    "Output_VTL",
    "extra_properties",
)


def definition(
    name,
    address,
    dtype="WORD",
    dimension1=0,
    dimension2=0,
    description="",
    **overrides,
):
    row = {
        "Name": name,
        "DataType": dtype,
        "Description": description,
        "ArrayDimension1": dimension1,
        "ArrayDimension2": dimension2,
        "DataSource": "GE IP Controller",
        "IOAddress": address,
        "Retentive": "YES",
        "InitialValue": "123",
    }

    row.update(overrides)

    return row


class PmeCsvTests(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)

        self.folder = Path(directory.name)

        self.path = (
            self.folder / "AllVars.csv"
        )

    def load(
        self,
        *rows,
        encoding="utf-8-sig",
        fields=FIELDS,
    ):
        with self.path.open(
            "w",
            encoding=encoding,
            newline="",
        ) as destination:
            writer = csv.DictWriter(
                destination,
                fieldnames=fields,
            )

            writer.writeheader()
            writer.writerows(rows)

        return import_pme(
            self.path,
            csv_encoding=encoding,
        )

    def test_scalar_definitions(self):
        report = self.load(
            definition(
                "Temperature",
                "%R00200",
                "REAL",
                description="Temperature, degrees C",
            ),
            definition(
                "Input_Level",
                "%AI0003",
                "INT",
            ),
            definition(
                "Motor_Status",
                "%M00020",
                "BOOL",
            ),
        )

        self.assertTrue(report.complete)
        self.assertEqual(report.source_format, "csv")
        self.assertEqual(report.variables_seen, 3)
        self.assertEqual(report.imported_count, 3)

        self.assertEqual(
            report.catalog.resolve("Temperature"),
            TagSpec("%R200", "REAL"),
        )

        self.assertEqual(
            report.catalog["Temperature"].description,
            "Temperature, degrees C",
        )

    def test_arrays_and_explicit_elements(self):
        report = self.load(
            definition(
                "Samples",
                "%R300",
                "REAL",
                dimension1=3,
                InitialValue="1.0, 2.0, 3.0",
            ),
            definition(
                "Samples[0]", "%R300", "REAL"
            ),
            definition(
                "Samples[1]", "%R302", "REAL"
            ),
            definition(
                "Samples[2]", "%R304", "REAL"
            ),
        )

        self.assertTrue(report.complete)

        self.assertEqual(
            report.catalog.resolve("Samples"),
            TagSpec("%R300", "REAL", 3),
        )

        self.assertEqual(
            report.catalog.resolve("Samples[2]"),
            TagSpec("%R304", "REAL"),
        )

        plan = compile_read(
            "Samples",
            "Samples[2]",
            catalog=report.catalog,
        )

        self.assertEqual(plan.transfer_count, 1)

    def test_elements_may_precede_parent(self):
        report = self.load(
            definition(
                "Samples[1]", "%R302", "REAL"
            ),
            definition(
                "Samples", "%R300", "REAL",
                dimension1=3,
            ),
        )

        self.assertTrue(report.complete)

        self.assertEqual(
            tuple(report.catalog),
            ("Samples[1]", "Samples"),
        )

    def test_missing_parent_rejected(self):
        report = self.load(
            definition(
                "Samples[1]", "%R302", "REAL"
            )
        )

        self.assertEqual(report.imported_count, 0)
        self.assertEqual(report.skipped_count, 1)

        self.assertIn(
            "parent",
            report.issues[0].message,
        )

    def test_inconsistent_elements_rejected(self):
        report = self.load(
            definition(
                "Samples", "%R300", "REAL",
                dimension1=3,
            ),
            definition(
                "Samples[1]", "%R301", "REAL"
            ),
            definition(
                "Samples[3]", "%R306", "REAL"
            ),
            definition(
                "Samples[0]", "%R300", "WORD"
            ),
            definition(
                "Samples[2]", "%R304", "REAL",
                dimension1=2,
            ),
        )

        self.assertEqual(report.imported_count, 1)
        self.assertEqual(report.skipped_count, 4)

    def test_unsupported_parent_rejects_element(self):
        report = self.load(
            definition(
                "Matrix", "%R300", "INT",
                dimension1=2,
                dimension2=2,
            ),
            definition(
                "Matrix[0]", "%R300", "INT"
            ),
        )

        self.assertEqual(report.imported_count, 0)
        self.assertEqual(report.skipped_count, 2)

    def test_unsupported_definitions_reported(self):
        report = self.load(
            definition("Good", "%R200"),
            definition("Unmapped", ""),
            definition("Text", "%R300", "STRING"),
            definition("BadType", "%M1", "REAL"),
            definition("NoType", "%R400", ""),
            definition("NoSource", "%R500", DataSource=""),
            definition("Indirect", "Other"),
            definition("TooLarge", "%R65536", "REAL"),
            definition("Matrix", "%R600", dimension2=2),
        )

        self.assertEqual(report.variables_seen, 9)
        self.assertEqual(report.imported_count, 1)
        self.assertEqual(report.skipped_count, 8)

        self.assertEqual(
            tuple(report.catalog),
            ("Good",),
        )

    def test_address_qualifiers_rejected(self):
        for field in (
            "IOAddressOffset",
            "IOAddressAlias",
            "Input_VTL",
            "Output_VTL",
        ):
            with self.subTest(field=field):
                report = self.load(
                    definition(
                        "Qualified",
                        "%R100",
                        **{field: "1"},
                    )
                )

                self.assertEqual(
                    report.imported_count, 0
                )

                self.assertIn(
                    field,
                    report.issues[0].message,
                )

    def test_xml_address_qualifiers_rejected(self):
        node = variable(
            "Qualified", "%R100"
        )

        ET.SubElement(
            node, "IOAddressOffset"
        ).text = "1"

        root = ET.Element("Variables")
        root.append(node)

        path = self.folder / "AllVars.xml"

        ET.ElementTree(root).write(
            path,
            encoding="utf-8",
        )

        report = import_pme(path)

        self.assertEqual(report.imported_count, 0)
        self.assertEqual(report.skipped_count, 1)

    def test_duplicate_names_reject_entire_file(self):
        with self.assertRaisesRegex(
            ConfigurationError,
            "Duplicate PME variable",
        ):
            self.load(
                definition("Level", "%R100"),
                definition("level", ""),
            )

    def test_invalid_headers_and_rows(self):
        for text in (
            "",
            "Name,DataType\nLevel,WORD\n",
            ",".join(FIELDS + ("Name",)) + "\n",
            ",".join(FIELDS) + "\nLevel,WORD\n",
            ",".join(FIELDS) + "\n" + "," * 21 + "\n",
            ",".join(FIELDS) + '\n"Unclosed\n',
        ):
            with self.subTest(text=text):
                self.path.write_text(
                    text,
                    encoding="utf-8",
                )

                with self.assertRaises(
                    ConfigurationError
                ):
                    import_pme(self.path)

    def test_strict_catalog_constructor(self):
        self.load(
            definition("Level", "%R100")
        )

        catalog = TagCatalog.from_pme(
            self.path
        )

        self.assertEqual(len(catalog), 1)

        self.load(
            definition("Level", "%R100"),
            definition("Unmapped", ""),
        )

        with self.assertRaisesRegex(
            ConfigurationError,
            "PME import incomplete",
        ):
            TagCatalog.from_pme(self.path)

    def test_explicit_legacy_encoding(self):
        self.load(
            definition(
                "Temperature",
                "%R200",
                "REAL",
                description="Temperature 20 °C",
            ),
            encoding="cp1252",
        )

        with self.assertRaises(ConfigurationError):
            import_pme(self.path)

        catalog = TagCatalog.from_pme(
            self.path,
            csv_encoding="cp1252",
        )

        self.assertEqual(
            catalog["Temperature"].description,
            "Temperature 20 °C",
        )

    def test_header_only_export(self):
        report = self.load()

        self.assertTrue(report.complete)
        self.assertEqual(report.imported_count, 0)
        self.assertEqual(report.variables_seen, 0)

    def test_xml_csv_catalog_parity(self):
        csv_report = self.load(
            definition(
                "Temperature", "%R200", "REAL",
                description="Temperature in degrees C",
            ),
            definition(
                "Samples", "%R300", "INT",
                dimension1=2,
            ),
            definition(
                "Samples[0]", "%R300", "INT"
            ),
            definition(
                "Samples[1]", "%R301", "INT"
            ),
            definition(
                "System_Flag", "%S7", "BOOL"
            ),
        )

        root = ET.Element("Variables")

        root.append(
            variable(
                "Temperature", "%R200", "REAL",
                description="Temperature in degrees C",
            )
        )

        root.append(
            variable(
                "Samples", "%R300", "INT",
                dimension1=2,
                children=(
                    variable(
                        "Samples[0]", "%R300", "INT"
                    ),
                    variable(
                        "Samples[1]", "%R301", "INT"
                    ),
                ),
            )
        )

        root.append(
            variable(
                "System_Flag", "%S7", "BOOL"
            )
        )

        xml_path = (
            self.folder / "AllVars.xml"
        )

        ET.ElementTree(root).write(
            xml_path,
            encoding="utf-8",
        )

        xml_report = import_pme(xml_path)

        self.assertTrue(csv_report.complete)
        self.assertTrue(xml_report.complete)

        self.assertEqual(
            csv_report.catalog.entries,
            xml_report.catalog.entries,
        )


if __name__ == "__main__":
    unittest.main()