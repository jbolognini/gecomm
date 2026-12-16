"""Synthetic PME XML import regression tests.

All variable definitions in these tests are fictional.
"""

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


def variable(
    name,
    address,
    dtype="WORD",
    dimension1=0,
    dimension2=0,
    description="",
    source="GE IP Controller",
    children=(),
):
    node = ET.Element("Variable")

    fields = {
        "Name": name,
        "Description": description,
        "ArrayDimension1": dimension1,
        "ArrayDimension2": dimension2,
        "DataType": dtype,
        "DataSource": source,
        "IOAddress": address,
        "InitialValue": "123",
        "Retentive": "YES",
        "DisplayFormat": "Decimal",
    }

    for key, value in fields.items():
        ET.SubElement(node, key).text = str(value)

    for child in children:
        node.append(child)

    return node


class PmeImportTests(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)

        self.path = (
            Path(directory.name) / "AllVars.xml"
        )

    def load(self, *variables):
        root = ET.Element("Variables")

        for node in variables:
            root.append(node)

        ET.ElementTree(root).write(
            self.path,
            encoding="utf-8",
            xml_declaration=True,
        )

        return import_pme(self.path)

    def test_scalar_metadata(self):
        report = self.load(
            variable(
                "Flow_Rate", "%R00200", "REAL",
                description="Flow in gallons",
            ),
            variable(
                "Input_Level", "%AI0003", "INT"
            ),
            variable(
                "Motor_Status", "%M00020", "BOOL"
            ),
        )

        self.assertTrue(report.complete)
        self.assertEqual(report.imported_count, 3)
        self.assertEqual(report.variables_seen, 3)
        self.assertEqual(report.source_format, "xml")

        self.assertEqual(
            report.catalog.resolve("flow_rate"),
            TagSpec("%R200", "REAL"),
        )

        self.assertEqual(
            report.catalog["Flow_Rate"].description,
            "Flow in gallons",
        )

        self.assertEqual(
            report.catalog.resolve("Input_Level"),
            TagSpec("%AI3", "INT"),
        )

        self.assertEqual(
            report.catalog.resolve("Motor_Status"),
            TagSpec("%M20", "BOOL"),
        )

    def test_one_dimensional_array(self):
        report = self.load(
            variable(
                "Samples", "%R300", "INT",
                dimension1=16,
            )
        )

        self.assertEqual(
            report.catalog.resolve("Samples"),
            TagSpec("%R300", "INT", 16),
        )

    def test_nested_explicit_elements(self):
        report = self.load(
            variable(
                "Samples", "%R300", "REAL",
                dimension1=3,
                children=(
                    variable(
                        "Samples[0]", "%R300", "REAL"
                    ),
                    variable(
                        "Samples[1]", "%R302", "REAL"
                    ),
                    variable(
                        "Samples[2]", "%R304", "REAL"
                    ),
                ),
            )
        )

        self.assertTrue(report.complete)
        self.assertEqual(report.imported_count, 4)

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

        self.assertEqual(
            plan.blocks[0].transfer.count,
            6,
        )

    def test_nested_invalid_element_address(self):
        report = self.load(
            variable(
                "Samples", "%R300", "REAL",
                dimension1=3,
                children=(
                    variable(
                        "Samples[1]", "%R301", "REAL"
                    ),
                ),
            )
        )

        self.assertEqual(report.imported_count, 1)
        self.assertEqual(report.skipped_count, 1)
        self.assertIn(
            "address",
            report.issues[0].message,
        )

        self.assertNotIn(
            "Samples[1]", report.catalog
        )

    def test_nested_invalid_index_and_type(self):
        report = self.load(
            variable(
                "Samples", "%R300", "INT",
                dimension1=2,
                children=(
                    variable(
                        "Samples[2]", "%R302", "INT"
                    ),
                    variable(
                        "Samples[0]", "%R300", "WORD"
                    ),
                ),
            )
        )

        self.assertEqual(report.imported_count, 1)
        self.assertEqual(report.skipped_count, 2)

    def test_unsupported_parent_does_not_import_children(self):
        report = self.load(
            variable(
                "Matrix", "%R300", "INT",
                dimension1=2,
                dimension2=2,
                children=(
                    variable(
                        "Matrix[0]", "%R300", "INT"
                    ),
                ),
            )
        )

        self.assertEqual(report.imported_count, 0)
        self.assertEqual(report.skipped_count, 2)

    def test_unsupported_definitions_reported(self):
        report = self.load(
            variable("Good", "%R200", "INT"),
            variable("Unmapped", "", "INT"),
            variable("Text", "%R300", "STRING"),
            variable("NoType", "%R400", ""),
            variable("InvalidArea", "%L20", "WORD"),
            variable("BadBool", "%R500", "BOOL"),
            variable("Indirect", "Other", "WORD"),
            variable("Remote", "%R600", source="Other"),
            variable("NoSource", "%R700", source=""),
            variable("Matrix", "%R800", dimension2=2),
            variable("BadDimension", "%R900", dimension1=-1),
        )

        self.assertFalse(report.complete)
        self.assertEqual(report.variables_seen, 11)
        self.assertEqual(report.imported_count, 1)
        self.assertEqual(report.skipped_count, 10)

        self.assertEqual(
            tuple(report.catalog),
            ("Good",),
        )

        self.assertEqual(
            report.issues[0].name,
            "Unmapped",
        )

    def test_wire_address_envelope(self):
        report = self.load(
            variable("LastWord", "%R65536"),
            variable("LastBit", "%M524288", "BOOL"),
            variable("Overflow", "%R65536", "REAL"),
            variable(
                "ArrayOverflow", "%M524288", "BOOL",
                dimension1=2,
            ),
        )

        self.assertEqual(report.imported_count, 2)
        self.assertEqual(report.skipped_count, 2)

    def test_aliases_and_system_references(self):
        report = self.load(
            variable("Signed", "%R200", "INT"),
            variable("Unsigned", "%R200", "WORD"),
            variable("System_Flag", "%S7", "BOOL"),
        )

        self.assertTrue(report.complete)

        self.assertEqual(
            report.catalog.names_for("%R200"),
            ("Signed", "Unsigned"),
        )

        self.assertTrue(
            report.catalog.resolve(
                "System_Flag"
            ).is_system
        )

    def test_address_like_symbol_preserved(self):
        report = self.load(
            variable("R200", "%R300", "INT")
        )

        self.assertEqual(
            report.catalog.resolve("R200"),
            TagSpec("%R300", "INT"),
        )

        plan = compile_read(
            "R200",
            catalog=report.catalog,
        )

        self.assertIsNotNone(
            plan.items[0].error
        )

    def test_duplicate_names_reject_entire_import(self):
        with self.assertRaisesRegex(
            ConfigurationError,
            "Duplicate PME variable",
        ):
            self.load(
                variable("Level", "%R200"),
                variable("level", ""),
            )

    def test_strict_constructor(self):
        self.load(
            variable("Level", "%R200")
        )

        catalog = TagCatalog.from_pme(
            self.path
        )

        self.assertEqual(len(catalog), 1)

        self.load(
            variable("Level", "%R200"),
            variable("Unmapped", ""),
        )

        with self.assertRaisesRegex(
            ConfigurationError,
            "PME import incomplete",
        ):
            TagCatalog.from_pme(self.path)

    def test_empty_document(self):
        report = self.load()

        self.assertTrue(report.complete)
        self.assertEqual(report.variables_seen, 0)
        self.assertEqual(report.imported_count, 0)

    def test_malformed_document_and_wrong_root(self):
        for payload in (
            "<Variables>",
            "<project/>",
            "<Variables><Other/></Variables>",
        ):
            self.path.write_text(
                payload,
                encoding="utf-8",
            )

            with self.assertRaises(
                ConfigurationError
            ):
                import_pme(self.path)

    def test_doctype_rejected(self):
        self.path.write_text(
            '<!DOCTYPE Variables ['
            '<!ENTITY example "unexpected">'
            ']><Variables/>',
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            ConfigurationError,
            "DTD",
        ):
            import_pme(self.path)

    def test_duplicate_metadata_field_reported(self):
        node = variable("Level", "%R200")

        ET.SubElement(
            node, "IOAddress"
        ).text = "%R300"

        report = self.load(node)

        self.assertEqual(report.imported_count, 0)
        self.assertEqual(report.skipped_count, 1)

    def test_missing_dimensions_reported(self):
        node = variable("Level", "%R200")

        node.remove(
            node.find("ArrayDimension1")
        )

        report = self.load(node)

        self.assertFalse(report.complete)
        self.assertEqual(report.imported_count, 0)

    def test_unsupported_file_extension(self):
        with self.assertRaises(
            ConfigurationError
        ):
            import_pme(
                self.path.with_suffix(".txt")
            )


if __name__ == "__main__":
    unittest.main()