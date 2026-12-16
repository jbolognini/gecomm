"""Release source and distribution audit regression tests."""

import tempfile
import unittest

from pathlib import Path

from run_release_check import (
    ROOT,
    ReleaseCheckError,
    add_member,
    checked_path,
    export_source,
    read_wheel,
    collect_sources,
    source_digest,
    source_version,
    verify_contents,
    verify_metadata,
    write_sources,
)


class ReleaseCheckTests(unittest.TestCase):

    def test_unsafe_archive_paths_rejected(self):
        for name in (
            "",
            "/absolute",
            "../outside",
            "package/../outside",
            "package/./file",
            "package//file",
            "C:/outside",
            "package\\file",
            "package/\x00file",
        ):
            with self.subTest(name=name):
                with self.assertRaises(
                    ReleaseCheckError
                ):
                    checked_path(name)

    def test_duplicate_member_rejected(self):
        members = {}

        add_member(
            members,
            "gecomm/client.py",
            b"first",
        )

        with self.assertRaises(
            ReleaseCheckError
        ):
            add_member(
                members,
                "gecomm/client.py",
                b"second",
            )

    def test_missing_source_rejected(self):
        with self.assertRaises(
            ReleaseCheckError
        ):
            verify_contents(
                {},
                {"gecomm/client.py": b"source"},
            )

    def test_unexpected_source_rejected(self):
        with self.assertRaises(
            ReleaseCheckError
        ):
            verify_contents(
                {
                    "gecomm/client.py": b"source",
                    "unapproved/private.txt": b"private",
                },
                {
                    "gecomm/client.py": b"source",
                },
            )

    def test_modified_source_rejected(self):
        with self.assertRaises(
            ReleaseCheckError
        ):
            verify_contents(
                {"gecomm/client.py": b"changed"},
                {"gecomm/client.py": b"original"},
            )

    def test_required_metadata_rejected_when_missing(self):
        with self.assertRaises(
            ReleaseCheckError
        ):
            verify_contents(
                {"gecomm/client.py": b"source"},
                {"gecomm/client.py": b"source"},
                allowed_extra={"METADATA"},
                required_extra={"METADATA"},
            )

    def test_valid_distribution_metadata(self):
        metadata = (
            b"Metadata-Version: 2.4\n"
            b"Name: gecomm\n"
            b"Version: 0.1.0.dev0\n"
            b"Requires-Python: >=3.10\n"
            b"License-Expression: MIT\n"
            b"\n"
        )

        verify_metadata(
            metadata,
            "0.1.0.dev0",
        )

        with self.assertRaises(
            ReleaseCheckError
        ):
            verify_metadata(
                metadata,
                "0.1.0a1",
            )

    def test_runtime_dependency_rejected(self):
        metadata = (
            b"Metadata-Version: 2.4\n"
            b"Name: gecomm\n"
            b"Version: 0.1.0.dev0\n"
            b"Requires-Python: >=3.10\n"
            b"License-Expression: MIT\n"
            b"Requires-Dist: unexpected-package\n"
            b"\n"
        )

        with self.assertRaises(
            ReleaseCheckError
        ):
            verify_metadata(
                metadata,
                "0.1.0.dev0",
            )

    def test_version_mismatch_rejected(self):
        sources = {
            "gecomm/__init__.py": (
                b'__version__ = "0.1.0.dev0"\n'
            ),
            "pyproject.toml": (
                b'version = "0.1.0a1"\n'
            ),
        }

        with self.assertRaises(
            ReleaseCheckError
        ):
            source_version(sources)

    def test_source_digest_is_order_independent(self):
        first = {
            "a.py": b"a",
            "b.py": b"b",
        }

        second = {
            "b.py": b"b",
            "a.py": b"a",
        }

        self.assertEqual(
            source_digest(first),
            source_digest(second),
        )

        second["a.py"] = b"changed"

        self.assertNotEqual(
            source_digest(first),
            source_digest(second),
        )

    def test_source_staging_excludes_unapproved_tree(self):
        sources = collect_sources(ROOT)

        with tempfile.TemporaryDirectory() as temp:
            staged = Path(temp) / "source"

            write_sources(
                staged,
                sources,
            )

            private = staged / "unapproved"

            private.mkdir()

            (private / "private.py").write_text(
                "private = True\n",
                encoding="utf-8",
            )

            self.assertEqual(
                collect_sources(staged),
                sources,
            )

    def test_staging_does_not_overwrite_files(self):
        with tempfile.TemporaryDirectory() as temp:
            staged = Path(temp)

            write_sources(
                staged,
                {"file.py": b"original"},
            )

            with self.assertRaises(
                FileExistsError
            ):
                write_sources(
                    staged,
                    {"file.py": b"changed"},
                )

            self.assertEqual(
                (staged / "file.py").read_bytes(),
                b"original",
            )

    def test_current_source_includes_project_license(self):
        sources = collect_sources(ROOT)

        self.assertIn(
            b"Copyright (c) 2026 Jesse Bolognini",
            sources["LICENSE"],
        )
        self.assertIn(b"MIT License", sources["LICENSE"])
        self.assertNotIn("LICENSE-MATTHEWS", sources)

    def test_current_source_version_consistency(self):
        import gecomm

        sources = collect_sources(ROOT)

        self.assertEqual(
            source_version(sources),
            gecomm.__version__,
        )


class SourceExportTests(unittest.TestCase):

    def test_export_preserves_exact_inventory(self):
        sources = {
            "README.md": b"Example project\n",
            "gecomm/__init__.py": b"version = 1\n",
            "tests/test_example.py": b"pass\n",
        }

        with tempfile.TemporaryDirectory() as temp:
            output = (
                Path(temp)
                / "dist"
                / "source.zip"
            )

            digest = export_source(
                sources,
                output,
            )

            self.assertTrue(
                output.is_file()
            )

            self.assertEqual(
                read_wheel(output),
                sources,
            )

            import hashlib

            self.assertEqual(
                digest,
                hashlib.sha256(
                    output.read_bytes()
                ).hexdigest(),
            )

    def test_export_is_deterministic(self):
        sources = {
            "b.py": b"second\n",
            "a.py": b"first\n",
        }

        reversed_sources = dict(
            reversed(
                tuple(sources.items())
            )
        )

        with tempfile.TemporaryDirectory() as temp:
            first = Path(temp) / "first.zip"
            second = Path(temp) / "second.zip"

            first_digest = export_source(
                sources,
                first,
            )

            second_digest = export_source(
                reversed_sources,
                second,
            )

            self.assertEqual(
                first_digest,
                second_digest,
            )

            self.assertEqual(
                first.read_bytes(),
                second.read_bytes(),
            )

    def test_existing_export_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "source.zip"

            output.write_bytes(
                b"existing file"
            )

            with self.assertRaises(
                ReleaseCheckError
            ):
                export_source(
                    {"a.py": b"new source"},
                    output,
                )

            self.assertEqual(
                output.read_bytes(),
                b"existing file",
            )

    def test_case_insensitive_collision_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "source.zip"

            with self.assertRaises(
                ReleaseCheckError
            ):
                export_source(
                    {
                        "docs/Readme.md": b"first",
                        "docs/README.md": b"second",
                    },
                    output,
                )

            self.assertFalse(
                output.exists()
            )

    def test_unsafe_export_path_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "source.zip"

            with self.assertRaises(
                ReleaseCheckError
            ):
                export_source(
                    {
                        "../outside.py": b"invalid"
                    },
                    output,
                )

            self.assertFalse(
                output.exists()
            )

    def test_export_requires_zip_extension(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "source.tar"

            with self.assertRaises(
                ReleaseCheckError
            ):
                export_source(
                    {"a.py": b"source"},
                    output,
                )

            self.assertFalse(
                output.exists()
            )

    def test_current_project_export(self):
        sources = collect_sources(ROOT)

        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "project.zip"

            export_source(
                sources,
                output,
            )

            self.assertEqual(
                read_wheel(output),
                sources,
            )
if __name__ == "__main__":
    unittest.main()
