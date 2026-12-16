"""Audit and optionally build gecomm release distributions.

The default source audit requires only the standard library.

Building requires a desktop Python environment with
setuptools, wheel, build and pip already installed.

No package upload or dependency download is performed.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import importlib.metadata
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import zipfile

from email.parser import BytesParser
from pathlib import Path, PurePosixPath


ROOT = Path(__file__).resolve().parent

ROOT_FILES = (
    "README.md",
    "CHANGELOG.md",
    "CONTRIBUTING.md",
    "SECURITY.md",
    "LICENSE",
    "pyproject.toml",
    "MANIFEST.in",
    "run_tests.py",
    "run_benchmarks.py",
    "run_polling_benchmarks.py",
    "run_polling_recovery.py",
    "run_catalog_check.py",
    "run_hardware_check.py",
    "run_release_check.py",
)

PUBLIC_TREES = {
    "gecomm": ".py",
    "tests": ".py",
    "docs": ".md",
}

MAX_ARCHIVE_BYTES = 64 * 1024 * 1024


class ReleaseCheckError(Exception):
    """Release validation failed."""


def require(condition, message):
    if not condition:
        raise ReleaseCheckError(message)


def checked_path(name):
    """Reject unsafe or ambiguous archive member paths."""

    require(
        isinstance(name, str)
        and bool(name)
        and "\\" not in name
        and ":" not in name
        and "\x00" not in name,
        "Invalid archive path",
    )

    parts = name.split("/")

    require(
        all(
            part not in ("", ".", "..")
            for part in parts
        ),
        "Unsafe archive path",
    )

    return PurePosixPath(name)


def read_source(root, relative):
    path = root / relative

    require(
        not path.is_symlink()
        and path.is_file(),
        f"Invalid source file: {relative}",
    )

    require(
        path.resolve().is_relative_to(
            root.resolve()
        ),
        "Source path escapes project root",
    )

    return path.read_bytes()


def collect_sources(root):
    """Select only explicitly approved source locations."""

    root = Path(root)

    sources = {
        name: read_source(root, name)
        for name in ROOT_FILES
    }

    for directory, extension in PUBLIC_TREES.items():
        base = root / directory

        require(
            base.is_dir()
            and not base.is_symlink(),
            f"Invalid public source tree: {directory}",
        )

        count = 0

        for path in sorted(base.rglob("*")):
            relative = path.relative_to(root)

            if any(
                part.startswith(".")
                or part == "__pycache__"
                for part in relative.parts
            ):
                continue

            require(
                not path.is_symlink(),
                f"Symbolic link in public tree: {relative}",
            )

            if not path.is_file():
                continue

            if path.suffix != extension:
                continue

            name = relative.as_posix()

            checked_path(name)

            sources[name] = read_source(
                root,
                relative,
            )

            count += 1

        require(
            count > 0,
            f"No approved files in {directory}",
        )

    # The wheel configuration currently declares
    # one flat Python package.
    require(
        all(
            len(PurePosixPath(name).parts) == 2
            for name in sources
            if name.startswith("gecomm/")
        ),
        "Unexpected nested package source",
    )

    return sources


def source_version(sources):
    tree = ast.parse(
        sources["gecomm/__init__.py"]
    )

    versions = []

    for statement in tree.body:
        if isinstance(statement, ast.Assign):
            if any(
                isinstance(target, ast.Name)
                and target.id == "__version__"
                for target in statement.targets
            ):
                versions.append(
                    ast.literal_eval(
                        statement.value
                    )
                )

    require(
        len(versions) == 1
        and isinstance(versions[0], str),
        "Invalid package version declaration",
    )

    version = versions[0]

    config = sources[
        "pyproject.toml"
    ].decode("utf-8")

    matches = re.findall(
        r'^version\s*=\s*"([^"]+)"\s*$',
        config,
        re.MULTILINE,
    )

    require(
        matches == [version],
        "Package and build metadata versions differ",
    )

    return version


def write_sources(destination, sources):
    destination.mkdir(
        parents=True,
        exist_ok=True,
    )

    for name, data in sources.items():
        checked_path(name)

        path = destination / name

        path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        with path.open("xb") as handle:
            handle.write(data)


def source_digest(sources):
    digest = hashlib.sha256()

    for name, data in sorted(sources.items()):
        digest.update(
            name.encode("utf-8")
        )

        digest.update(b"\x00")

        digest.update(
            hashlib.sha256(data).digest()
        )

    return digest.hexdigest()


def verify_contents(
    members,
    expected,
    allowed_extra=(),
    required_extra=(),
):
    actual = set(members)
    required = set(expected)

    missing = (
        required
        | set(required_extra)
    ) - actual

    unexpected = (
        actual
        - required
        - set(allowed_extra)
    )

    require(
        not missing,
        f"Missing distribution members: {sorted(missing)}",
    )

    require(
        not unexpected,
        f"Unexpected distribution members: {sorted(unexpected)}",
    )

    for name, data in expected.items():
        require(
            members[name] == data,
            f"Distribution content differs: {name}",
        )


def verify_metadata(data, version):
    metadata = BytesParser().parsebytes(data)

    require(
        metadata.get_all("Name") == ["gecomm"],
        "Incorrect distribution name",
    )

    require(
        metadata.get_all("Version") == [version],
        "Incorrect distribution version",
    )

    require(
        metadata.get_all("Requires-Python") == [
            ">=3.10"
        ],
        "Incorrect Python version requirement",
    )

    require(
        not metadata.get_all("Requires-Dist"),
        "Unexpected runtime dependency",
    )

    require(
        metadata.get_all("License-Expression") == [
            "MIT"
        ],
        "Incorrect license metadata",
    )


def add_member(members, name, data):
    checked_path(name)

    require(
        name not in members,
        "Duplicate archive member",
    )

    require(
        len(data) <= MAX_ARCHIVE_BYTES,
        "Archive member exceeds audit limit",
    )

    members[name] = data


def read_wheel(path):
    members = {}

    with zipfile.ZipFile(path) as archive:
        entries = archive.infolist()

        require(
            sum(
                entry.file_size
                for entry in entries
            ) <= MAX_ARCHIVE_BYTES,
            "Wheel exceeds audit size limit",
        )

        for entry in entries:
            name = entry.filename

            if entry.is_dir():
                checked_path(
                    name.rstrip("/")
                )
                continue

            mode = (
                entry.external_attr >> 16
            )

            require(
                not stat.S_ISLNK(mode),
                "Symbolic link in wheel",
            )

            add_member(
                members,
                name,
                archive.read(entry),
            )

    return members


def read_sdist(path, prefix):
    members = {}

    with tarfile.open(path, "r:gz") as archive:
        entries = archive.getmembers()

        require(
            sum(
                entry.size
                for entry in entries
            ) <= MAX_ARCHIVE_BYTES,
            "Source archive exceeds audit size limit",
        )

        for entry in entries:
            parts = checked_path(
                entry.name.rstrip("/")
            ).parts

            require(
                parts[0] == prefix,
                "Unexpected source archive root",
            )

            if entry.isdir():
                continue

            require(
                entry.isfile()
                and len(parts) > 1,
                "Unsupported source archive member",
            )

            name = "/".join(parts[1:])

            with archive.extractfile(entry) as handle:
                add_member(
                    members,
                    name,
                    handle.read(),
                )

    return members


def verify_wheel(path, sources, version):
    expected_filename = (
        f"gecomm-{version}-py3-none-any.whl"
    )

    require(
        path.name == expected_filename,
        "Wheel is not the expected universal wheel",
    )

    members = read_wheel(path)

    prefix = (
        f"gecomm-{version}.dist-info/"
    )

    expected = {
        name: data
        for name, data in sources.items()
        if name.startswith("gecomm/")
    }

    expected[
        prefix + "licenses/LICENSE"
    ] = sources["LICENSE"]

    required = {
        prefix + "METADATA",
        prefix + "WHEEL",
        prefix + "RECORD",
    }

    allowed = required | {
        prefix + "top_level.txt",
    }

    verify_contents(
        members,
        expected,
        allowed_extra=allowed,
        required_extra=required,
    )

    verify_metadata(
        members[prefix + "METADATA"],
        version,
    )

    wheel = BytesParser().parsebytes(
        members[prefix + "WHEEL"]
    )

    require(
        wheel.get_all("Root-Is-Purelib") == [
            "true"
        ],
        "Wheel is not a pure-Python distribution",
    )

    require(
        wheel.get_all("Tag") == [
            "py3-none-any"
        ],
        "Unexpected wheel platform tags",
    )

    return members


def verify_sdist(path, sources, version):
    prefix = f"gecomm-{version}"

    require(
        path.name == prefix + ".tar.gz",
        "Unexpected source distribution filename",
    )

    members = read_sdist(
        path,
        prefix,
    )

    required = {
        "PKG-INFO",
        "setup.cfg",
        "gecomm.egg-info/PKG-INFO",
        "gecomm.egg-info/SOURCES.txt",
        "gecomm.egg-info/dependency_links.txt",
        "gecomm.egg-info/top_level.txt",
    }

    verify_contents(
        members,
        sources,
        allowed_extra=required,
        required_extra=required,
    )

    verify_metadata(
        members["PKG-INFO"],
        version,
    )

    verify_metadata(
        members["gecomm.egg-info/PKG-INFO"],
        version,
    )

    return members


def export_source(sources, destination):
    """Export the approved source inventory as a ZIP.

    The archive contains no generated build metadata
    or files outside the approved source inventory.

    This is a desktop build handoff, not a Python
    source distribution or installable wheel.
    """

    destination = Path(destination)

    require(
        destination.suffix.lower() == ".zip",
        "Source export destination must end in .zip",
    )

    require(
        not destination.exists(),
        "Source export destination already exists",
    )

    require(
        sum(
            len(data)
            for data in sources.values()
        ) <= MAX_ARCHIVE_BYTES,
        "Source export exceeds audit size limit",
    )

    # Reject names that would collide on a
    # case-insensitive desktop filesystem.
    normalized = set()

    for name in sources:
        checked_path(name)

        key = name.casefold()

        require(
            key not in normalized,
            "Case-insensitive source path collision",
        )

        normalized.add(key)

    destination.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    created = False

    try:
        with destination.open("xb") as handle:
            created = True

            with zipfile.ZipFile(
                handle,
                mode="w",
                compression=zipfile.ZIP_DEFLATED,
                compresslevel=9,
            ) as archive:

                for name, data in sorted(
                    sources.items()
                ):
                    # Fixed timestamps avoid leaking
                    # local source modification times.
                    entry = zipfile.ZipInfo(
                        name,
                        date_time=(
                            1980, 1, 1, 0, 0, 0
                        ),
                    )

                    entry.create_system = 3

                    entry.external_attr = (
                        0o100644 << 16
                    )

                    entry.compress_type = (
                        zipfile.ZIP_DEFLATED
                    )

                    archive.writestr(
                        entry,
                        data,
                    )

        # Independently reopen and validate the
        # archive against the approved inventory.
        members = read_wheel(destination)

        verify_contents(
            members,
            sources,
        )

        digest = hashlib.sha256(
            destination.read_bytes()
        ).hexdigest()

    except BaseException:
        if created:
            destination.unlink(
                missing_ok=True
            )

        raise

    return digest
def installed_tool_version(name):
    try:
        return importlib.metadata.version(
            name
        )

    except importlib.metadata.PackageNotFoundError:
        return None


def command(arguments, cwd):
    print(
        "Executing:",
        " ".join(arguments),
        flush=True,
    )

    subprocess.run(
        [sys.executable, *arguments],
        cwd=str(cwd),
        check=True,
    )


def build_and_validate(
    sources,
    version,
    destination,
):
    require(
        not destination.exists(),
        "Release destination already exists",
    )

    for name in (
        "setuptools",
        "wheel",
        "build",
        "pip",
    ):
        require(
            installed_tool_version(name)
            is not None,
            f"Missing build tool: {name}",
        )

    with tempfile.TemporaryDirectory(
        prefix="gecomm-release-"
    ) as temporary:
        work = Path(temporary)

        staged = work / "source"
        artifacts = work / "artifacts"
        extracted = work / "extracted"
        installed = work / "installed"

        write_sources(
            staged,
            sources,
        )

        # The default build workflow creates the
        # wheel from the generated source distribution.
        # No isolation environment or dependency
        # installation is requested.
        command(
            [
                "-m",
                "build",
                "--no-isolation",
                "--outdir",
                str(artifacts),
            ],
            staged,
        )

        wheel_files = list(
            artifacts.glob("*.whl")
        )

        source_files = list(
            artifacts.glob("*.tar.gz")
        )

        require(
            len(wheel_files) == 1
            and len(source_files) == 1
            and len(list(artifacts.iterdir())) == 2,
            "Expected exactly one wheel and one sdist",
        )

        wheel_path = wheel_files[0]
        sdist_path = source_files[0]

        verify_wheel(
            wheel_path,
            sources,
            version,
        )

        sdist_members = verify_sdist(
            sdist_path,
            sources,
            version,
        )

        print(
            "Distribution content audits: PASSED"
        )

        # Reconstruct the audited archive without
        # using unrestricted archive extraction.
        write_sources(
            extracted,
            sdist_members,
        )

        command(
            [
                "-I",
                str(extracted / "run_tests.py"),
            ],
            work,
        )

        print(
            "Clean source distribution tests: PASSED"
        )

        # Install the exact audited wheel without
        # package-index access or dependency resolution.
        command(
            [
                "-m",
                "pip",
                "install",
                "--no-index",
                "--no-deps",
                "--target",
                str(installed),
                str(wheel_path),
            ],
            work,
        )

        smoke = (
            "import sys, pathlib, importlib.metadata\n"
            "target = pathlib.Path(sys.argv[1]).resolve()\n"
            "sys.path.insert(0, str(target))\n"
            "import gecomm\n"
            "assert pathlib.Path(gecomm.__file__).resolve()"
            ".is_relative_to(target)\n"
            "assert gecomm.__version__ == sys.argv[2]\n"
            "assert importlib.metadata.version('gecomm')"
            " == sys.argv[2]\n"
            "for name in gecomm.__all__:\n"
            "    assert hasattr(gecomm, name), name\n"
            "with gecomm.SrtpDriver('127.0.0.1') as plc:\n"
            "    plan = plc.compile_read('%R100', '%R101')\n"
            "    assert plan.request_count == 2\n"
            "    assert plan.transfer_count == 1\n"
            "print('Installed wheel smoke test: PASSED')\n"
        )

        command(
            [
                "-I",
                "-c",
                smoke,
                str(installed),
                version,
            ],
            work,
        )

        # Publish locally only after all checks
        # have passed. Never overwrite another
        # release directory.
        destination.mkdir(
            parents=True,
            exist_ok=False,
        )

        for path in (
            wheel_path,
            sdist_path,
        ):
            output = destination / path.name

            with path.open("rb") as source:
                with output.open("xb") as target:
                    shutil.copyfileobj(
                        source,
                        target,
                    )

            print(
                "Validated artifact:",
                output.name,
            )

            print(
                "SHA256:",
                hashlib.sha256(
                    output.read_bytes()
                ).hexdigest(),
            )


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__,
    )

    parser.add_argument(
        "--build",
        action="store_true",
        help="Build and validate local distributions",
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT / "dist" / "release-check",
    )

    parser.add_argument(
        "--export-source",
        type=Path,
        default=None,
        metavar="ZIP_FILE",
        help=(
            "Export an audited source ZIP "
            "for desktop build handoff"
        ),
    )
    args = parser.parse_args(argv)
    if args.build and args.export_source is not None:
        parser.error(
            "Select either --build or --export-source"
        )

    try:
        sources = collect_sources(ROOT)
        version = source_version(sources)

        print("Package:", "gecomm")
        print("Version:", version)

        print(
            "Approved source files:",
            len(sources),
        )

        for directory in PUBLIC_TREES:
            count = sum(
                name.startswith(directory + "/")
                for name in sources
            )

            print(
                f"  {directory}: {count}"
            )

        print(
            "Approved source bytes:",
            sum(
                len(data)
                for data in sources.values()
            ),
        )

        print(
            "Source inventory SHA256:",
            source_digest(sources),
        )

        print("Source inventory: PASSED")

        for name in (
            "setuptools",
            "wheel",
            "build",
            "pip",
        ):
            print(
                f"Build tool {name}:",
                installed_tool_version(name)
                or "not installed",
            )

        if args.export_source is not None:
            destination = args.export_source.absolute()

            digest = export_source(
                sources,
                destination,
            )

            print(
                "Source export:",
                str(destination),
            )

            print(
                "Source export files:",
                len(sources),
            )

            print(
                "Source export bytes:",
                destination.stat().st_size,
            )

            print(
                "Source ZIP SHA256:",
                digest,
            )

            print(
                "Source export content audit: PASSED"
            )
        if args.build:
            build_and_validate(
                sources,
                version,
                args.output.resolve(),
            )

        else:
            print(
                "Distribution build: NOT REQUESTED"
            )

        print(
            "Manual source provenance and "
            "confidential-content review remain required."
        )

        return 0

    except (
        ReleaseCheckError,
        OSError,
        subprocess.SubprocessError,
        ValueError,
        NotImplementedError,
    ) as error:
        print(
            f"Release check failed: {error}",
            file=sys.stderr,
        )

        return 1


if __name__ == "__main__":
    sys.exit(main())
