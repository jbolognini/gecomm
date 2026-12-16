# Release preparation

The project uses explicit source staging and
distribution content validation before publication.

No release utility uploads packages or creates
a public repository.

## Source inventory audit

From the project directory:

    python run_release_check.py

This operation uses only Python's standard library.

It collects an explicit set of root-level files
and approved Python source and Markdown documentation
from the public project trees.

It verifies package version consistency and
calculates a deterministic source inventory digest.

Other root-level directories are not copied
into the release staging area.

This audit verifies the selected file inventory.
It does not certify that the contents of approved
files are free of confidential material.

Manual content and provenance reviews are
required before public distribution.

## Exporting source from Pythonista

The standard-library release utility can export
the approved source inventory without requiring
desktop packaging tools.

    python run_release_check.py --export-source dist/gecomm-source.zip

The export contains the approved library source,
tests, utilities, package metadata and documentation.

It excludes files outside the existing source
inventory, including local development resources.

The resulting ZIP has fixed member timestamps,
sorted member names and an independently verified
source inventory.

The utility prints the SHA256 checksum of the
completed archive.

Existing output files are never overwritten.

Use a different filename when creating another
source snapshot.

This ZIP is a source handoff archive, not an
installable wheel or formal source distribution.

Extract it into a new desktop directory before
running the release build procedure.

The ZIP inventory audit does not replace manual
confidential-content and licensing review.

### Windows build handoff

After extracting the ZIP, open PowerShell in
the extracted project directory.

Create a dedicated virtual environment:

    py -3 -m venv .venv

Install the build requirements:

    .\.venv\Scripts\python.exe -m pip install --upgrade "setuptools>=77" wheel build pip

Run the regression tests:

    .\.venv\Scripts\python.exe run_tests.py

Build and validate the distributions:

    .\.venv\Scripts\python.exe run_release_check.py --build

The final build command does not request
dependency installation or package publication.

The build environment must already contain
the necessary packaging tools.

Verify the transferred source ZIP checksum
before extraction when practical.

PowerShell provides:

    Get-FileHash -Algorithm SHA256 gecomm-source.zip

Compare the result with the checksum printed
by the source export utility.
## Building on desktop Python

Use a dedicated build environment with:

- Python 3.10 or later.
- setuptools satisfying pyproject.toml.
- wheel.
- build.
- pip.

Install the build requirements separately
using the normal approved package sources.

The runtime package has no third-party
dependencies.

Then execute:

    python run_release_check.py --build

The utility creates a temporary clean source
staging directory.

It builds a source distribution and universal
pure-Python wheel without creating a build
isolation environment or requesting dependency
installation.

The distribution audit checks:

- Expected archive filenames.
- Safe archive paths and member types.
- Required source files.
- Exact source file contents.
- Absence of unexpected archive members.
- Package name and version metadata.
- Python version requirement.
- MIT license metadata.
- Absence of declared runtime dependencies.
- Pure-Python universal wheel tags.

The extracted source distribution must pass
the complete standard regression suite.

The wheel is installed into a temporary target
directory with package-index access and dependency
installation disabled.

An isolated Python process verifies the installed
package location, version, public exports and
offline compiled-plan creation.

This installed-wheel smoke test is distinct
from the full source distribution regression suite.

Only validated artifacts are copied to:

    dist/release-check/

A different new output directory may be selected:

    python run_release_check.py --build --output dist/candidate

Existing release output directories are not
overwritten.

SHA256 checksums are printed for the resulting
distributions.

## Pythonista

The source inventory audit and regression suite
can run independently of desktop packaging tools.

If the required build tools or subprocess facilities
are unavailable, perform the distribution build in
a supported desktop Python environment.

Do not mark distribution validation complete
merely because the source audit passed.

## Manual publication gates

Before publishing any distribution:

1. Confirm package name availability.
2. Confirm copyright ownership.
3. Finalize third-party source provenance.
4. Review approved source files for confidential content.
5. Review the public documentation and compatibility matrix.
6. Select the release version and update the changelog.
7. Validate distributions built from that exact source version.
8. Record test platforms and hardware acceptance results.

Synthetic endpoint validation must not be represented
as physical-controller compatibility certification.

A successful local distribution build does not
authorize publication.