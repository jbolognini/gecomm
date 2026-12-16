"""Run the self-contained standard-library test suite."""

import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parent


def main():
    sys.path.insert(0, str(ROOT))

    suite = unittest.defaultTestLoader.discover(
        str(ROOT / "tests"),
        pattern="test_*.py",
    )

    if not suite.countTestCases():
        print("ERROR: no tests discovered")
        return 1

    result = unittest.TextTestRunner(
        verbosity=2
    ).run(suite)

    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())