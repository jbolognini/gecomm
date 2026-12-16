"""Run the self-contained standard-library test suite."""

import argparse
import os
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "-k", "--match", action="append", default=[],
        help="Only run test names matching this substring or glob (repeatable)",
    )
    args = parser.parse_args()
    sys.path.insert(0, str(ROOT))

    loader = unittest.TestLoader()
    if args.match:
        loader.testNamePatterns = [
            pattern if "*" in pattern else "*" + pattern + "*"
            for pattern in args.match
        ]
    suite = loader.discover(
        str(ROOT / "tests"),
        pattern="test_*.py",
    )

    if not suite.countTestCases():
        print("ERROR: no tests discovered")
        return 1

    # Opt in on hosted CI; leave ordinary local/Pythonista runs unchanged.
    # A hard exit also handles deadlocks during test cleanup, where an
    # asyncio timeout alone cannot guarantee the process will terminate.
    seconds = int(os.environ.get("GECOMM_TEST_WATCHDOG_SECONDS", "0"))
    if seconds < 0:
        parser.error("GECOMM_TEST_WATCHDOG_SECONDS must be nonnegative")
    if seconds:
        import faulthandler

        faulthandler.enable()
        faulthandler.dump_traceback_later(seconds, exit=True)
    try:
        result = unittest.TextTestRunner(verbosity=2).run(suite)
    finally:
        if seconds:
            faulthandler.cancel_dump_traceback_later()

    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
