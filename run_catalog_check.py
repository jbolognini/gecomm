"""Offline PME catalog import inspection.

Only aggregate counts are printed by default.

No PLC communication occurs.
"""

import argparse
from collections import Counter

from gecomm import import_pme


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument("path")

    parser.add_argument(
        "--details",
        action="store_true",
    )

    parser.add_argument(
        "--compare",
        help="Compare with a second variable export",
    )

    parser.add_argument(
        "--csv-encoding",
        default="utf-8-sig",
    )
    args = parser.parse_args()

    report = import_pme(
        args.path,
        csv_encoding=args.csv_encoding,
    )

    print("PME catalog import")
    print("Format:", report.source_format)
    print("Definitions:", report.variables_seen)
    print("Imported:", report.imported_count)
    print("Skipped:", report.skipped_count)
    print("Complete:", report.complete)

    print("Datatypes:")

    for dtype, count in sorted(
        Counter(
            entry.dtype
            for entry in report.catalog.entries
        ).items()
    ):
        print(f"  {dtype}: {count}")

    arrays = sum(
        entry.count > 1
        for entry in report.catalog.entries
    )

    print("Multi-element arrays:", arrays)

    if args.details:
        for issue in report.issues:
            print(
                f"{issue.ordinal}: "
                f"{issue.name!r}: "
                f"{issue.message}"
            )


    if args.compare:
        other = import_pme(
            args.compare,
            csv_encoding=args.csv_encoding,
        )

        first = {
            entry.name.casefold(): entry
            for entry in report.catalog.entries
        }

        second = {
            entry.name.casefold(): entry
            for entry in other.catalog.entries
        }

        only_first = first.keys() - second.keys()
        only_second = second.keys() - first.keys()

        different = {
            key
            for key in first.keys() & second.keys()
            if first[key] != second[key]
        }

        same_order = (
            tuple(report.catalog)
            == tuple(other.catalog)
        )

        print()
        print("Cross-format comparison")
        print("First format:", report.source_format)
        print("Second format:", other.source_format)
        print("Second definitions:", other.variables_seen)
        print("Second imported:", other.imported_count)
        print("Second skipped:", other.skipped_count)
        print("Only in first:", len(only_first))
        print("Only in second:", len(only_second))
        print("Different definitions:", len(different))
        print("Same insertion order:", same_order)

        equivalent = (
            report.complete
            and other.complete
            and not only_first
            and not only_second
            and not different
        )

        print("Equivalent catalogs:", equivalent)

        if args.details:
            for key in sorted(only_first):
                print("Only in first:", first[key].name)

            for key in sorted(only_second):
                print("Only in second:", second[key].name)

            for key in sorted(different):
                print("Different:", first[key].name)

        if not equivalent:
            raise SystemExit(1)
if __name__ == "__main__":
    main()