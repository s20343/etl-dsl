"""Check CSV column order, row count and value multiplicity against a fixture."""

import argparse
import csv
import sys
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path


def read_csv(path, numeric_columns):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.reader(stream, strict=True, quoting=csv.QUOTE_NOTNULL)
        header = next(rows, None)
        if not header:
            raise ValueError(f"{path} has no header")
        missing = set(numeric_columns) - set(header)
        if missing:
            raise ValueError(f"{path} has no columns named {', '.join(sorted(missing))}")
        numeric_indexes = {header.index(name) for name in numeric_columns}
        counts = Counter()
        for row in rows:
            if not row and len(header) == 1:
                # A blank record in a single-column file is a single unquoted NULL.
                row = [None]
            if len(row) != len(header):
                raise ValueError(f"{path}, line {rows.line_num} has {len(row)} fields, expected {len(header)}")
            for index in numeric_indexes:
                if row[index] is not None:
                    try:
                        value = Decimal(row[index])
                    except InvalidOperation as error:
                        raise ValueError(f"{path}, line {rows.line_num} has an invalid number in {header[index]}") from error
                    if not value.is_finite():
                        raise ValueError(f"{path}, line {rows.line_num} has a non-finite number in {header[index]}")
                    row[index] = value
            counts[tuple(row)] += 1
        return header, counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("expected", type=Path)
    parser.add_argument("actual", nargs="+", type=Path)
    parser.add_argument("--numeric", action="append", default=[], metavar="COLUMN")
    args = parser.parse_args()
    if sys.version_info < (3, 13):
        parser.exit(2, "Python 3.13 or later is required for quote-aware CSV NULL comparisons.\n")
    try:
        expected_header, expected = read_csv(args.expected, args.numeric)
        matches = True
        for path in args.actual:
            header, rows = read_csv(path, args.numeric)
            if header != expected_header:
                print(f"{path} header {header} differs from {expected_header}")
                matches = False
            elif rows != expected:
                print(f"{path} has {rows.total()} rows, expected {expected.total()}")
                print(f"  Missing (up to 5): {(expected - rows).most_common(5)}")
                print(f"  Unexpected (up to 5): {(rows - expected).most_common(5)}")
                matches = False
            else:
                print(f"{path} matches ({len(header)} columns, {rows.total()} rows)")
        return 0 if matches else 1
    except (OSError, ValueError, csv.Error) as error:
        parser.exit(2, f"{error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
