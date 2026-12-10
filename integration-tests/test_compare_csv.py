import tempfile
import unittest
from pathlib import Path

from compare_csv import read_csv


class CompareCsvTests(unittest.TestCase):
    def test_one_column_preserves_bare_null_and_quoted_empty(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "one.csv"
            path.write_text('value\n\n""\nNULL\n\\N\n', encoding="utf-8")
            _, rows = read_csv(path, ())

            self.assertEqual({(None,): 1, ("",): 1, ("NULL",): 1, ("\\N",): 1}, rows)

    def test_quoted_empty_numeric_is_invalid(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "number.csv"
            path.write_text('id,amount\n1,\n2,""\n', encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "invalid number"):
                read_csv(path, ("amount",))


if __name__ == "__main__":
    unittest.main()
