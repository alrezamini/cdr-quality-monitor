# این فایل رفتار خواندن فهرست سلول‌ها و فایل سطری را آزمایش می‌کند.
"""این فایل رفتار خواندن فهرست سلول‌ها و فایل سطری را آزمایش می‌کند."""
import tempfile
import unittest
from pathlib import Path

from tools.profiling.reader import load_inventory, read_lines


class ReaderTest(unittest.TestCase):
    # دو سطر با یک شناسهٔ سلول می‌سازد و رد شدن آن را بررسی می‌کند.
    def test_duplicate_reference_key_is_rejected(self):
        """دو سطر با یک شناسهٔ سلول می‌سازد و رد شدن آن را بررسی می‌کند."""
        with tempfile.TemporaryDirectory() as directory:
            inventory = Path(directory) / "inventory.csv"
            inventory.write_text("cell_id,region_id\nCELL0001,R1\nCELL0001,R2\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Duplicate inventory"):
                load_inventory(inventory)

    # چک می‌کند خط خالی و آخرین خطِ بدون نویسهٔ پایان خط از دست نروند.
    def test_reader_keeps_empty_line_and_final_unterminated_line(self):
        """چک می‌کند خط خالی و آخرین خطِ بدون نویسهٔ پایان خط از دست نروند."""
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "cdr.jsonl"
            source.write_bytes(b"first\n\nthird")
            self.assertEqual(list(read_lines(source)), [(1, b"first\n"), (2, b"\n"), (3, b"third")])
