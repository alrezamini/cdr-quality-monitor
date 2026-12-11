# Unit tests for request validation. No ClickHouse needed.
import unittest

from app import BadRequest, build_filter, parse_time


class FilterTest(unittest.TestCase):
    def test_full_filter(self):
        where, params = build_filter("region=R1,R2&cell=CELL0002&from=2026-01-01T00:05:00Z&to=2026-01-01T00:10:00Z&limit=50")
        self.assertIn("region_id IN {region:Array(String)}", where)
        self.assertEqual(params["region"], "['R1','R2']")
        self.assertEqual(params["cell"], "['CELL0002']")
        self.assertEqual(params["t_from"], "2026-01-01 00:05:00")
        self.assertEqual(params["limit"], "50")

    def test_alias_prefix(self):
        where, _ = build_filter("cell=CELL0004", prefix="a.")
        self.assertIn("a.cell_id IN", where)

    def test_no_filter(self):
        where, params = build_filter("")
        self.assertEqual(where, "1")
        self.assertEqual(params, {"limit": "1000"})

    def test_offset_converted_to_utc(self):
        self.assertEqual(parse_time("2026-01-01T03:35:00+03:30", "from"), "2026-01-01 00:05:00")

    def test_rejects_bad_input(self):
        for query in ("cell=CELL'0002", "region=,", "from=yesterday", "limit=0", "limit=99999",
                      "from=2026-01-01T01:00:00Z&to=2026-01-01T00:00:00Z", "drop=1"):
            with self.subTest(query=query), self.assertRaises(BadRequest):
                build_filter(query)


if __name__ == "__main__":
    unittest.main()
