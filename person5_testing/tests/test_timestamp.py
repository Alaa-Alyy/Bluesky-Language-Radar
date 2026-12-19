"""Offline checks of timestamp fixtures and the exported NiFi canonical regex."""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class TimestampContractTests(unittest.TestCase):
    def test_fixtures(self):
        folder = ROOT / "person2_filtering/test_timestamps"
        expected = json.loads((folder / "_expected_routes.json").read_text(encoding="utf-8"))
        for name, route in expected.items():
            with self.subTest(name=name):
                value = json.loads((folder / (name + ".json")).read_text(encoding="utf-8")).get("time_us")
                valid = type(value) is int and 1 <= value <= 9223372036854775807
                self.assertEqual(route == "accepted", valid)

    def test_exported_regex_boundaries(self):
        flow = json.loads((ROOT / "person3_kafka/Bluesky-Language-Radar-P3.flow.json").read_text(encoding="utf-8"))
        processors = flow["flowContents"]["processors"]
        prop = next(p for p in processors if p["name"].startswith("6b Validate canonical"))
        pattern = re.search(r"matches\('([^']+)'\)", prop["properties"]["valid"]).group(1)
        for n in [1, 9, 10, 10**17, 10**18, 9223372036854775806, 9223372036854775807]:
            self.assertIsNotNone(re.fullmatch(pattern, str(n)), n)
        for value in ["0", "-1", "9223372036854775808", "123.45", "", "abc", "1e3"]:
            self.assertIsNone(re.fullmatch(pattern, value), value)


if __name__ == "__main__":
    unittest.main()
