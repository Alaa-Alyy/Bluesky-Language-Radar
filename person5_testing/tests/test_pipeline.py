"""Offline contract checks for the Bluesky Language Radar pipeline."""

from __future__ import annotations

import json
import re
import unittest
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
FALLBACK = ROOT / "person1_ingestion" / "fallback_master"
SAMPLE = ROOT / "person2_filtering" / "test_sample"
EDGE_CASES = ROOT / "person2_filtering" / "test_edge_cases"
SPECIAL = {"und", "mul", "zxx", "mis"}


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def processor_map(path: Path):
    document = read_json(path)
    found = {}

    def visit(value):
        if isinstance(value, dict):
            if value.get("componentType") == "PROCESSOR":
                found[value["name"]] = value
            for child in value.values():
                visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)

    visit(document)
    return found


def classify(event):
    """Independent implementation of the documented team filter rule."""
    if event.get("kind") != "commit" or event.get("commit", {}).get("operation") != "create":
        return "basic"
    langs = event.get("commit", {}).get("record", {}).get("langs") or []
    if not langs or not isinstance(langs[0], str):
        return "basic"
    lang = re.split(r"[-_]", langs[0].strip().lower(), maxsplit=1)[0]
    if not re.fullmatch(r"[a-z]{2,3}", lang) or lang in SPECIAL:
        return "rule"
    if type(event.get("time_us")) is not int or not 1 <= event["time_us"] <= 9223372036854775807:
        return "timestamp"
    return f"kept {lang}"


def kafka_message(event):
    route = classify(event)
    if not route.startswith("kept "):
        return None
    return {"lang": route.removeprefix("kept "), "time_us": event["time_us"]}


def expected_filter_results(folder: Path):
    expected = read_json(folder / "_expected_routes.json")
    actual = {}
    for stem in expected:
        event = read_json(folder / f"{stem}.json")
        actual[stem] = classify(event)
    return expected, actual


class PipelineContractTests(unittest.TestCase):
    def test_01_source_fallback_is_complete_and_private(self):
        # PutFile records use UUID filenames without a .json extension.
        files = sorted(path for path in FALLBACK.iterdir() if path.is_file())
        self.assertEqual(7263, len(files))
        kinds = Counter()
        language_posts = 0
        allowed_top_level = {"kind", "time_us", "commit"}
        for path in files:
            event = read_json(path)
            self.assertLessEqual(set(event), allowed_top_level, path.name)
            self.assertIn(event.get("kind"), {"commit", "identity", "account"}, path.name)
            self.assertIsInstance(event.get("time_us"), int, path.name)
            kinds[event["kind"]] += 1
            if event["kind"] == "commit":
                self.assertLessEqual(set(event["commit"]), {"operation", "record"}, path.name)
                self.assertIn("operation", event["commit"], path.name)
                record = event["commit"].get("record") or {}
                self.assertLessEqual(set(record), {"langs"}, path.name)
                if event["commit"].get("operation") == "create" and record.get("langs"):
                    language_posts += 1
        self.assertEqual(3978, language_posts)
        self.assertEqual({"commit": 4963, "identity": 2256, "account": 44}, dict(kinds))

    def test_02_filter_sample_and_edge_cases_match_expected_routes(self):
        for folder, expected_counts in (
            (SAMPLE, {"kept": 9, "basic": 2, "rule": 1}),
            (EDGE_CASES, {"kept": 4, "basic": 3, "rule": 6, "timestamp": 1}),
        ):
            expected, actual = expected_filter_results(folder)
            self.assertEqual(expected, actual, folder.name)
            counts = Counter("kept" if route.startswith("kept ") else route for route in actual.values())
            self.assertEqual(expected_counts, dict(counts), folder.name)

    def test_03_kafka_payload_contract_is_exact(self):
        expected = read_json(SAMPLE / "_expected_routes.json")
        messages = []
        for stem, route in expected.items():
            event = read_json(SAMPLE / f"{stem}.json")
            message = kafka_message(event)
            if route.startswith("kept "):
                self.assertEqual({"lang", "time_us"}, set(message))
                self.assertEqual(route.removeprefix("kept "), message["lang"])
                self.assertIsInstance(message["time_us"], int)
                messages.append(message)
            else:
                self.assertIsNone(message)
        self.assertEqual(9, len(messages))
        self.assertEqual(Counter({"en": 4, "ar": 3, "ja": 1, "pt": 1}), Counter(m["lang"] for m in messages))

    def test_04_end_to_end_sample_windows_shares_and_ar_en_ratio(self):
        expected = read_json(SAMPLE / "_expected_routes.json")
        counts = defaultdict(Counter)
        for stem, route in expected.items():
            if not route.startswith("kept "):
                continue
            event = read_json(SAMPLE / f"{stem}.json")
            message = kafka_message(event)
            instant = datetime.fromtimestamp(message["time_us"] / 1_000_000, tz=timezone.utc)
            window = instant.replace(second=0, microsecond=0)
            counts[window][message["lang"]] += 1

        ordered = sorted(counts)
        self.assertEqual(2, len(ordered))
        self.assertEqual(Counter({"en": 3, "ar": 2, "ja": 1}), counts[ordered[0]])
        self.assertEqual(Counter({"en": 1, "ar": 1, "pt": 1}), counts[ordered[1]])
        expected_shares = [
            {"en": 50.0, "ar": 33.33, "ja": 16.67},
            {"en": 33.33, "ar": 33.33, "pt": 33.33},
        ]
        expected_ratios = [0.67, 1.0]
        for index, window in enumerate(ordered):
            total = sum(counts[window].values())
            shares = {lang: round(number * 100 / total, 2) for lang, number in counts[window].items()}
            self.assertEqual(expected_shares[index], shares)
            ratio = round(counts[window]["ar"] / counts[window]["en"], 2)
            self.assertEqual(expected_ratios[index], ratio)

    def test_05_restart_resume_settings_are_documented_in_spark_job(self):
        source = (ROOT / "person4_spark" / "lang_stream.py").read_text(encoding="utf-8")
        self.assertIn('.option("startingOffsets", "earliest")', source)
        self.assertIn('"checkpointLocation"', source)
        self.assertIn('withWatermark("event_time", "1 minute")', (ROOT / "person4_spark" / "analytics.py").read_text(encoding="utf-8"))
        self.assertIn('.option("subscribe", "bluesky-languages")', source)

    def test_06_back_pressure_path_and_fallback_rate_are_configured(self):
        document = read_json(ROOT / "person3_kafka" / "Bluesky-Language-Radar-P3.flow.json")
        connections = document["flowContents"].get("connections", [])
        raw_queue = next(
            (connection for connection in connections if connection.get("name") == "raw-events"),
            None,
        )
        self.assertIsNotNone(raw_queue, "ConnectWebSocket must have a bounded downstream queue")
        self.assertGreater(int(raw_queue["backPressureObjectThreshold"]), 0)
        procs = processor_map(ROOT / "person3_kafka" / "Bluesky-Language-Radar-P3.flow.json")
        rate = procs["1b Fallback rate 20/s (ControlRate)"]["properties"]
        self.assertEqual("20", rate["Maximum Rate"])
        self.assertEqual("flowfile count", rate["Rate Control Criteria"])
        self.assertEqual("100 millis", procs["1b Fallback rate 20/s (ControlRate)"]["yieldDuration"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
