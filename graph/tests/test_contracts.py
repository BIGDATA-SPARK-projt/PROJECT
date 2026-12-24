import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from fraud_graph.contracts import payment, prepare
from fraud_graph.pipeline import read_rows, run
from fraud_graph.rules import Rules, enrich


TX = dict(transaction_id="t1", customer_id="c1", merchant_id="m1", device_id="d1",
          event_time="2025-01-04T10:00:00+01:00", amount=30, currency="MAD",
          country="MA", channel="ONLINE", schema_version="1.0")
SCORE = dict(transaction_id="t1", fraud_score=0.07, model_version="v1", feature_version="f1")


class ContractTests(unittest.TestCase):
    def test_projection_and_duplicate_replay(self):
        rows, scores, dup, errors = prepare(
            [dict(TX, is_fraud=True, injected_group="A"), TX],
            [dict(SCORE, label=1), SCORE],
        )
        self.assertEqual((len(rows), len(scores), dup, errors), (1, 1, 2, []))
        self.assertEqual(rows[0]["event_time"], "2025-01-04T09:00:00.000000Z")
        for key in ("is_fraud", "label", "injected_group"):
            self.assertNotIn(key, rows[0] | scores["t1"])

    def test_inconsistent_join_or_label_in_features_rejected(self):
        for scores in ([], [SCORE, dict(SCORE, fraud_score=.8)], [dict(SCORE, customer_id="c2")],
                       [dict(SCORE, window_features={"is_fraud": 1})],
                       [dict(SCORE, event_time="2025-01-04T09:01:00Z")],
                       [dict(SCORE, fraud_score=float("nan"))], [dict(SCORE, fraud_score=True)]):
            with self.subTest(scores=scores):
                self.assertTrue(prepare([TX], scores)[-1])
        self.assertTrue(prepare([TX, dict(TX, device_id="d2")], [SCORE])[-1])

    def test_bad_data_stops_before_database(self):
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder)
            source = out / "payments.jsonl"
            source.write_text("{invalid}\n" + json.dumps(dict(TX, amount=-1)), encoding="utf8")
            with self.assertRaisesRegex(ValueError, "invalid.jsonl"):
                run(read_rows(str(source)), [], out, Rules())
            self.assertGreaterEqual(len(list(read_rows(str(out / "invalid.jsonl")))), 2)
            self.assertEqual(json.loads((out / "summary.json").read_text())["status"], "incomplete")
            self.assertFalse((out / "alerts.jsonl").exists())
        for changes in (dict(event_time="2025-01-01"), dict(schema_version="2"),
                        dict(amount=True), dict(device_id=" "), dict(amount=float("inf"))):
            with self.assertRaises(ValueError):
                payment(TX | changes)

    def test_spark_curated_partition_and_utc_int96(self):
        with tempfile.TemporaryDirectory() as folder:
            zone = Path(folder)
            part = zone / "event_date=2025-01-04"
            part.mkdir()
            row = dict(TX, event_time=datetime(2025, 1, 4, 9), source_topic="transactions-raw",
                       source_partition=3, source_offset=21, label_field_stripped=True)
            pq.write_table(pa.Table.from_pylist([row]), part / "b0000000003-part-0.parquet",
                           use_deprecated_int96_timestamps=True)
            (zone / "_SUCCESS").touch()
            (zone / "_committed_batches").mkdir()
            (zone / "_committed_batches" / "batch_3.json").write_text("{}")
            tx = payment(next(read_rows(str(zone))))
            self.assertEqual(tx["event_time"], payment(TX)["event_time"])
            self.assertEqual(tx["source_offset"], 21)
            self.assertNotIn("label_field_stripped", tx)


class RuleTests(unittest.TestCase):
    def score(self, d, m, pair, model=.05, rules=Rules()):
        return enrich(TX, dict(SCORE, fraud_score=model),
                      dict(device_customers=d, merchant_customers=m, pair_customers=pair), rules)

    def test_merchant_review_vs_device_alert(self):
        shop = self.score(1, 5, 1)
        self.assertEqual((shop["risk_level"], shop["group_id"]), ("REVIEW", "merchant:m1"))
        self.assertFalse(shop["alert"])
        self.assertEqual(self.score(3, 4, 1)["graph_risk"], .72)
        star = self.score(3, 6, 3)
        self.assertEqual(star["graph_risk"], .90)
        self.assertEqual(star["group_id"], "device:d1")
        self.assertEqual(len(star["reasons"]), 3)
        self.assertEqual(star["alert_id"], "graph-v1:t1")
        self.assertFalse(self.score(3, 4, 1, rules=Rules(threshold=.75))["alert"])

    def test_model_preserved_threshold_inclusive(self):
        self.assertTrue(self.score(1, 1, 1, .65)["alert"])
        self.assertEqual(self.score(3, 4, 3, .98)["combined_score"], .98)
        for bad in (dict(lookback_minutes=0), dict(device_min=1), dict(threshold=1.01)):
            with self.assertRaises(ValueError):
                Rules(**bad)
