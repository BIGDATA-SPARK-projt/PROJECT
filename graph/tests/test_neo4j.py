"""Tests against a real Neo4j instance. No database reset or destructive teardown."""

import json
import os
import tempfile
import unittest
from pathlib import Path

from fraud_graph.contracts import prepare
from fraud_graph.graph import analyze, connect
from fraud_graph.pipeline import read_rows, report, run
from fraud_graph.rules import Rules
from fraud_graph.scenario import generate


@unittest.skipUnless(os.getenv("NEO4J_PASSWORD"), "Définir NEO4J_PASSWORD pour Neo4j")
class Neo4jIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.payments, cls.scores, cls.labels = generate()

    def test_lookback_ties_distinct_customers_replay_and_future(self):
        sample = self.payments[0]
        history = [
            ("t0", "c0", "07:59:59.999999"),  # just outside the window
            ("t1", "c1", "08:00:00"), ("t2", "c1", "08:20:00"),
            ("t3", "c2", "08:59:59.999999"),
            ("t4", "c3", "09:00:00"), ("t5", "c4", "09:00:00"),
            ("t6", "c5", "09:00:00.000001"),
        ]
        txs = [dict(sample, transaction_id=tid, customer_id=cid, event_time=f"2025-01-02T{time}Z",
                    merchant_id="other" if tid in {"t2", "t3"} else "same", is_fraud=True)
               for tid, cid, time in history]
        models = [dict(transaction_id=r["transaction_id"], model_version="m",
                       feature_version="v", fraud_score=.3) for r in txs]
        clean, _, _, errors = prepare(txs, models)
        self.assertFalse(errors)
        with connect() as db, db.session(database=os.getenv("NEO4J_DATABASE", "neo4j")) as session:
            snapshot, counts = analyze(session, clean[::-1], 60, batch_size=2)
            self.assertEqual(counts["t4"], dict(device_customers=3, merchant_customers=2, pair_customers=2))
            self.assertEqual(counts["t4"], counts["t5"])
            self.assertEqual(counts["t6"]["device_customers"], 5)
            _, prefix = analyze(session, clean[:5], 60)
            self.assertEqual(prefix, {k: counts[k] for k in prefix})
            self.assertEqual(analyze(session, clean, 60), (snapshot, counts))
            stats = session.run("""
                MATCH (p:FGPayment {snapshot: $snapshot})-[r]-()
                RETURN count(DISTINCT p), count(r),
                       count(CASE WHEN 'is_fraud' IN keys(p) THEN 1 END), count(r.at)
            """, snapshot=snapshot).single()
            self.assertEqual(stats.values(), [7, 21, 0, 21])

    def test_end_to_end_demo_with_separate_labels(self):
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder)
            rows, summary = run(self.payments + self.payments[:1], self.scores[::-1], out, Rules())
            self.assertEqual((summary["transactions"], summary["duplicates"]), (320, 1))
            self.assertEqual(rows[34]["group_id"], "device:D-207")
            self.assertEqual(rows[34]["graph_risk"], .9)
            self.assertIsNone(rows[32]["group_id"])
            alerts = list(read_rows(str(out / "alerts.jsonl")))
            self.assertEqual(alerts, [r for r in rows if r["alert"]])
            self.assertNotIn("is_fraud", json.dumps(rows))
            self.assertIn("D-207", (out / "dashboard.html").read_text(encoding="utf-8"))
            metrics = report(rows, self.labels, out)
            self.assertEqual((metrics["groups"]["recovered"], metrics["groups"]["injected"]), (3, 4))
            self.assertEqual((metrics["model"]["tp"], metrics["enriched"]["tp"]), (5, 12))
            self.assertEqual((metrics["model"]["fp"], metrics["enriched"]["fp"]), (1, 3))
