import json
import unittest
from copy import deepcopy

from fraud_graph.evaluation import evaluate, render_report


def row(tx, model, combined, group=None, threshold=0.5):
    return {
        "transaction_id": tx, "event_time": "2025-01-02T01:00:00Z", "customer_id": "C" + tx,
        "model_version": "v1", "fraud_score": model, "graph_risk": combined - model,
        "combined_score": combined, "group_id": group, "threshold": threshold,
        "alert": combined >= threshold,
    }


class TestEvaluation(unittest.TestCase):
    def setUp(self):
        self.rows = [
            row("1", .8, .8),
            row("2", .3, .5, "device-7"),
            row("3", .2, .3, "device-7"),
            row("4", .1, .7, "merchant-5"),
            row("5", .1, .1),
        ]
        self.labels = [
            {"transaction_id": tx, "is_fraud": fraud, "injected_group": motif}
            for tx, fraud, motif in [
                ("1", 1, "A"), ("2", True, "A"), ("3", 0, None),
                ("4", False, None), ("5", 1, "B"),
            ]
        ]

    def test_same_population_inclusive_threshold_and_decision_changes(self):
        inputs = deepcopy((self.rows, self.labels))
        metrics = evaluate(self.rows, self.labels[::-1])
        self.assertEqual((self.rows, self.labels), inputs)
        self.assertEqual(metrics["model"]["precision"], 1)
        self.assertEqual(metrics["model"]["recall"], 1 / 3)
        enriched = metrics["enriched"]
        self.assertEqual([enriched[k] for k in ("tp", "fp", "tn", "fn")], [2, 1, 1, 1])
        self.assertEqual(enriched["precision"], 2 / 3)
        self.assertEqual(enriched["f1"], 2 / 3)
        self.assertEqual(enriched["fpr"], 0.5)
        for key, tx in (("rescued", "2"), ("added_false_positives", "4"), ("missed", "5")):
            self.assertEqual(metrics["examples"][key][0]["transaction_id"], tx)
        self.assertIn("**1 sur 2** motifs", render_report(metrics))

    def test_ap_uses_tied_scores_together(self):
        for rows in (self.rows, self.rows[::-1]):
            result = evaluate(rows, self.labels)
            self.assertAlmostEqual(result["model"]["average_precision"], (1 + 1 + 3 / 5) / 3)
            self.assertAlmostEqual(result["enriched"]["average_precision"], (1 + 2 / 3 + 3 / 5) / 3)

    def test_partial_recovery_no_backfill_and_weak_signals(self):
        g = evaluate(self.rows, self.labels)["groups"]
        self.assertEqual(g["confirmed"], 1)
        self.assertEqual(g["false_positives"], 1)
        self.assertEqual(g["precision"], 0.5)
        self.assertEqual(g["coverage"], 0.5)
        self.assertEqual(g["fraud_coverage"], 1 / 3)
        self.assertEqual(g["details"][0]["purity"], 0.5)
        self.assertEqual(g["motifs"][0]["flagged"], 1)
        self.assertEqual(g["motifs"][0]["enriched_alerts"], 2)

    def test_flagged_payments_separate_injections_from_isolated_fraud(self):
        self.labels[3]["is_fraud"] = 1
        result = evaluate(self.rows, self.labels)
        groups = result["groups"]
        self.assertEqual(groups["injected_transactions"], 3)
        self.assertEqual(groups["flagged_injected"], 1)
        self.assertEqual(groups["injected_transaction_coverage"], 1 / 3)
        self.assertEqual(groups["fraud_coverage"], 2 / 4)
        self.assertIn("1 des 3 paiements", render_report(result))

    def test_report_order_and_timestamps_are_stable(self):
        for index in (0, 1, 4):
            self.rows[index].update(fraud_score=.1, combined_score=.2, alert=False)
        self.rows[4]["event_time"] = "2025-01-02T01:30:00+01:00"
        result = evaluate(self.rows, self.labels)
        self.assertEqual(result["start"], "2025-01-02T00:30:00+00:00")
        self.assertEqual(result["examples"]["missed"][0]["transaction_id"], "5")
        self.assertEqual(result, evaluate(self.rows[::-1], self.labels[::-1]))

    def test_distinct_groups_do_not_count_same_injection_twice(self):
        self.rows[0]["group_id"] = "device-1"
        self.labels[3]["is_fraud"] = 1  # Isolated fraud on an unrelated merchant.
        result = evaluate(self.rows, self.labels)["groups"]
        self.assertEqual(result["recovered"], 1)
        self.assertEqual(result["confirmed"], 2)
        self.assertEqual(result["false_positives"], 1)

    def test_absent_motif_annotations_and_variable_thresholds(self):
        for label in self.labels:
            del label["injected_group"]
        self.rows[1] = row("2", .3, .5, "device-7", threshold=.7)
        result = evaluate(self.rows, self.labels)
        self.assertIsNone(result["threshold"])
        self.assertEqual(result["enriched"]["tp"], 1)
        self.assertEqual(result["groups"]["precision"], 0.5)
        self.assertIsNone(result["groups"]["coverage"])
        self.assertIsNone(result["groups"]["flagged_injected"])
        self.assertIsNone(result["groups"]["injected_transaction_coverage"])
        self.assertIn("inconnue", render_report(result))

    def test_no_positive_or_flagged_group(self):
        result = evaluate([row("1", 0, 0)], [{"transaction_id": "1", "is_fraud": 0}])
        for key in ("average_precision", "precision", "recall", "f1"):
            self.assertIsNone(result["model"][key])
        self.assertIsNone(result["groups"]["precision"])
        self.assertIsNone(result["groups"]["fraud_coverage"])
        self.assertIn("n.d.", render_report(result))
        json.dumps(result, allow_nan=False)

    def test_bad_joins_raise(self):
        for rows, labels in [
            ([], []), (self.rows, self.labels[:-1]), (self.rows[:-1], self.labels),
            (self.rows + self.rows[:1], self.labels), (self.rows, self.labels * 2),
            (self.rows, [dict(self.labels[0], transaction_id="X"), *self.labels[1:]]),
        ]:
            with self.assertRaises(ValueError):
                evaluate(rows, labels)

    def test_bad_values_raise(self):
        for field, invalid in [
            ("is_fraud", "0"), ("is_fraud", 2), ("is_fraud", 0), ("injected_group", ""),
        ]:
            with self.assertRaises(ValueError):
                evaluate(self.rows, [{**self.labels[0], field: invalid}, *self.labels[1:]])
        for field, invalid in [
            ("fraud_score", True), ("threshold", -1), ("combined_score", float("nan")),
            ("graph_risk", 1.1), ("alert", False),
            ("customer_id", None), ("model_version", ""),
            ("event_time", "2025-01-01"), ("event_time", None), ("event_time", "impossible"),
        ]:
            with self.assertRaises(ValueError):
                evaluate([{**self.rows[0], field: invalid}, *self.rows[1:]], self.labels)
