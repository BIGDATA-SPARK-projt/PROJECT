import unittest
from collections import Counter
from datetime import datetime

from fraud_graph import scenario


class ScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows, cls.scores, cls.labels = scenario.generate()

    def test_replay_and_strict_chronological_split(self):
        self.assertEqual(scenario.generate(), (self.rows, self.scores, self.labels))
        history = list(scenario._history())
        self.assertEqual(len(history), 1440)
        self.assertEqual(sum(y for _, y in history), 116)
        self.assertLess(max(x["event_time"] for x, _ in history), self.rows[0]["event_time"])
        times = [datetime.fromisoformat(row["event_time"]) for row in self.rows]
        self.assertEqual(times, sorted(set(times)))
        self.assertTrue(all(t.utcoffset().total_seconds() == 0 for t in times))

    def test_join_keys_and_label_separation(self):
        self.assertEqual(len({row["transaction_id"] for row in self.rows}), 320)
        for row, score, label in zip(self.rows, self.scores, self.labels, strict=True):
            self.assertEqual(label["transaction_id"], row["transaction_id"])
            for key in ("transaction_id", "event_time", "customer_id"):
                self.assertEqual(row[key], score[key])
            for obj in (row, score, score["window_features"]):
                self.assertTrue({"label", "is_fraud", "fraud_label", "injected_group"}.isdisjoint(obj))
            self.assertTrue(0 <= score["fraud_score"] <= 1)

    def test_model_ignores_identifiers_and_labels(self):
        row = self.rows[0]
        changed = dict(row, customer_id="C-999", merchant_id="M-999", device_id="D-999",
                       transaction_id="TX-X", is_fraud=1, injected_group="A")
        self.assertEqual(scenario._features(row), scenario._features(changed))
        self.assertNotEqual(scenario._features(row), scenario._features(dict(row, amount=10)))

    def test_controlled_cases(self):
        groups = Counter(label["injected_group"] for label in self.labels if label["injected_group"])
        self.assertEqual(groups, {"A": 6, "B": 5, "C": 6, "D": 4})
        self.assertEqual(sum(label["is_fraud"] for label in self.labels), 28)
        for row, score, label in zip(self.rows, self.scores, self.labels, strict=True):
            if label["injected_group"] in ("A", "B"):
                self.assertLess(score["fraud_score"], 0.65)
            if row["device_id"] == "D-216":
                self.assertEqual(label["is_fraud"], 0)
