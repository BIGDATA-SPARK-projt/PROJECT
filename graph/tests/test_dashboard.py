"""Exercise the standalone document as an HTML parser sees it."""

import json
import unittest
from html.parser import HTMLParser

from fraud_graph.dashboard import render_dashboard


class Page(HTMLParser):
    def __init__(self, rows):
        super().__init__()
        self.reading_data = False
        self.scripts = []
        self.feed(render_dashboard(rows))
        self.close()

    def handle_starttag(self, tag, attrs):
        if tag == "script":
            self.scripts.append(dict(attrs))
            self.reading_data = self.scripts[-1].get("id") == "data"

    def handle_endtag(self, tag):
        if tag == "script":
            self.reading_data = False

    def handle_data(self, data):
        if self.reading_data:
            self.data = json.loads(data)


def payment(txid, clock, *, kind=None, device="D1", merchant="M1", minutes=60):
    return {
        "transaction_id": txid, "event_time": f"2025-01-02T{clock}Z",
        "customer_id": "C-" + txid, "merchant_id": merchant, "device_id": device,
        "amount": 100, "currency": "MAD", "combined_score": .72, "alert": True,
        "group_type": kind, "group_id": f"{kind}-1" if kind else None,
        "model_version": "demo", "feature_version": "v1", "lookback_minutes": minutes,
        "threshold": .65, "fraud_score": .01, "graph_risk": .72, "reasons": ["Partage"],
        "device_customers": 3, "merchant_customers": 3, "pair_customers": 3,
    }


class DashboardTest(unittest.TestCase):
    def test_excludes_labels_and_escapes_html_without_changing_ids(self):
        hostile = '</ScRiPt><script>alert("é")</script>'
        row = payment(hostile, "11:30:00", kind="device")
        row.update(is_fraud=True, injected_group="A", reasons=[hostile])
        page = Page([row])
        self.assertEqual(page.scripts, [{"type": "application/json", "id": "data"}, {}])
        event, = page.data["events"]
        self.assertEqual(event["transaction_id"], hostile)
        self.assertEqual(event["reasons"], [hostile])
        self.assertNotIn("is_fraud", event)
        self.assertNotIn("injected_group", event)

    def test_strict_time_order_start_inclusive_and_matching_hub_only(self):
        rows = [
            payment("flagged", "10:00:00.000001", kind="merchant", minutes=5),
            payment("tie", "10:00:00.000001"),
            payment("after", "10:00:00.000002"),
            payment("old", "09:55:00.000000"),
            payment("same-device-only", "09:59:00", merchant="M2"),
            payment("before", "10:00:00.000000", device="D2"),
            payment("start", "09:55:00.000001"),
        ]
        data = Page(rows).data
        self.assertEqual(data["total"], 7)
        self.assertEqual([e["transaction_id"] for e in data["events"]], ["start", "before", "flagged"])
        self.assertEqual(data["events"][0]["event_time"], data["events"][-1]["start"])
        self.assertNotIn("reasons", data["events"][0])

    def test_preserves_context_across_several_windows_and_types(self):
        rows = [
            payment("initial", "08:10:00"),
            payment("relevant", "08:20:00", merchant="M2"),
            payment("short", "08:30:00", kind="device", minutes=2),
            payment("long", "09:20:00", kind="device"),
            payment("merchant", "11:00:00", kind="merchant"),
            payment("other", "10:15:00", device="D3"),
        ]
        events = Page(rows).data["events"]
        self.assertEqual([e["transaction_id"] for e in events],
                         ["relevant", "short", "long", "other", "merchant"])

    def test_no_signal_no_transactions_embedded(self):
        self.assertEqual(Page([]).data, {"total": 0, "events": []})
        self.assertEqual(Page([payment("T1", "09:00:00")]).data, {"total": 1, "events": []})

    def test_rejects_ambiguous_local_time(self):
        row = payment("T1", "09:00:00", kind="device")
        row["event_time"] = "2025-01-02T09:00:00"
        with self.assertRaisesRegex(ValueError, "event_time"):
            render_dashboard([row])
