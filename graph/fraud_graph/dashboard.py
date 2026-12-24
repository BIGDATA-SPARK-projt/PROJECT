"""Build an offline investigation view without exporting labels or unrelated rows."""

import json
from datetime import datetime, timedelta, timezone
from itertools import groupby
from operator import itemgetter
from pathlib import Path


def _context(events: list[dict]) -> list[dict]:
    """Keep triggers and payments inside at least one matching lookback window."""
    events.sort(key=itemgetter("event_time", "transaction_id"))
    earliest = {}
    visible = []
    # Scan backwards. Add windows *after* processing all ties, so concurrent
    # payments cannot serve as evidence for each other.
    for stamp, same_time in groupby(reversed(events), key=itemgetter("event_time")):
        batch = list(same_time)
        for event in batch:
            hubs = (("device", event["device_id"]), ("merchant", event["merchant_id"]))
            if "group_id" in event or any(key in earliest and earliest[key] <= stamp for key in hubs):
                visible.append(event)
        for event in batch:
            if "group_id" in event:
                kind = event["group_type"]
                key = (kind, event[f"{kind}_id"])
                earliest[key] = min(earliest.get(key, stamp), event["start"])
    visible.reverse()
    return visible


def _view_data(rows: list[dict]) -> dict:
    hubs = {
        (row["group_type"], row[f"{row['group_type']}_id"])
        for row in rows if row.get("group_id") is not None
    }
    events = []
    for row in rows:
        if not any((kind, row[f"{kind}_id"]) in hubs for kind in ("device", "merchant")):
            continue
        event = {key: row[key] for key in (
            "transaction_id", "customer_id", "merchant_id", "device_id", "amount",
            "currency", "alert", "combined_score",
        )}
        # Fixed-width timestamps preserve sub-millisecond ordering in the browser.
        when = datetime.fromisoformat(row["event_time"])
        if when.tzinfo is None:
            raise ValueError("event_time doit indiquer le fuseau horaire.")
        when = when.astimezone(timezone.utc)
        event["event_time"] = when.isoformat(timespec="microseconds")
        if row.get("group_id") is not None:
            event.update({key: row[key] for key in (
                "group_id", "group_type", "model_version", "fraud_score", "graph_risk",
                "threshold", "reasons", "device_customers", "merchant_customers", "pair_customers",
            )})
            minutes = row.get("lookback_minutes", 60)
            event["minutes"] = minutes
            event["start"] = (when - timedelta(minutes=minutes)).isoformat(timespec="microseconds")
        events.append(event)
    return {"total": len(rows), "events": _context(events)}


def render_dashboard(rows: list[dict]) -> str:
    """Return a standalone HTML page for a complete batch of enriched transactions."""
    data = json.dumps(_view_data(rows), ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    # Even inside a non-executable JSON script, HTML parsers recognize </script>.
    template = Path(__file__).with_suffix(".html").read_text(encoding="utf-8")
    return template.replace("__EVENT_DATA__", data.replace("<", r"\u003c"))
