"""Adversarial anti-future-leakage tests.

Proves that future extreme transactions (huge amount spikes, new merchants/devices/countries)
NEVER contaminate any earlier transaction's rolling windows, baseline, or diversity signals —
including when an out-of-order transaction arrives AFTER future transactions in streaming state.
"""

from __future__ import annotations

from datetime import datetime, timezone

from fraud_streaming.config import FeaturesConfig
from fraud_streaming.feature_catalog import parity_feature_names
from fraud_streaming.feature_engine import CustomerEvent, process_customer_events

BASE_TS_MS = int(datetime(2026, 12, 23, 12, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)


def _evt(tx_id: str, offset_s: int, amount: float, m: str, d: str, c: str):
    e = CustomerEvent(BASE_TS_MS + offset_s * 1000, tx_id, amount, m, d, c, "CARD")
    meta = {
        "customer_id": "CUST-LEAK",
        "currency": "EUR",
        "schema_version": "1.0",
        "source_topic": "transactions-raw",
        "source_partition": 0,
        "source_offset": 0,
        "ingested_at_utc": datetime.fromtimestamp(e.ts_ms / 1000.0, tz=timezone.utc),
        "label_field_stripped": False,
    }
    return (e, meta)


def test_future_transactions_never_change_past_features():
    cfg = FeaturesConfig()
    early = [
        _evt("E1", 0, 50.0, "M1", "D1", "FR"),
        _evt("E2", 60, 55.0, "M1", "D1", "FR"),
        _evt("E3", 120, 48.0, "M2", "D1", "FR"),
    ]
    extreme_future = [
        _evt("F1", 121, 999_999.0, "M-EVIL-1", "D-EVIL-1", "XX"),
        _evt("F2", 122, 888_888.0, "M-EVIL-2", "D-EVIL-2", "YY"),
        _evt("F3", 123, 777_777.0, "M-EVIL-3", "D-EVIL-3", "ZZ"),
    ]

    r_only_early, _, _ = process_customer_events(state=None, incoming=early, feat_cfg=cfg, track_out_of_order=False)
    r_with_future, _, _ = process_customer_events(
        state=None,
        incoming=early + extreme_future,
        feat_cfg=cfg,
        track_out_of_order=False,
    )

    cols = [c for c in parity_feature_names() if c not in {"source_offset"}]
    for orig, with_fut in zip(r_only_early, r_with_future[:3]):
        for col in cols:
            assert orig[col] == with_fut[col], f"Future leakage detected on {orig['transaction_id']}.{col}!"


def test_late_arriving_event_does_not_see_already_buffered_future_events():
    cfg = FeaturesConfig()
    # Batch 1: E1 (t=0) and future F1 (t=180s) arrive FIRST
    b1 = [
        _evt("E1", 0, 40.0, "M1", "D1", "FR"),
        _evt("F1", 180, 50_000.0, "M-FUTURE", "D-FUTURE", "US"),
    ]
    _, st1, _ = process_customer_events(state=None, incoming=b1, feat_cfg=cfg, track_out_of_order=True)

    # Batch 2: Late event L1 (t=60s) arrives AFTER F1!
    late_rows, _, _ = process_customer_events(
        state=st1,
        incoming=[_evt("L1", 60, 45.0, "M2", "D2", "ES")],
        feat_cfg=cfg,
        track_out_of_order=True,
    )
    l1 = late_rows[0]
    assert l1["is_out_of_order"] is True
    assert l1["is_late_event"] is True
    assert l1["lateness_seconds"] == 120.0
    # Strictly sees only E1 (40.0), NEVER F1 (50_000.0)!
    assert l1["hist_tx_count"] == 1
    assert l1["hist_amount_mean"] == 40.0
    assert l1["tx_count_10m"] == 2
    assert l1["tx_amount_max_10m"] == 45.0
    assert l1["distinct_merchants_10m"] == 2
    assert l1["distinct_devices_10m"] == 2
    assert l1["distinct_countries_10m"] == 2
