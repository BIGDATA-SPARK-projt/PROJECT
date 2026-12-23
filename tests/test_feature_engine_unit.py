"""Hand-verified unit tests for the causal feature engine math."""

from __future__ import annotations

import math
from datetime import datetime, timezone

import pytest

from fraud_streaming.config import FeaturesConfig
from fraud_streaming.feature_engine import CustomerEvent, process_customer_events

BASE_TS_MS = int(datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)


def _pair(tx_id: str, offset_s: int, amount: float, m: str = "M1", d: str = "D1", c: str = "FR", ch: str = "CARD"):
    evt = CustomerEvent(
        ts_ms=BASE_TS_MS + offset_s * 1000,
        tx_id=tx_id,
        amount=amount,
        merchant_id=m,
        device_id=d,
        country=c,
        channel=ch,
    )
    meta = {
        "customer_id": "CUST-1",
        "currency": "EUR",
        "schema_version": "1.0",
        "source_topic": "transactions-raw",
        "source_partition": 0,
        "source_offset": offset_s,
        "ingested_at_utc": datetime.fromtimestamp((BASE_TS_MS + offset_s * 1000) / 1000.0, tz=timezone.utc),
        "label_field_stripped": False,
    }
    return (evt, meta)


def test_hand_calculated_windows_baseline_diversity_and_changes():
    cfg = FeaturesConfig(min_baseline_tx=3)
    events = [
        _pair("T1", 0, 100.0, m="M1", d="D1", c="FR", ch="CARD"),       # 10:00:00
        _pair("T2", 120, 200.0, m="M1", d="D1", c="FR", ch="CARD"),     # 10:02:00
        _pair("T3", 300, 300.0, m="M2", d="D2", c="ES", ch="ONLINE"),   # 10:05:00
        _pair("T4", 600, 600.0, m="M2", d="D1", c="FR", ch="CARD"),     # 10:10:00 -> T1 drops out of (t-10m, t]!
    ]
    rows, _state, counters = process_customer_events(state=None, incoming=events, feat_cfg=cfg, track_out_of_order=False)
    assert counters["emitted"] == 4
    by_id = {r["transaction_id"]: r for r in rows}

    # T1: cold start, first tx
    r1 = by_id["T1"]
    assert r1["tx_count_10m"] == 1
    assert r1["tx_amount_sum_10m"] == pytest.approx(100.0)
    assert r1["tx_amount_std_10m"] == pytest.approx(0.0)
    assert r1["tx_velocity_per_min_10m"] == pytest.approx(0.1)
    assert r1["seconds_since_prev_tx"] is None
    assert r1["has_baseline"] is False
    assert r1["is_cold_start"] is True
    assert r1["hist_amount_mean"] is None
    assert r1["is_new_merchant"] == 1
    assert r1["merchant_changed"] == 0

    # T2: prior = {100}
    r2 = by_id["T2"]
    assert r2["tx_count_10m"] == 2
    assert r2["tx_amount_sum_10m"] == pytest.approx(300.0)
    assert r2["tx_amount_mean_10m"] == pytest.approx(150.0)
    assert r2["tx_amount_std_10m"] == pytest.approx(50.0)
    assert r2["tx_amount_cv_10m"] == pytest.approx(50.0 / 150.0)
    assert r2["seconds_since_prev_tx"] == pytest.approx(120.0)
    assert r2["hist_tx_count"] == 1
    assert r2["hist_amount_mean"] == pytest.approx(100.0)
    assert r2["amount_ratio_baseline"] == pytest.approx(2.0)
    assert r2["amount_diff_baseline"] == pytest.approx(100.0)
    assert r2["is_new_merchant"] == 0
    assert r2["merchant_changed"] == 0

    # T3: prior = {100, 200}, mean=150, pop_std=50
    r3 = by_id["T3"]
    assert r3["tx_count_10m"] == 3
    assert r3["hist_tx_count"] == 2
    assert r3["hist_amount_mean"] == pytest.approx(150.0)
    assert r3["hist_amount_std"] == pytest.approx(50.0)
    assert r3["amount_zscore_baseline"] == pytest.approx((300.0 - 150.0) / 50.0)
    assert r3["amount_ratio_baseline"] == pytest.approx(2.0)
    assert r3["amount_ratio_10m_prev"] == pytest.approx(300.0 / 150.0)
    assert r3["is_cold_start"] is True
    assert r3["merchant_changed"] == 1
    assert r3["device_changed"] == 1
    assert r3["country_changed"] == 1
    assert r3["channel_changed"] == 1
    assert r3["is_new_merchant"] == 1
    assert r3["is_new_device"] == 1
    assert r3["distinct_merchants_10m"] == 2
    assert r3["distinct_devices_10m"] == 2
    assert r3["merchant_switches_10m"] == 1
    assert r3["merchant_diversity_ratio_10m"] == pytest.approx(2.0 / 3.0)

    # T4: at 10:10:00, half-open (10:00:00, 10:10:00] => {T2(200), T3(300), T4(600)}
    # Historical baseline strictly < T4 => {100, 200, 300}: mean=200, pop_std=sqrt(20000/3)
    r4 = by_id["T4"]
    assert r4["tx_count_10m"] == 3
    assert r4["tx_count_1h"] == 4
    assert r4["tx_amount_sum_10m"] == pytest.approx(1100.0)
    assert r4["tx_amount_min_10m"] == pytest.approx(200.0)
    assert r4["tx_amount_max_10m"] == pytest.approx(600.0)
    assert r4["tx_amount_range_10m"] == pytest.approx(400.0)
    assert r4["is_cold_start"] is False
    assert r4["hist_tx_count"] == 3
    assert r4["hist_amount_mean"] == pytest.approx(200.0)
    expected_std = math.sqrt((100**2 + 0**2 + 100**2) / 3.0)
    assert r4["hist_amount_std"] == pytest.approx(expected_std)
    assert r4["amount_zscore_baseline"] == pytest.approx((600.0 - 200.0) / expected_std)
    assert r4["is_new_merchant"] == 0
    assert r4["is_new_device"] == 0  # D1 seen at T1!
    assert r4["device_changed"] == 1  # prev T3 was D2!
    assert r4["device_switches_10m"] == 2  # D1->D2->D1


def test_duplicate_tx_id_dropped_across_batches():
    cfg = FeaturesConfig()
    rows1, st1, c1 = process_customer_events(state=None, incoming=[_pair("TX-A", 0, 50.0)], feat_cfg=cfg)
    assert c1["emitted"] == 1 and len(rows1) == 1

    rows2, _st2, c2 = process_customer_events(
        state=st1,
        incoming=[_pair("TX-A", 0, 50.0), _pair("TX-B", 60, 75.0)],
        feat_cfg=cfg,
    )
    assert c2["duplicates_dropped"] == 1
    assert c2["emitted"] == 1
    assert [r["transaction_id"] for r in rows2] == ["TX-B"]


def test_simultaneous_timestamps_deterministic_tie_break():
    cfg = FeaturesConfig()
    evts = [_pair("TX-B", 10, 200.0), _pair("TX-A", 10, 50.0)]
    r_order1, _, _ = process_customer_events(state=None, incoming=evts, feat_cfg=cfg, track_out_of_order=False)
    r_order2, _, _ = process_customer_events(state=None, incoming=list(reversed(evts)), feat_cfg=cfg, track_out_of_order=False)
    assert r_order1[0]["transaction_id"] == "TX-A"
    assert r_order1[1]["transaction_id"] == "TX-B"
    assert r_order1[0]["tx_count_10m"] == 1
    assert r_order1[1]["tx_count_10m"] == 2
    assert r_order1[1]["seconds_since_prev_tx"] == pytest.approx(0.0)
    assert r_order1[1]["amount_ratio_baseline"] == r_order2[1]["amount_ratio_baseline"]


def test_state_overflow_folds_oldest_events_into_welford_baseline():
    cfg = FeaturesConfig(max_retained_events_per_customer=5)
    evts = [_pair(f"T-{i:02d}", i * 10, float(10 + i)) for i in range(12)]
    rows, st, _ = process_customer_events(state=None, incoming=evts, feat_cfg=cfg, track_out_of_order=False)
    assert st.overflow_folded is True
    assert len(st.retained_events) == 5
    assert st.base_count == 7
    assert rows[-1]["hist_tx_count"] == 11
    # Mean of 10..20 inclusive = 15.0
    assert rows[-1]["hist_amount_mean"] == pytest.approx(15.0)
    # Round-trip JSON state preserves everything cleanly
    restored = type(st).from_json_bytes(st.to_json_bytes())
    assert restored.base_count == 7
    assert restored.base_mean == pytest.approx(st.base_mean)
    assert len(restored.retained_events) == 5
