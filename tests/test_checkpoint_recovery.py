"""Real Spark checkpoint restart & state continuity recovery test."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from fraud_streaming.config import load_config
from fraud_streaming.jobs.streaming_job import start_features_query


def _tx(tid: str, dt: datetime, cid: str, amount: float, m: str = "M1", d: str = "D1") -> str:
    return json.dumps({
        "transaction_id": tid,
        "event_time": dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "customer_id": cid,
        "merchant_id": m,
        "device_id": d,
        "amount": amount,
        "currency": "EUR",
        "country": "FR",
        "channel": "CARD",
        "schema_version": "1.0",
    })


@pytest.mark.spark
@pytest.mark.slow
def test_checkpoint_restart_resumes_state_without_loss_or_duplicates(spark, tmp_path: Path):
    inp = tmp_path / "input_ckpt"
    inp.mkdir()
    t0 = datetime(2026, 12, 23, 11, 0, 0, tzinfo=timezone.utc)

    # Phase 1: 3 events for CUST-R1 (amounts 100, 100, 100)
    (inp / "phase1.jsonl").write_text(
        "\n".join([
            _tx("R1", t0 + timedelta(minutes=0), "CUST-R1", 100.0, m="M1", d="D1"),
            _tx("R2", t0 + timedelta(minutes=1), "CUST-R1", 100.0, m="M1", d="D1"),
            _tx("R3", t0 + timedelta(minutes=2), "CUST-R1", 100.0, m="M1", d="D1"),
        ]) + "\n",
        encoding="utf-8",
    )

    cfg = load_config(Path(__file__).resolve().parents[1] / "configs" / "streaming.local.yaml", apply_env=False)
    cfg.sinks.storage_base_uri = f"file://{tmp_path / 'lake'}"
    cfg.sinks.checkpoint_base_uri = f"file://{tmp_path / 'ckpt'}"
    cfg.sinks.enable_kafka = False
    cfg.sinks.enable_parquet = True
    cfg.streaming.watermark_delay = "2 minutes"
    cfg.streaming.trigger_interval = "available_now"
    cfg.metrics.enabled = False

    q1 = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name="ckpt_recovery_test")
    q1.awaitTermination()
    assert not q1.isActive

    phase1_df = spark.read.parquet(cfg.sinks.zone_uri("features"))
    assert phase1_df.count() == 3

    # Phase 2: stop/restart simulation -> replay R1, R2 duplicates + add R4 (spike 500.0, new merchant M9 & device D9)
    (inp / "phase2.jsonl").write_text(
        "\n".join([
            _tx("R1", t0 + timedelta(minutes=0), "CUST-R1", 100.0, m="M1", d="D1"),
            _tx("R2", t0 + timedelta(minutes=1), "CUST-R1", 100.0, m="M1", d="D1"),
            _tx("R4", t0 + timedelta(minutes=3), "CUST-R1", 500.0, m="M9", d="D9"),
        ]) + "\n",
        encoding="utf-8",
    )

    q2 = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name="ckpt_recovery_test")
    q2.awaitTermination()

    final_df = spark.read.parquet(cfg.sinks.zone_uri("features"))
    all_rows = final_df.collect()
    assert len(all_rows) == 4  # R1, R2, R3, R4 — ZERO duplicates!

    r4 = [r for r in all_rows if r.transaction_id == "R4"][0]
    # Prove customer state persisted across restart!
    assert r4.hist_tx_count == 3
    assert r4.is_cold_start is False
    assert r4.hist_amount_mean == pytest.approx(100.0)
    assert r4.amount_ratio_baseline == pytest.approx(5.0)
    assert r4.tx_count_10m == 4
    assert r4.tx_amount_sum_10m == pytest.approx(800.0)
    assert r4.merchant_changed == 1
    assert r4.device_changed == 1
    assert r4.is_new_merchant == 1
    assert r4.is_new_device == 1
    assert r4.distinct_merchants_10m == 2
