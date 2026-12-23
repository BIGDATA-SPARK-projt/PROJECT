"""Real Spark Structured Streaming tests for 10m windows, oracle parity, and watermarked late events."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from fraud_streaming.config import load_config
from fraud_streaming.jobs.streaming_job import start_features_query
from fraud_streaming.schemas import RAW_ENVELOPE_SCHEMA
from fraud_streaming.validator import validate_raw_stream
from fraud_streaming.window_aggregations import build_native_sliding_window_10m


def _tx(tid: str, dt: datetime, cid: str, amount: float, m: str = "M1", d: str = "D1", c: str = "FR") -> str:
    return json.dumps({
        "transaction_id": tid,
        "event_time": dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "customer_id": cid,
        "merchant_id": m,
        "device_id": d,
        "amount": amount,
        "currency": "EUR",
        "country": c,
        "channel": "CARD",
        "schema_version": "1.0",
        "is_fraud": 0,
    })


def _cfg_for(tmp_path: Path, watermark: str = "2 minutes"):
    cfg = load_config(Path(__file__).resolve().parents[1] / "configs" / "streaming.local.yaml", apply_env=False)
    cfg.sinks.storage_base_uri = f"file://{tmp_path / 'lake'}"
    cfg.sinks.checkpoint_base_uri = f"file://{tmp_path / 'ckpt'}"
    cfg.sinks.enable_kafka = False
    cfg.sinks.enable_parquet = True
    cfg.streaming.watermark_delay = watermark
    cfg.streaming.trigger_interval = "available_now"
    cfg.source.file_json.max_files_per_trigger = 1
    cfg.metrics.enabled = True
    cfg.metrics.output_dir = str(tmp_path / "metrics")
    cfg.metrics.enable_query_listener = False
    return cfg


@pytest.mark.spark
def test_streaming_10m_aggregates_match_native_spark_window_oracle(spark, tmp_path: Path):
    inp = tmp_path / "input"
    inp.mkdir()
    t0 = datetime(2026, 12, 23, 9, 0, 0, tzinfo=timezone.utc)
    # 4 events for C-1 spanning 09:00..09:09 -> all inside [09:00, 09:10) native window
    lines = [
        _tx("W1", t0 + timedelta(minutes=0), "C-1", 10.0, m="M1", d="D1"),
        _tx("W2", t0 + timedelta(minutes=3), "C-1", 20.0, m="M2", d="D1"),
        _tx("W3", t0 + timedelta(minutes=6), "C-1", 40.0, m="M2", d="D2"),
        _tx("W4", t0 + timedelta(minutes=9), "C-1", 50.0, m="M3", d="D2"),
    ]
    (inp / "b0.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

    cfg = _cfg_for(tmp_path, watermark="2 minutes")
    q = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name="test_oracle")
    q.awaitTermination()

    feat_df = spark.read.parquet(cfg.sinks.zone_uri("features"))
    assert "is_fraud" not in feat_df.columns
    w4 = feat_df.filter("transaction_id = 'W4'").collect()[0]

    # Compare against Spark native JVM sliding-window oracle for [09:00, 09:10)
    raw_rows = [(None, line, "test", 0, idx, t0.replace(tzinfo=None)) for idx, line in enumerate(lines)]
    raw_df = spark.createDataFrame(raw_rows, schema=RAW_ENVELOPE_SCHEMA)
    valid_df, _ = validate_raw_stream(raw_df, cfg.validation, ["1.0"], "1.0")
    oracle_df = build_native_sliding_window_10m(
        valid_df,
        window_duration="10 minutes",
        slide_duration="1 minute",
        is_streaming=False,
    )
    oracle_rows = [
        r for r in oracle_df.collect()
        if r.window_start_utc == t0.replace(tzinfo=None)
        and r.window_end_utc == (t0 + timedelta(minutes=10)).replace(tzinfo=None)
    ]
    assert len(oracle_rows) == 1
    ora = oracle_rows[0]

    assert w4.tx_count_10m == ora.tx_count_10m == 4
    assert w4.tx_amount_sum_10m == pytest.approx(ora.tx_amount_sum_10m)
    assert w4.tx_amount_mean_10m == pytest.approx(ora.tx_amount_mean_10m)
    assert w4.tx_amount_max_10m == pytest.approx(ora.tx_amount_max_10m)
    assert w4.tx_amount_min_10m == pytest.approx(ora.tx_amount_min_10m)
    assert w4.tx_amount_range_10m == pytest.approx(ora.tx_amount_range_10m)
    assert w4.tx_amount_std_10m == pytest.approx(ora.tx_amount_std_10m)
    assert w4.tx_velocity_per_min_10m == pytest.approx(ora.tx_velocity_per_min_10m)
    assert w4.distinct_merchants_10m == 3
    assert w4.distinct_devices_10m == 2


@pytest.mark.spark
def test_watermark_accepts_in_window_late_and_drops_too_late(spark, tmp_path: Path):
    inp = tmp_path / "input_wm"
    inp.mkdir()
    t0 = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)

    # Batch 0 advances frontier to 10:10:00Z -> after batch 0, watermark with 2m delay = 10:08:00Z
    import os, time
    b0_p = inp / "b0.jsonl"
    b1_p = inp / "b1.jsonl"
    b0_p.write_text(
        "\n".join([
            _tx("ON-1", t0, "C-1", 50.0),
            _tx("ON-2", t0 + timedelta(minutes=10), "C-1", 60.0),
        ]) + "\n",
        encoding="utf-8",
    )
    # Batch 1 sends:
    # - LATE-OK at 10:09:00Z (>= 10:08:00Z watermark -> ACCEPTED & flagged late/out-of-order!)
    # - LATE-DROP at 10:05:00Z (< 10:08:00Z watermark -> DROPPED by watermark policy!)
    # - ON-3 at 10:11:00Z (on-time frontier)
    b1_p.write_text(
        "\n".join([
            _tx("LATE-OK", t0 + timedelta(minutes=9), "C-1", 70.0),
            _tx("LATE-DROP", t0 + timedelta(minutes=5), "C-1", 999.0),
            _tx("ON-3", t0 + timedelta(minutes=11), "C-1", 80.0),
        ]) + "\n",
        encoding="utf-8",
    )
    now_ts = time.time() - 5.0
    os.utime(b0_p, (now_ts, now_ts))
    os.utime(b1_p, (now_ts + 2.0, now_ts + 2.0))

    cfg = _cfg_for(tmp_path, watermark="2 minutes")
    q = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name="test_wm_policy")
    q.awaitTermination()

    rows = {r.transaction_id: r for r in spark.read.parquet(cfg.sinks.zone_uri("features")).collect()}
    assert "ON-1" in rows and "ON-2" in rows and "ON-3" in rows
    assert "LATE-OK" in rows
    assert "LATE-DROP" not in rows

    late_ok = rows["LATE-OK"]
    assert late_ok.is_out_of_order is True
    assert late_ok.is_late_event is True
    assert late_ok.lateness_seconds == pytest.approx(60.0)
    # Causal check: at 10:09, LATE-OK must NOT include ON-2 (10:10)!
    assert late_ok.tx_count_10m == 2  # ON-1 (10:00) + LATE-OK (10:09)
    assert late_ok.tx_amount_sum_10m == pytest.approx(120.0)
    assert late_ok.watermark_utc is not None
