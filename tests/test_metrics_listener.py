"""Tests for StreamingQueryListener metrics JSONL and percentile calculations."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from fraud_streaming.config import load_config
from fraud_streaming.jobs.streaming_job import start_curated_and_dlq_query, start_features_query
from fraud_streaming.metrics import FraudStreamingMetricsListener, compute_percentiles


def test_compute_percentiles():
    assert compute_percentiles([])["p50"] is None
    res = compute_percentiles([10, 20, 30, 40, 50, 60, 70, 80, 90, 100])
    assert res["count"] == 10
    assert res["p50"] == pytest.approx(55.0)
    assert res["p95"] == pytest.approx(95.5)
    assert res["min"] == 10.0
    assert res["max"] == 100.0


@pytest.mark.spark
def test_listener_and_curated_dlq_emit_jsonl_metrics(spark, tmp_path: Path):
    inp = tmp_path / "input_m"
    inp.mkdir()
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    (inp / "m0.jsonl").write_text(
        "\n".join([
            json.dumps({
                "transaction_id": "M-OK-1",
                "event_time": now_iso,
                "customer_id": "C-1",
                "merchant_id": "M-1",
                "device_id": "D-1",
                "amount": 55.0,
                "currency": "EUR",
                "country": "FR",
                "channel": "CARD",
                "schema_version": "1.0",
                "is_fraud": 1,
            }),
            "{corrupt_payload",
        ]) + "\n",
        encoding="utf-8",
    )

    cfg = load_config(Path(__file__).resolve().parents[1] / "configs" / "streaming.local.yaml", apply_env=False)
    cfg.sinks.storage_base_uri = f"file://{tmp_path / 'lake'}"
    cfg.sinks.checkpoint_base_uri = f"file://{tmp_path / 'ckpt'}"
    cfg.sinks.enable_kafka = False
    cfg.sinks.enable_parquet = True
    cfg.streaming.trigger_interval = "available_now"
    cfg.metrics.enabled = True
    cfg.metrics.output_dir = str(tmp_path / "metrics")

    mfile = Path(cfg.metrics.output_dir) / cfg.metrics.jsonl_filename
    listener = FraudStreamingMetricsListener(mfile)
    spark.streams.addListener(listener)
    try:
        q_cur = start_curated_and_dlq_query(spark, cfg, input_path_override=f"file://{inp}", query_name="test_m_cur")
        q_cur.awaitTermination()
        q_feat = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name="test_m_feat")
        q_feat.awaitTermination()
    finally:
        spark.streams.removeListener(listener)

    assert mfile.exists()
    events = [json.loads(line) for line in mfile.read_text(encoding="utf-8").splitlines() if line.strip()]
    types = {e["event_type"] for e in events}
    assert {"query_started", "query_progress", "query_terminated"} <= types

    vfile = Path(cfg.metrics.output_dir) / cfg.metrics.validation_filename
    vevents = [json.loads(line) for line in vfile.read_text(encoding="utf-8").splitlines() if line.strip()]
    val_batch = [e for e in vevents if e["event_type"] == "validation_batch"][0]
    assert val_batch["valid_count"] == 1
    assert val_batch["invalid_count"] == 1
    assert val_batch["label_field_stripped_count"] == 1

    # Confirm DLQ & curated zones persisted cleanly with NO is_fraud
    assert "is_fraud" not in spark.read.parquet(cfg.sinks.zone_uri("curated")).columns
    assert spark.read.parquet(cfg.sinks.zone_uri("invalid")).count() == 1
