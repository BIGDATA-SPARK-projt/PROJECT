"""Test proving 100% parity between batch feature job and streaming feature job."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from fraud_streaming.config import load_config
from fraud_streaming.feature_catalog import parity_feature_names
from fraud_streaming.jobs.streaming_job import start_features_query
from fraud_streaming.stateful_processor import compute_batch_features
from fraud_streaming.synthetic_generator import generate_transactions, write_jsonl_batches
from fraud_streaming.validator import validate_raw_stream


@pytest.mark.spark
def test_batch_and_online_streaming_features_match_exactly(spark, tmp_path: Path):
    inp = tmp_path / "input"
    start_dt = datetime(2026, 12, 23, 8, 0, 0, tzinfo=timezone.utc)
    # No late drops & no invalid rows so exact same event set enters both paths
    payloads = generate_transactions(
        num_transactions=120,
        num_customers=8,
        start_time_utc=start_dt,
        step_seconds_range=(5, 25),
        fraud_rate=0.1,
        late_rate=0.0,
        duplicate_rate=0.05,
        invalid_rate=0.0,
        include_label_probe=True,
        seed=2026,
    )
    write_jsonl_batches(payloads, inp, batch_size=40, prefix="parity")

    cfg = load_config(Path(__file__).resolve().parents[1] / "configs" / "streaming.local.yaml", apply_env=False)
    cfg.sinks.storage_base_uri = f"file://{tmp_path / 'lake'}"
    cfg.sinks.checkpoint_base_uri = f"file://{tmp_path / 'ckpt'}"
    cfg.sinks.enable_kafka = False
    cfg.sinks.enable_parquet = True
    cfg.streaming.watermark_delay = "5 minutes"
    cfg.streaming.trigger_interval = "available_now"
    cfg.source.file_json.max_files_per_trigger = 1
    cfg.metrics.enabled = False

    # Online Structured Streaming execution
    q = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name="test_parity")
    q.awaitTermination()
    stream_rows = {
        r.transaction_id: r.asDict()
        for r in spark.read.parquet(cfg.sinks.zone_uri("features")).collect()
    }

    # Offline Batch execution via SAME engine
    from pyspark.sql import functions as F
    raw_text = spark.read.text(f"file://{inp}")
    raw_env = raw_text.select(
        F.lit(None).cast("string").alias("raw_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.lit("file_json").alias("source_topic"),
        F.lit(None).cast("int").alias("source_partition"),
        F.lit(None).cast("bigint").alias("source_offset"),
        F.current_timestamp().alias("kafka_timestamp"),
    )
    valid_df, _ = validate_raw_stream(raw_env, cfg.validation, ["1.0"], "1.0")
    batch_rows = {
        r.transaction_id: r.asDict()
        for r in compute_batch_features(valid_df, cfg).collect()
    }

    assert set(stream_rows.keys()) == set(batch_rows.keys())
    assert len(stream_rows) > 100

    check_cols = parity_feature_names()
    for tx_id, sr in stream_rows.items():
        br = batch_rows[tx_id]
        for col in check_cols:
            sv, bv = sr[col], br[col]
            if isinstance(sv, float) and isinstance(bv, float):
                assert sv == pytest.approx(bv, rel=1e-9, abs=1e-9), f"Mismatch {tx_id}.{col}: {sv} != {bv}"
            else:
                assert sv == bv, f"Mismatch {tx_id}.{col}: {sv!r} != {bv!r}"
