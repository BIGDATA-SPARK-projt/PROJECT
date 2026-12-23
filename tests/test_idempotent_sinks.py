"""Tests for idempotent Parquet writes (replay safety) and compaction utility."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import Row

from fraud_streaming.compaction import compact_parquet_zone
from fraud_streaming.sinks import write_parquet_idempotent


@pytest.mark.spark
def test_idempotent_parquet_double_commit_does_not_duplicate(spark, tmp_path: Path):
    zone_uri = f"file://{tmp_path / 'features_zone'}"
    rows = [
        Row(transaction_id="T1", customer_id="C1", amount=10.0, event_date=date(2026, 12, 23), processed_at_utc=datetime(2026, 12, 23, 10, 0)),
        Row(transaction_id="T2", customer_id="C2", amount=20.0, event_date=date(2026, 12, 23), processed_at_utc=datetime(2026, 12, 23, 10, 1)),
    ]
    df = spark.createDataFrame(rows)

    res1 = write_parquet_idempotent(df, zone_uri, batch_id=7, partition_col="event_date", zone_name="features")
    res2 = write_parquet_idempotent(df, zone_uri, batch_id=7, partition_col="event_date", zone_name="features")

    assert res1["status"] == "committed"
    assert res2["status"] == "skipped_duplicate_batch"
    out_df = spark.read.parquet(zone_uri)
    assert out_df.count() == 2

    # Compaction with extra duplicate row cleanly deduplicates
    zone_comp = f"file://{tmp_path / 'features_compact'}"
    dup_df = spark.createDataFrame([
        Row(transaction_id="T1", customer_id="C1", amount=10.0, event_date=date(2026, 12, 23), processed_at_utc=datetime(2026, 12, 23, 10, 2)),
    ])
    write_parquet_idempotent(dup_df, zone_uri, batch_id=8, partition_col="event_date", zone_name="features")
    stats = compact_parquet_zone(spark, zone_uri, zone_comp)
    assert stats["rows_before"] == 3
    assert stats["rows_after_dedup"] == 2
    assert stats["duplicates_removed"] == 1
    assert spark.read.parquet(zone_comp).count() == 2
