"""Idempotent Parquet zone writers (local FS & HDFS) and Kafka producer sinks.

Parquet idempotency protocol (`write_parquet_idempotent`):
1. If `_committed_batches/batch_<id:010d>.json` already exists -> skip (exact-once replay).
2. Write micro-batch DataFrame to `.staging_batch_<id:010d>` partitioned by `partition_col`.
3. Remove any stale `b<id:010d>-*` files left by an interrupted prior attempt.
4. Atomically rename staged `part-*.parquet` files into `<zone>/<partition>/b<id:010d>-part-*.parquet`
   (keeps Hive-clean `event_date=YYYY-MM-DD/` partitions with NO `batch_id=` directory explosion!).
5. Write commit ledger marker `_committed_batches/batch_<id:010d>.json`.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraud_streaming.config import KafkaSinkConfig

logger = logging.getLogger(__name__)


def _hadoop_fs_and_path(spark: SparkSession, uri: str):
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(conf)
    return fs, path, jvm


def _write_text_hadoop(fs, path, text: str) -> None:
    parent = path.getParent()
    if parent is not None and not fs.exists(parent):
        fs.mkdirs(parent)
    out = fs.create(path, True)
    try:
        out.write(text.encode("utf-8"))
    finally:
        out.close()


def _is_batch_committed(spark: SparkSession, ledger_marker_uri: str) -> bool:
    fs, path, _jvm = _hadoop_fs_and_path(spark, ledger_marker_uri)
    return bool(fs.exists(path))


def write_parquet_idempotent(
    df: DataFrame,
    zone_uri: str,
    batch_id: int,
    *,
    partition_col: str | None = "event_date",
    enable_ledger: bool = True,
    ledger_subdir: str = "_committed_batches",
    zone_name: str = "unknown",
) -> dict[str, Any]:
    """Write one micro-batch idempotently to Parquet (works on file:// and hdfs://)."""
    spark = df.sparkSession
    zone_clean = zone_uri.rstrip("/")
    batch_tag = f"b{batch_id:010d}"
    ledger_uri = f"{zone_clean}/{ledger_subdir}/batch_{batch_id:010d}.json"

    if enable_ledger and _is_batch_committed(spark, ledger_uri):
        logger.info("Skipping already-committed batch %s for zone %s", batch_id, zone_name)
        return {"zone": zone_name, "batch_id": batch_id, "status": "skipped_duplicate_batch", "row_count": 0}

    row_count = df.count()
    if row_count == 0:
        if enable_ledger:
            fs, marker_path, _jvm = _hadoop_fs_and_path(spark, ledger_uri)
            marker = {
                "zone": zone_name,
                "batch_id": int(batch_id),
                "row_count": 0,
                "partitions": [],
                "committed_at_utc": datetime.now(timezone.utc).isoformat(),
            }
            _write_text_hadoop(fs, marker_path, json.dumps(marker))
        return {"zone": zone_name, "batch_id": batch_id, "status": "empty", "row_count": 0}

    staging_uri = f"{zone_clean}/.staging_{batch_tag}"
    fs, staging_path, jvm = _hadoop_fs_and_path(spark, staging_uri)
    if fs.exists(staging_path):
        fs.delete(staging_path, True)

    writer = df.write.mode("overwrite").option("compression", "snappy")
    if partition_col:
        writer = writer.partitionBy(partition_col)
    writer.parquet(staging_uri)

    moved_partitions: set[str] = set()
    files_moved = 0

    def _move_dir(src_dir, dst_dir, part_label: str) -> None:
        nonlocal files_moved
        if not fs.exists(dst_dir):
            fs.mkdirs(dst_dir)
        # Clean stale files from any crashed partial attempt for this exact batch_id
        for existing in fs.listStatus(dst_dir):
            ename = existing.getPath().getName()
            if ename.startswith(f"{batch_tag}-"):
                fs.delete(existing.getPath(), False)
        for status in fs.listStatus(src_dir):
            name = status.getPath().getName()
            if status.isFile() and name.endswith(".parquet") and not name.startswith("_") and not name.startswith("."):
                target = jvm.org.apache.hadoop.fs.Path(dst_dir, f"{batch_tag}-{name}")
                if not fs.rename(status.getPath(), target):
                    raise RuntimeError(f"Failed to move staged Parquet file {status.getPath()} -> {target}")
                files_moved += 1
                if part_label:
                    moved_partitions.add(part_label)

    if partition_col:
        for entry in fs.listStatus(staging_path):
            name = entry.getPath().getName()
            if entry.isDirectory() and name.startswith(f"{partition_col}="):
                dst = jvm.org.apache.hadoop.fs.Path(f"{zone_clean}/{name}")
                _move_dir(entry.getPath(), dst, name)
    else:
        dst = jvm.org.apache.hadoop.fs.Path(zone_clean)
        _move_dir(staging_path, dst, "")

    fs.delete(staging_path, True)

    if enable_ledger:
        _, marker_path, _ = _hadoop_fs_and_path(spark, ledger_uri)
        marker = {
            "zone": zone_name,
            "batch_id": int(batch_id),
            "row_count": int(row_count),
            "files_moved": files_moved,
            "partitions": sorted(moved_partitions),
            "committed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        _write_text_hadoop(fs, marker_path, json.dumps(marker))

    return {
        "zone": zone_name,
        "batch_id": batch_id,
        "status": "committed",
        "row_count": int(row_count),
        "files_moved": files_moved,
        "partitions": sorted(moved_partitions),
    }


def format_features_for_kafka(features_df: DataFrame, batch_id: int | None = None) -> DataFrame:
    """Serialize normalized features DataFrame to Kafka (key, value, headers) format."""
    if "is_fraud" in features_df.columns:
        raise ValueError("Anti-leakage violation: refusing to serialize `is_fraud` to Kafka features topic")

    cols = list(features_df.columns)
    key_expr = F.col("customer_id").cast("string").alias("key")
    value_expr = F.to_json(
        F.struct(*[F.col(c) for c in cols]),
        options={"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", "ignoreNullFields": "false"},
    ).alias("value")
    bid_str = str(batch_id) if batch_id is not None else "batch"
    headers_expr = F.array(
        F.struct(F.lit("schema_version").alias("key"), F.col("schema_version").cast("binary").alias("value")),
        F.struct(F.lit("feature_version").alias("key"), F.col("feature_version").cast("binary").alias("value")),
        F.struct(F.lit("transaction_id").alias("key"), F.col("transaction_id").cast("binary").alias("value")),
        F.struct(F.lit("batch_id").alias("key"), F.lit(bid_str).cast("binary").alias("value")),
    ).alias("headers")
    return features_df.select(key_expr, value_expr, headers_expr)


def format_invalid_for_kafka(invalid_df: DataFrame, batch_id: int | None = None) -> DataFrame:
    """Serialize DLQ invalid events to Kafka (key, value, headers) format."""
    cols = list(invalid_df.columns)
    key_expr = F.coalesce(F.col("transaction_id"), F.col("raw_key"), F.col("error_id")).cast("string").alias("key")
    value_expr = F.to_json(
        F.struct(*[F.col(c) for c in cols]),
        options={"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", "ignoreNullFields": "false"},
    ).alias("value")
    bid_str = str(batch_id) if batch_id is not None else "batch"
    headers_expr = F.array(
        F.struct(F.lit("schema_version").alias("key"), F.col("schema_version").cast("binary").alias("value")),
        F.struct(F.lit("error_code").alias("key"), F.col("error_code").cast("binary").alias("value")),
        F.struct(F.lit("batch_id").alias("key"), F.lit(bid_str).cast("binary").alias("value")),
    ).alias("headers")
    return invalid_df.select(key_expr, value_expr, headers_expr)


def write_kafka_batch(
    kafka_formatted_df: DataFrame,
    kafka_cfg: KafkaSinkConfig,
    topic: str,
) -> None:
    """Write a pre-formatted (key, value, headers) DataFrame to Kafka."""
    (
        kafka_formatted_df.write.format("kafka")
        .option("kafka.bootstrap.servers", kafka_cfg.bootstrap_servers)
        .option("topic", topic)
        .option("kafka.acks", kafka_cfg.acks)
        .option("kafka.retries", str(kafka_cfg.retries))
        .option("includeHeaders", "true")
        .save()
    )
