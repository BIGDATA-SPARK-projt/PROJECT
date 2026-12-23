"""Main Spark Structured Streaming job for Haitham.

Two decoupled streaming queries with independent checkpoints:
1. `m2_curated_dlq` (stateless):
   raw (Kafka or file_json) -> non-blocking contract validation & anti-leakage strip
     ├-> curated Parquet zone (NO is_fraud)
     └-> invalid Parquet zone + Kafka `transactions-invalid` (DLQ) + quality counters
2. `m2_features` (stateful, watermarked `applyInPandasWithState`):
   raw -> validator -> valid -> watermark + causal per-customer feature engine
     ├-> features Parquet zone (partitioned by event_date, idempotent)
     ├-> Kafka `transactions-features` (key=customer_id, NO is_fraud)
     └-> latency p50/p95/p99 + late-event + anti-leakage metrics JSONL

Note: Optional companion native sliding-window query lives in `window_monitor_job.py`.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from fraud_streaming.config import PipelineConfig, load_config
from fraud_streaming.metrics import (
    FraudStreamingMetricsListener,
    append_jsonl,
    collect_batch_latency_stats,
)
from fraud_streaming.sinks import (
    format_features_for_kafka,
    format_invalid_for_kafka,
    write_kafka_batch,
    write_parquet_idempotent,
)
from fraud_streaming.spark_session import build_spark_session
from fraud_streaming.stateful_processor import apply_stateful_features
from fraud_streaming.validator import validate_raw_stream

logger = logging.getLogger(__name__)


def read_raw_stream(spark: SparkSession, cfg: PipelineConfig, *, input_path_override: str | None = None) -> DataFrame:
    """Read raw events from Kafka (`transactions-raw`) or JSON-lines directory into RAW_ENVELOPE_SCHEMA."""
    if cfg.source.type == "kafka":
        kcfg = cfg.source.kafka
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kcfg.bootstrap_servers)
            .option("subscribe", kcfg.topic_raw)
            .option("startingOffsets", kcfg.starting_offsets)
            .option("failOnDataLoss", "true" if kcfg.fail_on_data_loss else "false")
            .option("maxOffsetsPerTrigger", str(kcfg.max_offsets_per_trigger))
            .load()
        )
        return raw.select(
            F.col("key").cast("string").alias("raw_key"),
            F.col("value").cast("string").alias("raw_payload"),
            F.col("topic").alias("source_topic"),
            F.col("partition").cast("int").alias("source_partition"),
            F.col("offset").cast("bigint").alias("source_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )

    input_path = input_path_override or cfg.source.file_json.input_path
    # Read raw text lines (never fails on corrupt JSON!)
    raw_text = (
        spark.readStream.format("text")
        .option("maxFilesPerTrigger", str(cfg.source.file_json.max_files_per_trigger))
        .load(input_path)
    )
    return raw_text.select(
        F.lit(None).cast("string").alias("raw_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.lit("file_json").alias("source_topic"),
        F.lit(None).cast("int").alias("source_partition"),
        F.lit(None).cast("bigint").alias("source_offset"),
        F.current_timestamp().alias("kafka_timestamp"),
    )


def _apply_trigger(writer, trigger_interval: str):
    norm = trigger_interval.strip().lower()
    if norm == "available_now":
        return writer.trigger(availableNow=True)
    if norm == "once":
        return writer.trigger(once=True)
    return writer.trigger(processingTime=trigger_interval)


def _validate_raw_with_status(raw_df: DataFrame, cfg: PipelineConfig) -> tuple[DataFrame, DataFrame]:
    return validate_raw_stream(
        raw_df=raw_df,
        val_cfg=cfg.validation,
        supported_schema_versions=cfg.app.supported_schema_versions,
        default_schema_version=cfg.app.schema_version,
    )


def start_curated_and_dlq_query(
    spark: SparkSession,
    cfg: PipelineConfig,
    *,
    input_path_override: str | None = None,
    query_name: str = "m2_curated_dlq",
) -> StreamingQuery:
    """Start stateless validation query archiving valid `curated` & routing `invalid` DLQ."""
    raw_df = read_raw_stream(spark, cfg, input_path_override=input_path_override)

    # Single validation pass per micro-batch inside foreachBatch avoids duplicating validator UDF work
    metrics_path = Path(cfg.metrics.output_dir) / cfg.metrics.validation_filename

    def _foreach_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist()
        try:
            valid_df, invalid_df = _validate_raw_with_status(batch_df, cfg)
            valid_df.persist()
            invalid_df.persist()
            try:
                invalid_with_bid = invalid_df.withColumn("batch_id", F.lit(int(batch_id)).cast("bigint"))
                valid_count = valid_df.count()
                invalid_count = invalid_with_bid.count()
                label_stripped_count = valid_df.filter(F.col("label_field_stripped") == True).count()  # noqa: E712

                error_breakdown: dict[str, int] = {}
                if invalid_count > 0:
                    for row in invalid_with_bid.groupBy("error_code").count().collect():
                        error_breakdown[str(row["error_code"])] = int(row["count"])

                sink_results: list[dict[str, Any]] = []
                if cfg.sinks.enable_parquet:
                    sink_results.append(
                        write_parquet_idempotent(
                            valid_df,
                            cfg.sinks.zone_uri("curated"),
                            batch_id,
                            partition_col="event_date",
                            enable_ledger=cfg.sinks.idempotency.enable_batch_ledger,
                            ledger_subdir=cfg.sinks.idempotency.ledger_subdir,
                            zone_name="curated",
                        )
                    )
                    if invalid_count > 0:
                        sink_results.append(
                            write_parquet_idempotent(
                                invalid_with_bid,
                                cfg.sinks.zone_uri("invalid"),
                                batch_id,
                                partition_col="event_date",
                                enable_ledger=cfg.sinks.idempotency.enable_batch_ledger,
                                ledger_subdir=cfg.sinks.idempotency.ledger_subdir,
                                zone_name="invalid",
                            )
                        )

                if cfg.sinks.enable_kafka and invalid_count > 0:
                    write_kafka_batch(
                        format_invalid_for_kafka(invalid_with_bid, batch_id=batch_id),
                        cfg.sinks.kafka,
                        cfg.sinks.kafka.topic_invalid,
                    )

                if cfg.metrics.enabled:
                    append_jsonl(
                        metrics_path,
                        {
                            "event_type": "validation_batch",
                            "query_name": query_name,
                            "batch_id": int(batch_id),
                            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                            "received_count": int(valid_count + invalid_count),
                            "valid_count": int(valid_count),
                            "invalid_count": int(invalid_count),
                            "label_field_stripped_count": int(label_stripped_count),
                            "error_breakdown": error_breakdown,
                            "sinks": sink_results,
                        },
                    )
            finally:
                valid_df.unpersist()
                invalid_df.unpersist()
        finally:
            batch_df.unpersist()

    writer = (
        raw_df.writeStream
        .queryName(query_name)
        .foreachBatch(_foreach_batch)
        .outputMode("append")
        .option("checkpointLocation", cfg.sinks.checkpoint_uri(query_name))
    )
    return _apply_trigger(writer, cfg.streaming.trigger_interval).start()


def start_features_query(
    spark: SparkSession,
    cfg: PipelineConfig,
    *,
    input_path_override: str | None = None,
    query_name: str = "m2_features",
) -> StreamingQuery:
    """Start stateful watermarked streaming query producing normalized causal features."""
    raw_df = read_raw_stream(spark, cfg, input_path_override=input_path_override)
    valid_df, _invalid_df = _validate_raw_with_status(raw_df, cfg)
    features_df = apply_stateful_features(valid_df, cfg)

    metrics_path = Path(cfg.metrics.output_dir) / cfg.metrics.validation_filename

    def _foreach_batch(batch_df: DataFrame, batch_id: int) -> None:
        enriched = batch_df.withColumn("batch_id", F.lit(int(batch_id)).cast("bigint"))
        enriched.persist()
        try:
            row_count = enriched.count()
            if row_count == 0:
                return

            if "is_fraud" in enriched.columns:
                raise RuntimeError("ANTI-LEAKAGE ABORT: `is_fraud` column detected in feature output stream!")

            sink_res = None
            if cfg.sinks.enable_parquet:
                sink_res = write_parquet_idempotent(
                    enriched,
                    cfg.sinks.zone_uri("features"),
                    batch_id,
                    partition_col="event_date",
                    enable_ledger=cfg.sinks.idempotency.enable_batch_ledger,
                    ledger_subdir=cfg.sinks.idempotency.ledger_subdir,
                    zone_name="features",
                )

            if cfg.sinks.enable_kafka:
                write_kafka_batch(
                    format_features_for_kafka(enriched, batch_id=batch_id),
                    cfg.sinks.kafka,
                    cfg.sinks.kafka.topic_features,
                )

            if cfg.metrics.enabled:
                lat_stats = collect_batch_latency_stats(enriched)
                append_jsonl(
                    metrics_path,
                    {
                        "event_type": "features_batch",
                        "query_name": query_name,
                        "batch_id": int(batch_id),
                        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                        "emitted_count": int(row_count),
                        "sink": sink_res,
                        **lat_stats,
                    },
                )
        finally:
            enriched.unpersist()

    writer = (
        features_df.writeStream
        .queryName(query_name)
        .foreachBatch(_foreach_batch)
        .outputMode("append")
        .option("checkpointLocation", cfg.sinks.checkpoint_uri(query_name))
    )
    return _apply_trigger(writer, cfg.streaming.trigger_interval).start()


def run_streaming_pipeline(
    cfg: PipelineConfig,
    *,
    mode: str = "all",
    input_path_override: str | None = None,
    await_termination: bool = True,
    timeout_seconds: int | None = None,
) -> list[StreamingQuery]:
    spark = build_spark_session(cfg)
    if cfg.metrics.enabled and cfg.metrics.enable_query_listener:
        listener = FraudStreamingMetricsListener(Path(cfg.metrics.output_dir) / cfg.metrics.jsonl_filename)
        spark.streams.addListener(listener)

    queries: list[StreamingQuery] = []
    if mode in {"all", "curated_dlq"}:
        queries.append(start_curated_and_dlq_query(spark, cfg, input_path_override=input_path_override))
    if mode in {"all", "features"}:
        queries.append(start_features_query(spark, cfg, input_path_override=input_path_override))

    if not await_termination:
        return queries

    try:
        if cfg.streaming.trigger_interval.strip().lower() in {"available_now", "once"}:
            for q in queries:
                q.awaitTermination(timeout_seconds)
        else:
            spark.streams.awaitAnyTermination(timeout_seconds)
    except KeyboardInterrupt:
        logger.info("Graceful shutdown requested; stopping streaming queries...")
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        spark.stop()
    return queries


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    parser = argparse.ArgumentParser(description="Haitham — Spark Structured Streaming fraud feature pipeline")
    parser.add_argument("--config", default="configs/streaming.local.yaml", help="YAML config path")
    parser.add_argument("--mode", choices=["all", "features", "curated_dlq"], default="all")
    parser.add_argument("--input-path", default=None, help="Override file_json input directory")
    parser.add_argument("--trigger", default=None, help="Override trigger interval (e.g. '2 seconds', 'available_now')")
    parser.add_argument("--timeout", type=int, default=None, help="Optional timeout in seconds")
    args = parser.parse_args(argv)

    cfg = load_config(args.config)
    if args.trigger:
        cfg.streaming.trigger_interval = args.trigger
    cfg.validate()

    run_streaming_pipeline(
        cfg,
        mode=args.mode,
        input_path_override=args.input_path,
        await_termination=True,
        timeout_seconds=args.timeout,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
