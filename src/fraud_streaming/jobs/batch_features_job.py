"""Batch feature computation job guaranteeing 100% parity with streaming features.

Used by Membre 3 (ML training pipeline) to build historical feature tables from
HDFS `curated` Parquet or raw JSON-lines using the EXACT SAME `feature_engine.py`.
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import functions as F

from fraud_streaming.config import load_config
from fraud_streaming.spark_session import build_spark_session
from fraud_streaming.stateful_processor import compute_batch_features
from fraud_streaming.validator import validate_raw_stream

logger = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    parser = argparse.ArgumentParser(description="Haitham — Batch feature generator (100% online parity)")
    parser.add_argument("--config", default="configs/streaming.local.yaml", help="YAML config path")
    parser.add_argument("--input-path", required=True, help="Input curated Parquet or raw JSONL path")
    parser.add_argument("--input-format", choices=["parquet", "raw_json"], default="parquet")
    parser.add_argument("--output-path", required=True, help="Output Parquet path for batch features")
    parser.add_argument("--invalid-output-path", default=None, help="Optional DLQ output path when input-format=raw_json")
    args = parser.parse_args(argv)

    cfg = load_config(args.config)
    spark = build_spark_session(cfg, app_name_override=f"{cfg.app.name}-batch-features", include_kafka_package=False)
    try:
        if args.input_format == "parquet":
            valid_df = spark.read.parquet(args.input_path)
            # Anti-leakage defensive guard: drop is_fraud if a raw Parquet file was supplied
            for forbidden in ("is_fraud", "fraud_label", "label"):
                if forbidden in valid_df.columns:
                    logger.warning("Stripping forbidden label column `%s` from batch input", forbidden)
                    valid_df = valid_df.drop(forbidden)
        else:
            raw_text = spark.read.text(args.input_path)
            raw_env = raw_text.select(
                F.lit(None).cast("string").alias("raw_key"),
                F.col("value").cast("string").alias("raw_payload"),
                F.lit("batch_raw_json").alias("source_topic"),
                F.lit(None).cast("int").alias("source_partition"),
                F.lit(None).cast("bigint").alias("source_offset"),
                F.current_timestamp().alias("kafka_timestamp"),
            )
            valid_df, invalid_df = validate_raw_stream(
                raw_env,
                val_cfg=cfg.validation,
                supported_schema_versions=cfg.app.supported_schema_versions,
                default_schema_version=cfg.app.schema_version,
            )
            if args.invalid_output_path:
                invalid_df.write.mode("overwrite").partitionBy("event_date").parquet(args.invalid_output_path)

        features_df = compute_batch_features(valid_df, cfg)
        if "is_fraud" in features_df.columns:
            raise RuntimeError("ANTI-LEAKAGE ABORT: `is_fraud` found in batch feature output!")

        count = features_df.count()
        (
            features_df.write.mode("overwrite")
            .partitionBy("event_date")
            .option("compression", "snappy")
            .parquet(args.output_path)
        )
        logger.info("Batch parity features written: %d rows -> %s", count, args.output_path)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
