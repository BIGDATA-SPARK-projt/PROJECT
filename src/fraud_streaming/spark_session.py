"""SparkSession builder configured for UTC, PyArrow, state store, and Kafka."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from fraud_streaming.config import PipelineConfig


def build_spark_session(
    cfg: PipelineConfig,
    *,
    app_name_override: str | None = None,
    include_kafka_package: bool | None = None,
    master_override: str | None = None,
) -> SparkSession:
    """Create and configure a SparkSession honoring UTC and streaming contracts."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder
        .appName(app_name_override or cfg.app.name)
        .master(master_override or cfg.spark.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cfg.spark.shuffle_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if cfg.spark.state_store_provider == "rocksdb":
        builder = builder.config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        builder = builder.config(
            "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled",
            "true" if cfg.spark.rocksdb_changelog_checkpointing else "false",
        )
    else:
        builder = builder.config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        )

    need_kafka = include_kafka_package if include_kafka_package is not None else (
        cfg.source.type == "kafka" or cfg.sinks.enable_kafka
    )
    if need_kafka and cfg.spark.kafka_package:
        builder = builder.config("spark.jars.packages", cfg.spark.kafka_package)

    for k, v in cfg.spark.extra_conf.items():
        builder = builder.config(k, v)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
