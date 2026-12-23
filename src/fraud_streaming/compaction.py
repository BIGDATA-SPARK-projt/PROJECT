"""Parquet compaction & deduplication utility for Membre 4 (HDFS/Hive handoff)."""

from __future__ import annotations

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def compact_parquet_zone(
    spark: SparkSession,
    source_zone_uri: str,
    target_zone_uri: str,
    *,
    dedup_key: str = "transaction_id",
    order_col: str = "processed_at_utc",
    partition_col: str = "event_date",
    target_files_per_partition: int = 1,
) -> dict[str, int]:
    """Read small micro-batch Parquet files, deduplicate idempotently, and compact."""
    df = spark.read.parquet(source_zone_uri)
    before_count = df.count()

    if dedup_key in df.columns:
        order_expr = F.col(order_col).desc() if order_col in df.columns else F.lit(1)
        win = Window.partitionBy(dedup_key).orderBy(order_expr)
        df = df.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")

    after_count = df.count()
    if partition_col in df.columns:
        (
            df.repartition(target_files_per_partition, F.col(partition_col))
            .write.mode("overwrite")
            .partitionBy(partition_col)
            .option("compression", "snappy")
            .parquet(target_zone_uri)
        )
    else:
        (
            df.coalesce(target_files_per_partition)
            .write.mode("overwrite")
            .option("compression", "snappy")
            .parquet(target_zone_uri)
        )

    return {
        "rows_before": before_count,
        "rows_after_dedup": after_count,
        "duplicates_removed": before_count - after_count,
    }
