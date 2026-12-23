"""Native Spark JVM sliding-window (10m / 1m slide) monitoring & cross-check oracle.

Why both?
- `stateful_processor.py` computes exact causal per-transaction features (no future
  leakage, immediate emission, 1 row out per valid tx) required for ML scoring.
- This module demonstrates classic Spark Structured Streaming `F.window("10 minutes",
  "1 minute")` with watermark in pure JVM execution for fleet monitoring and
  independent verification of 10-minute window aggregate math.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_native_sliding_window_10m(
    valid_df: DataFrame,
    *,
    watermark_delay: str = "2 minutes",
    window_duration: str = "10 minutes",
    slide_duration: str = "1 minute",
    is_streaming: bool = True,
) -> DataFrame:
    """Compute Spark native sliding-window aggregates per customer."""
    df = valid_df
    if is_streaming:
        df = df.withWatermark("event_time", watermark_delay)

    agg_df = (
        df.groupBy(
            F.window("event_time", window_duration, slide_duration).alias("win"),
            F.col("customer_id"),
        )
        .agg(
            F.count("*").cast("int").alias("tx_count_10m"),
            F.sum("amount").alias("tx_amount_sum_10m"),
            F.avg("amount").alias("tx_amount_mean_10m"),
            F.max("amount").alias("tx_amount_max_10m"),
            F.min("amount").alias("tx_amount_min_10m"),
            F.coalesce(F.stddev_pop("amount"), F.lit(0.0)).alias("tx_amount_std_10m"),
        )
        .select(
            F.col("win.start").alias("window_start_utc"),
            F.col("win.end").alias("window_end_utc"),
            F.to_date(F.col("win.start")).alias("event_date"),
            F.col("customer_id"),
            F.col("tx_count_10m"),
            F.col("tx_amount_sum_10m"),
            F.col("tx_amount_mean_10m"),
            F.col("tx_amount_max_10m"),
            F.col("tx_amount_min_10m"),
            (F.col("tx_amount_max_10m") - F.col("tx_amount_min_10m")).alias("tx_amount_range_10m"),
            F.col("tx_amount_std_10m"),
            (F.col("tx_count_10m") / F.lit(10.0)).alias("tx_velocity_per_min_10m"),
            (F.col("tx_amount_sum_10m") / F.lit(10.0)).alias("amount_velocity_per_min_10m"),
        )
    )
    return agg_df
