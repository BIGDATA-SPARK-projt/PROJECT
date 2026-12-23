"""Companion native Spark SQL sliding-window (10m / 1m slide) monitoring job."""

from __future__ import annotations

import argparse
import logging
import sys

from fraud_streaming.config import load_config
from fraud_streaming.jobs.streaming_job import _apply_trigger, _validate_raw_with_status, read_raw_stream
from fraud_streaming.sinks import write_parquet_idempotent
from fraud_streaming.spark_session import build_spark_session
from fraud_streaming.window_aggregations import build_native_sliding_window_10m

logger = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    parser = argparse.ArgumentParser(description="Haitham — Native Spark 10-minute sliding window monitor")
    parser.add_argument("--config", default="configs/streaming.local.yaml", help="YAML config path")
    parser.add_argument("--input-path", default=None, help="Override file_json input path")
    parser.add_argument("--trigger", default=None, help="Override trigger interval")
    parser.add_argument("--timeout", type=int, default=None)
    args = parser.parse_args(argv)

    cfg = load_config(args.config)
    if args.trigger:
        cfg.streaming.trigger_interval = args.trigger

    spark = build_spark_session(cfg, app_name_override=f"{cfg.app.name}-window-monitor")
    query_name = "m2_window_monitor_10m"
    try:
        raw_df = read_raw_stream(spark, cfg, input_path_override=args.input_path)
        valid_df, _ = _validate_raw_with_status(raw_df, cfg)
        win_df = build_native_sliding_window_10m(
            valid_df,
            watermark_delay=cfg.streaming.watermark_delay,
            window_duration=f"{cfg.features.short_window_seconds} seconds",
            slide_duration="1 minute",
            is_streaming=True,
        )

        def _write_win(batch_df, batch_id: int) -> None:
            write_parquet_idempotent(
                batch_df,
                cfg.sinks.zone_uri("window_metrics_10m"),
                batch_id,
                partition_col="event_date",
                enable_ledger=cfg.sinks.idempotency.enable_batch_ledger,
                ledger_subdir=cfg.sinks.idempotency.ledger_subdir,
                zone_name="window_metrics_10m",
            )

        writer = (
            win_df.writeStream
            .queryName(query_name)
            .foreachBatch(_write_win)
            .outputMode("append")
            .option("checkpointLocation", cfg.sinks.checkpoint_uri(query_name))
        )
        q = _apply_trigger(writer, cfg.streaming.trigger_interval).start()
        q.awaitTermination(args.timeout)
        if q.isActive:
            q.stop()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
