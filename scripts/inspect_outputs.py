#!/usr/bin/env python3
"""Inspect Parquet lake zones (curated/features/invalid/window_metrics_10m) and metrics JSONL."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from fraud_streaming.config import load_config  # noqa: E402
from fraud_streaming.spark_session import build_spark_session  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Inspect Haitham Parquet zones and streaming metrics")
    parser.add_argument("--config", default="configs/streaming.local.yaml")
    parser.add_argument("--zone", choices=["curated", "features", "invalid", "window_metrics_10m"], default="features")
    parser.add_argument("--limit", type=int, default=10)
    args = parser.parse_args()

    cfg = load_config(args.config)
    spark = build_spark_session(cfg, app_name_override="fraud-m2-inspect", include_kafka_package=False)
    try:
        zone_uri = cfg.sinks.zone_uri(args.zone)
        df = spark.read.parquet(zone_uri)
        print(f"=== Zone `{args.zone}` ({zone_uri}) ===")
        print(f"Total rows: {df.count()} | Columns: {len(df.columns)} | has is_fraud: {'is_fraud' in df.columns}")
        df.printSchema()
        df.show(args.limit, truncate=False)
    finally:
        spark.stop()

    mpath = Path(cfg.metrics.output_dir) / cfg.metrics.jsonl_filename
    if mpath.exists():
        lines = [json.loads(l) for l in mpath.read_text(encoding="utf-8").splitlines() if l.strip()]
        prog = [x for x in lines if x.get("event_type") == "query_progress"]
        if prog:
            print(f"\n=== Latest StreamingQueryListener progress ({len(prog)} batches) ===")
            print(json.dumps(prog[-1], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
