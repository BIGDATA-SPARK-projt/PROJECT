#!/usr/bin/env python3
"""Reproducible Haitham Spark 4.2.0 Structured Streaming benchmark suite.

Measures and exports:
1. Throughput & latency (p50/p95/p99/max) scaling across input volumes (500, 2000, 5000 tx)
2. Watermark delay sweep (30s, 2m, 10m, 30m) on controlled late events (15s, 90s, 5m, 15m late)
3. Checkpoint restart & recovery time + exact continuity/dedup verification
4. Comparison vs native Spark JVM F.window("10 minutes", "1 minute") aggregation
"""

from __future__ import annotations

import csv
import json
import os
import platform
import shutil
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psutil

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import functions as F  # noqa: E402

from fraud_streaming.config import load_config  # noqa: E402
from fraud_streaming.jobs.streaming_job import start_features_query  # noqa: E402
from fraud_streaming.metrics import FraudStreamingMetricsListener, compute_percentiles  # noqa: E402
from fraud_streaming.spark_session import build_spark_session  # noqa: E402
from fraud_streaming.synthetic_generator import generate_transactions, write_jsonl_batches  # noqa: E402
from fraud_streaming.validator import validate_raw_stream  # noqa: E402
from fraud_streaming.window_aggregations import build_native_sliding_window_10m  # noqa: E402


def _make_local_cfg(work_dir: Path, watermark: str = "2 minutes", trigger: str = "available_now"):
    cfg = load_config(ROOT / "configs" / "streaming.local.yaml", apply_env=False)
    cfg.sinks.storage_base_uri = f"file://{work_dir / 'lake'}"
    cfg.sinks.checkpoint_base_uri = f"file://{work_dir / 'ckpt'}"
    cfg.sinks.enable_kafka = False
    cfg.sinks.enable_parquet = True
    cfg.streaming.watermark_delay = watermark
    cfg.streaming.trigger_interval = trigger
    cfg.source.file_json.max_files_per_trigger = 1
    cfg.metrics.enabled = True
    cfg.metrics.output_dir = str(work_dir / "metrics")
    cfg.metrics.enable_query_listener = True
    cfg.spark.shuffle_partitions = 4
    cfg.validate()
    return cfg


def _load_progress_records(metrics_file: Path) -> list[dict[str, Any]]:
    if not metrics_file.exists():
        return []
    recs = [json.loads(line) for line in metrics_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [r for r in recs if r.get("event_type") == "query_progress"]


def _bench_throughput(spark, base_dir: Path, volumes: list[int]) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    start_dt = datetime(2026, 12, 23, 8, 0, 0, tzinfo=timezone.utc)

    for vol in volumes:
        wd = base_dir / f"tp_{vol}"
        inp = wd / "input"
        batch_size = max(100, vol // 5)
        payloads = generate_transactions(
            num_transactions=vol,
            num_customers=50,
            start_time_utc=start_dt,
            step_seconds_range=(1, 3),
            fraud_rate=0.05,
            invalid_rate=0.02,
            duplicate_rate=0.02,
            late_rate=0.03,
            late_delay_seconds_range=(10, 60),
            include_label_probe=True,
            seed=100 + vol,
        )
        write_jsonl_batches(payloads, inp, batch_size=batch_size, prefix="tp")

        cfg = _make_local_cfg(wd, watermark="2 minutes", trigger="available_now")
        mfile = Path(cfg.metrics.output_dir) / cfg.metrics.jsonl_filename
        listener = FraudStreamingMetricsListener(mfile)
        spark.streams.addListener(listener)
        try:
            t0 = time.perf_counter()
            q = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name=f"bench_tp_{vol}")
            q.awaitTermination()
            wall_s = time.perf_counter() - t0
        finally:
            spark.streams.removeListener(listener)

        feat_df = spark.read.parquet(cfg.sinks.zone_uri("features"))
        emitted = feat_df.count()
        lat_vals = [
            float(r.proc_ms)
            for r in feat_df.select(
                (F.unix_millis("processed_at_utc") - F.unix_millis("ingested_at_utc")).alias("proc_ms")
            ).collect()
            if r.proc_ms is not None and r.proc_ms >= 0
        ]
        lat = compute_percentiles(lat_vals)

        prog = _load_progress_records(mfile)
        batch_durs = [float(p["trigger_execution_ms"]) for p in prog if p.get("num_input_rows", 0) > 0]
        b_lat = compute_percentiles(batch_durs)
        max_state_rows = max((int(p.get("state_num_rows_total", 0)) for p in prog), default=0)
        max_state_mem_bytes = max((int(p.get("state_memory_used_bytes", 0)) for p in prog), default=0)
        max_rss_mb = max((float(p.get("driver_rss_mb", 0.0)) for p in prog), default=0.0)

        # Sustained steady-state throughput (Spark reported batch processing rates weighted by input rows)
        total_exec_s = sum(d for d in batch_durs) / 1000.0
        results.append({
            "input_events": vol,
            "emitted_features": emitted,
            "batches": len(batch_durs),
            "wall_seconds": round(wall_s, 3),
            "end_to_end_rows_per_sec": round(vol / wall_s, 2) if wall_s > 0 else 0.0,
            "emitted_rows_per_sec": round(emitted / total_exec_s, 2) if total_exec_s > 0 else 0.0,
            "batch_exec_p50_ms": b_lat["p50"],
            "batch_exec_p95_ms": b_lat["p95"],
            "proc_latency_p50_ms": lat["p50"],
            "proc_latency_p95_ms": lat["p95"],
            "proc_latency_p99_ms": lat["p99"],
            "proc_latency_max_ms": lat["max"],
            "max_state_rows": max_state_rows,
            "max_state_mem_kb": round(max_state_mem_bytes / 1024.0, 2),
            "max_driver_rss_mb": round(max_rss_mb, 2),
        })
    return results


def _build_watermark_dataset(inp_dir: Path) -> dict[str, Any]:
    """Create 3 deterministic sequential micro-batches with known late events.

    Batch 0: frontier reaches 10:20:00Z (with 40 baseline events across 5 customers)
    Batch 1: frontier advances to 10:25:00Z (watermark becomes ~10:25 - W after batch 1)
    Batch 2: injects 4 controlled late events (15s, 90s, 5m, 15m behind 10:25:00Z) + frontier 10:26:00Z
    """
    inp_dir.mkdir(parents=True, exist_ok=True)
    t0 = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)

    def _rec(tid: str, dt: datetime, cid: str, amt: float = 50.0) -> str:
        return json.dumps({
            "transaction_id": tid,
            "event_time": dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "customer_id": cid,
            "merchant_id": "M-1",
            "device_id": "D-1",
            "amount": amt,
            "currency": "EUR",
            "country": "FR",
            "channel": "CARD",
            "schema_version": "1.0",
        })

    b0 = [_rec(f"WM-B0-{i:03d}", t0 + timedelta(seconds=i * 30), f"C-{(i % 5) + 1}", 40.0 + i) for i in range(41)]
    b1 = [_rec(f"WM-B1-{i:03d}", t0 + timedelta(minutes=20, seconds=30 + i * 30), f"C-{(i % 5) + 1}", 60.0 + i) for i in range(10)]
    frontier = t0 + timedelta(minutes=25)
    b2 = [
        _rec("LATE-15S", frontier - timedelta(seconds=15), "C-1", 111.0),
        _rec("LATE-90S", frontier - timedelta(seconds=90), "C-2", 222.0),
        _rec("LATE-5M", frontier - timedelta(minutes=5), "C-3", 333.0),
        _rec("LATE-15M", frontier - timedelta(minutes=15), "C-4", 444.0),
        _rec("WM-B2-FRONTIER", t0 + timedelta(minutes=26), "C-5", 99.0),
    ]
    p0 = inp_dir / "part_000.jsonl"
    p1 = inp_dir / "part_001.jsonl"
    p2 = inp_dir / "part_002.jsonl"
    p0.write_text("\n".join(b0) + "\n", encoding="utf-8")
    p1.write_text("\n".join(b1) + "\n", encoding="utf-8")
    p2.write_text("\n".join(b2) + "\n", encoding="utf-8")
    base_ts = time.time() - 10.0
    os.utime(p0, (base_ts, base_ts))
    os.utime(p1, (base_ts + 2.0, base_ts + 2.0))
    os.utime(p2, (base_ts + 4.0, base_ts + 4.0))
    return {"late_ids": ["LATE-15S", "LATE-90S", "LATE-5M", "LATE-15M"], "total_valid": len(b0) + len(b1) + len(b2)}


def _bench_watermarks(spark, base_dir: Path, watermarks: list[str]) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for wm in watermarks:
        slug = wm.replace(" ", "_")
        wd = base_dir / f"wm_{slug}"
        inp = wd / "input"
        meta = _build_watermark_dataset(inp)

        cfg = _make_local_cfg(wd, watermark=wm, trigger="available_now")
        mfile = Path(cfg.metrics.output_dir) / cfg.metrics.jsonl_filename
        listener = FraudStreamingMetricsListener(mfile)
        spark.streams.addListener(listener)
        try:
            t0 = time.perf_counter()
            q = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name=f"bench_wm_{slug}")
            q.awaitTermination()
            wall_s = time.perf_counter() - t0
        finally:
            spark.streams.removeListener(listener)

        feat_df = spark.read.parquet(cfg.sinks.zone_uri("features"))
        emitted_ids = {r.transaction_id for r in feat_df.select("transaction_id").collect()}
        accepted_late = [tid for tid in meta["late_ids"] if tid in emitted_ids]
        dropped_late = [tid for tid in meta["late_ids"] if tid not in emitted_ids]

        prog = _load_progress_records(mfile)
        max_state_mem = max((int(p.get("state_memory_used_bytes", 0)) for p in prog), default=0)
        max_state_rows = max((int(p.get("state_num_rows_total", 0)) for p in prog), default=0)
        dropped_by_wm_metric = sum(int(p.get("state_num_rows_dropped_by_watermark", 0)) for p in prog)

        results.append({
            "watermark_delay": wm,
            "total_input_valid": meta["total_valid"],
            "total_emitted": len(emitted_ids),
            "late_injected": len(meta["late_ids"]),
            "late_accepted_count": len(accepted_late),
            "late_dropped_count": len(dropped_late),
            "late_accepted_ids": accepted_late,
            "late_dropped_ids": dropped_late,
            "spark_dropped_by_wm_metric": dropped_by_wm_metric,
            "max_state_rows": max_state_rows,
            "max_state_mem_kb": round(max_state_mem / 1024.0, 2),
            "wall_seconds": round(wall_s, 3),
        })
    return results


def _bench_recovery(spark, base_dir: Path) -> dict[str, Any]:
    wd = base_dir / "recovery"
    inp = wd / "input"
    inp.mkdir(parents=True, exist_ok=True)

    t0 = datetime(2026, 12, 23, 11, 0, 0, tzinfo=timezone.utc)
    p1 = generate_transactions(
        num_transactions=300,
        num_customers=20,
        start_time_utc=t0,
        step_seconds_range=(1, 2),
        invalid_rate=0.0,
        duplicate_rate=0.0,
        late_rate=0.0,
        include_label_probe=False,
        seed=701,
    )
    p2 = generate_transactions(
        num_transactions=300,
        num_customers=20,
        start_time_utc=t0 + timedelta(minutes=12),
        step_seconds_range=(1, 2),
        invalid_rate=0.0,
        duplicate_rate=0.0,
        late_rate=0.0,
        include_label_probe=False,
        seed=702,
    )
    # Rename p2 ids so no collision with p1
    p2_renamed = [json.dumps({**json.loads(line), "transaction_id": f"TX-R2-{i:06d}"}) for i, line in enumerate(p2, 1)]
    replay_dups = p1[:50]  # 50 duplicate replays from batch 1!

    (inp / "phase_1.jsonl").write_text("\n".join(p1) + "\n", encoding="utf-8")
    cfg = _make_local_cfg(wd, watermark="2 minutes", trigger="available_now")

    q1 = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name="bench_recovery")
    q1.awaitTermination()
    phase1_rows = spark.read.parquet(cfg.sinks.zone_uri("features")).count()

    # Simulate stop + new batch + replay duplicates
    (inp / "phase_2.jsonl").write_text("\n".join(replay_dups + p2_renamed) + "\n", encoding="utf-8")

    t_rec = time.perf_counter()
    q2 = start_features_query(spark, cfg, input_path_override=f"file://{inp}", query_name="bench_recovery")
    q2.awaitTermination()
    recovery_s = time.perf_counter() - t_rec

    final_df = spark.read.parquet(cfg.sinks.zone_uri("features"))
    total_rows = final_df.count()
    distinct_tx = final_df.select("transaction_id").distinct().count()

    return {
        "phase1_events": len(p1),
        "phase1_emitted": phase1_rows,
        "phase2_new_events": len(p2_renamed),
        "phase2_replayed_duplicates": len(replay_dups),
        "recovery_duration_seconds": round(recovery_s, 3),
        "total_emitted_after_recovery": total_rows,
        "distinct_transaction_ids": distinct_tx,
        "lost_events": (len(p1) + len(p2_renamed)) - distinct_tx,
        "duplicate_output_rows": total_rows - distinct_tx,
    }


def _bench_native_window_jvm(spark, base_dir: Path, vol: int = 2000) -> dict[str, Any]:
    wd = base_dir / "native_jvm_win"
    inp = wd / "input"
    start_dt = datetime(2026, 12, 23, 8, 0, 0, tzinfo=timezone.utc)
    payloads = generate_transactions(
        num_transactions=vol,
        num_customers=50,
        start_time_utc=start_dt,
        step_seconds_range=(1, 3),
        invalid_rate=0.02,
        duplicate_rate=0.02,
        include_label_probe=True,
        seed=100 + vol,
    )
    write_jsonl_batches(payloads, inp, batch_size=vol // 5, prefix="jvm")
    cfg = _make_local_cfg(wd, watermark="2 minutes", trigger="available_now")
    raw_text = spark.readStream.format("text").option("maxFilesPerTrigger", "1").load(f"file://{inp}")
    raw_env = raw_text.select(
        F.lit(None).cast("string").alias("raw_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.lit("file_json").alias("source_topic"),
        F.lit(None).cast("int").alias("source_partition"),
        F.lit(None).cast("bigint").alias("source_offset"),
        F.current_timestamp().alias("kafka_timestamp"),
    )
    valid_df, _ = validate_raw_stream(raw_env, cfg.validation, cfg.app.supported_schema_versions, cfg.app.schema_version)
    win_df = build_native_sliding_window_10m(valid_df, watermark_delay="2 minutes", window_duration="10 minutes", slide_duration="1 minute")

    out_path = str(wd / "win_out")
    t0 = time.perf_counter()
    q = (
        win_df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", f"file://{out_path}")
        .option("checkpointLocation", f"file://{wd / 'ckpt_jvm'}")
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination()
    wall_s = time.perf_counter() - t0
    out_rows = spark.read.parquet(f"file://{out_path}").count() if Path(out_path).exists() else 0
    return {
        "input_events": vol,
        "output_window_rows": out_rows,
        "wall_seconds": round(wall_s, 3),
        "input_rows_per_sec": round(vol / wall_s, 2) if wall_s > 0 else 0.0,
        "note": "Native JVM F.window(10m, 1m slide) emits overlapping window rows per transaction in append mode after window_end + watermark (higher row fan-out, no causal per-tx baseline/diversity).",
    }


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    keys = list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        for r in rows:
            w.writerow({k: json.dumps(v) if isinstance(v, (list, dict)) else v for k, v in r.items()})


def main() -> int:
    out_dir = ROOT / "benchmarks" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)

    cfg = load_config(ROOT / "configs" / "streaming.local.yaml", apply_env=False)
    spark = build_spark_session(cfg, app_name_override="fraud-m2-benchmark", include_kafka_package=False, master_override="local[2]")
    work_root = Path(tempfile.mkdtemp(prefix="fraud_m2_bench_"))

    try:
        throughput = _bench_throughput(spark, work_root, volumes=[500, 2000, 5000])
        watermarks = _bench_watermarks(spark, work_root, watermarks=["30 seconds", "2 minutes", "10 minutes", "30 minutes"])
        recovery = _bench_recovery(spark, work_root)
        jvm_win = _bench_native_window_jvm(spark, work_root, vol=2000)

        summary = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "environment": {
                "spark_version": spark.version,
                "python_version": platform.python_version(),
                "os": platform.platform(),
                "cpu_count": os.cpu_count(),
                "ram_total_gb": round(psutil.virtual_memory().total / (1024 ** 3), 2),
                "spark_master": "local[2]",
                "state_store_provider": cfg.spark.state_store_provider,
                "shuffle_partitions": cfg.spark.shuffle_partitions,
            },
            "throughput_scaling": throughput,
            "watermark_sweep": watermarks,
            "checkpoint_recovery": recovery,
            "native_jvm_window_comparison": jvm_win,
        }

        (out_dir / "benchmark_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        _write_csv(out_dir / "benchmark_throughput.csv", throughput)
        _write_csv(out_dir / "benchmark_watermark.csv", watermarks)
        print(json.dumps(summary, indent=2))
    finally:
        spark.stop()
        shutil.rmtree(work_root, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
