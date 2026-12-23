"""Streaming telemetry: StreamingQueryListener, latency percentiles, JSONL metrics."""

from __future__ import annotations

import json
import math
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psutil
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener


def compute_percentiles(values: list[float]) -> dict[str, float | None]:
    """Compute exact sorted linear-interpolated p50, p95, p99, mean, max, min."""
    if not values:
        return {"count": 0, "min": None, "mean": None, "p50": None, "p95": None, "p99": None, "max": None}
    s = sorted(float(v) for v in values)
    n = len(s)

    def _pct(p: float) -> float:
        if n == 1:
            return s[0]
        rank = (p / 100.0) * (n - 1)
        lo = int(math.floor(rank))
        hi = int(math.ceil(rank))
        if lo == hi:
            return s[lo]
        return s[lo] + (rank - lo) * (s[hi] - s[lo])

    return {
        "count": n,
        "min": round(s[0], 3),
        "mean": round(sum(s) / n, 3),
        "p50": round(_pct(50), 3),
        "p95": round(_pct(95), 3),
        "p99": round(_pct(99), 3),
        "max": round(s[-1], 3),
    }


def append_jsonl(path: str | Path, record: dict[str, Any]) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


class FraudStreamingMetricsListener(StreamingQueryListener):
    """Captures micro-batch throughput, duration, watermark, and state memory to JSONL."""

    def __init__(self, output_path: str | Path):
        super().__init__()
        self.output_path = Path(output_path)
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self.records: list[dict[str, Any]] = []
        self._proc = psutil.Process()

    def onQueryStarted(self, event) -> None:
        rec = {
            "event_type": "query_started",
            "query_id": str(event.id),
            "run_id": str(event.runId),
            "query_name": event.name,
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        }
        with self._lock:
            self.records.append(rec)
            append_jsonl(self.output_path, rec)

    def onQueryProgress(self, event) -> None:
        prog = event.progress
        # Spark 4 returns Python dict-like or Java object; handle both via json property when available
        raw = json.loads(prog.json) if isinstance(getattr(prog, "json", None), str) else prog.prettyJson
        if isinstance(raw, str):
            raw = json.loads(raw)

        state_ops = raw.get("stateOperators") or []
        state_rows_total = sum(int(op.get("numRowsTotal", 0)) for op in state_ops)
        state_rows_updated = sum(int(op.get("numRowsUpdated", 0)) for op in state_ops)
        state_rows_dropped_wm = sum(int(op.get("numRowsDroppedByWatermark", 0)) for op in state_ops)
        state_memory_bytes = sum(int(op.get("memoryUsedBytes", 0)) for op in state_ops)

        duration_ms = raw.get("durationMs") or {}
        event_time_meta = raw.get("eventTime") or {}
        driver_rss_mb = round(self._proc.memory_info().rss / (1024 * 1024), 2)

        rec = {
            "event_type": "query_progress",
            "query_id": raw.get("id"),
            "run_id": raw.get("runId"),
            "query_name": raw.get("name"),
            "batch_id": raw.get("batchId"),
            "timestamp_utc": raw.get("timestamp"),
            "num_input_rows": int(raw.get("numInputRows", 0)),
            "input_rows_per_second": float(raw.get("inputRowsPerSecond", 0.0)),
            "processed_rows_per_second": float(raw.get("processedRowsPerSecond", 0.0)),
            "batch_duration_ms": int(raw.get("batchDuration", 0)),
            "trigger_execution_ms": int(duration_ms.get("triggerExecution", 0)),
            "add_batch_ms": int(duration_ms.get("addBatch", 0)),
            "get_batch_ms": int(duration_ms.get("getBatch", 0)),
            "latest_offsets_ms": int(duration_ms.get("latestOffset", 0)),
            "watermark_utc": event_time_meta.get("watermark"),
            "event_time_min_utc": event_time_meta.get("min"),
            "event_time_max_utc": event_time_meta.get("max"),
            "state_num_rows_total": state_rows_total,
            "state_num_rows_updated": state_rows_updated,
            "state_num_rows_dropped_by_watermark": state_rows_dropped_wm,
            "state_memory_used_bytes": state_memory_bytes,
            "driver_rss_mb": driver_rss_mb,
        }
        with self._lock:
            self.records.append(rec)
            append_jsonl(self.output_path, rec)

    def onQueryTerminated(self, event) -> None:
        rec = {
            "event_type": "query_terminated",
            "query_id": str(event.id),
            "run_id": str(event.runId),
            "exception": str(event.exception) if event.exception else None,
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        }
        with self._lock:
            self.records.append(rec)
            append_jsonl(self.output_path, rec)


def collect_batch_latency_stats(features_df: DataFrame, sample_limit: int = 20000) -> dict[str, Any]:
    """Measure processing latency (`processed - ingested`) and event-time lag (`processed - event_time`)."""
    lat_df = (
        features_df.select(
            ((F.unix_millis("processed_at_utc") - F.unix_millis("ingested_at_utc")).cast("double")).alias("proc_ms"),
            ((F.unix_millis("processed_at_utc") - F.unix_millis("event_time")).cast("double")).alias("e2e_ms"),
            F.col("is_late_event"),
            F.col("is_out_of_order"),
            F.col("label_field_stripped"),
        )
        .limit(sample_limit)
    )
    rows = lat_df.collect()
    proc_vals = [r.proc_ms for r in rows if r.proc_ms is not None and r.proc_ms >= 0]
    e2e_vals = [r.e2e_ms for r in rows if r.e2e_ms is not None and r.e2e_ms >= 0]
    return {
        "sampled_rows": len(rows),
        "processing_latency_ms": compute_percentiles(proc_vals),
        "event_to_emit_lag_ms": compute_percentiles(e2e_vals),
        "late_events_count": sum(1 for r in rows if r.is_late_event),
        "out_of_order_count": sum(1 for r in rows if r.is_out_of_order),
        "label_field_stripped_count": sum(1 for r in rows if r.label_field_stripped),
    }
