"""Spark Structured Streaming stateful adapter + Batch parity adapter.

Both entrypoints delegate 100% of feature math to `feature_engine.process_customer_events`,
guaranteeing identical causal semantics between online streaming and offline batch jobs.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterator

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

from fraud_streaming.config import FeaturesConfig, PipelineConfig
from fraud_streaming.feature_catalog import FEATURE_CATALOG
from fraud_streaming.feature_engine import (
    CustomerEvent,
    CustomerState,
    process_customer_events,
)
from fraud_streaming.schemas import CUSTOMER_STATE_SCHEMA, FEATURES_SCHEMA

_EPOCH_UTC = pd.Timestamp("1970-01-01T00:00:00Z")
_OUTPUT_COLUMNS = [spec.name for spec in FEATURE_CATALOG]
_TS_COLUMNS = [spec.name for spec in FEATURE_CATALOG if spec.spark_type == "timestamp"]


def _ts_to_epoch_ms(val: Any) -> int:
    ts = pd.Timestamp(val)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    else:
        ts = ts.tz_convert("UTC")
    return int((ts - _EPOCH_UTC) // pd.Timedelta(milliseconds=1))


def _ts_to_utc_datetime(val: Any) -> datetime:
    ts = pd.Timestamp(val)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC").to_pydatetime()
    return ts.tz_convert("UTC").to_pydatetime()


def _rows_from_pdf(pdf: pd.DataFrame) -> list[tuple[CustomerEvent, dict[str, Any]]]:
    items: list[tuple[CustomerEvent, dict[str, Any]]] = []
    for row in pdf.itertuples(index=False):
        ts_ms = _ts_to_epoch_ms(row.event_time)
        evt = CustomerEvent(
            ts_ms=ts_ms,
            tx_id=str(row.transaction_id),
            amount=float(row.amount),
            merchant_id=str(row.merchant_id),
            device_id=str(row.device_id),
            country=str(row.country),
            channel=str(row.channel),
        )
        src_part = None if (row.source_partition is None or pd.isna(row.source_partition)) else int(row.source_partition)
        src_off = None if (row.source_offset is None or pd.isna(row.source_offset)) else int(row.source_offset)
        meta = {
            "customer_id": str(row.customer_id),
            "currency": str(row.currency),
            "schema_version": str(row.schema_version),
            "source_topic": str(row.source_topic),
            "source_partition": src_part,
            "source_offset": src_off,
            "ingested_at_utc": _ts_to_utc_datetime(row.ingested_at_utc),
            "label_field_stripped": bool(row.label_field_stripped),
        }
        items.append((evt, meta))
    return items


def _rows_to_pdf(out_rows: list[dict[str, Any]]) -> pd.DataFrame:
    # Convert tz-aware UTC datetimes to naive UTC for PyArrow TimestampType alignment
    for r in out_rows:
        for col_name in _TS_COLUMNS:
            val = r.get(col_name)
            if val is not None:
                r[col_name] = val.astimezone(timezone.utc).replace(tzinfo=None)
    return pd.DataFrame(out_rows, columns=_OUTPUT_COLUMNS)


def _features_cfg_dict(feat_cfg: FeaturesConfig) -> dict[str, Any]:
    return {
        "short_window_seconds": feat_cfg.short_window_seconds,
        "medium_window_seconds": feat_cfg.medium_window_seconds,
        "long_window_seconds": feat_cfg.long_window_seconds,
        "min_baseline_tx": feat_cfg.min_baseline_tx,
        "max_retained_events_per_customer": feat_cfg.max_retained_events_per_customer,
        "max_known_entities_per_customer": feat_cfg.max_known_entities_per_customer,
        "night_hours_utc": list(feat_cfg.night_hours_utc),
        "freq_baseline_floor_per_10m": feat_cfg.freq_baseline_floor_per_10m,
    }


def apply_stateful_features(valid_stream_df: DataFrame, cfg: PipelineConfig) -> DataFrame:
    """Apply watermarked per-customer stateful feature computation on a streaming DataFrame.

    Expects `valid_stream_df` matching `CURATED_TRANSACTION_SCHEMA` (already validated
    and stripped of `is_fraud`).
    """
    feat_dict = _features_cfg_dict(cfg.features)
    feature_version = cfg.app.feature_version
    watermark_delay = cfg.streaming.watermark_delay
    watermark_delay_ms = cfg.streaming.watermark_delay_ms
    dedup_ttl_ms = cfg.streaming.dedup_ttl_seconds * 1000
    late_grace_s = cfg.streaming.late_event_grace_seconds
    timeout_grace_ms = (cfg.features.max_window_seconds + cfg.streaming.timeout_grace_seconds) * 1000 + watermark_delay_ms

    watermarked = valid_stream_df.withWatermark("event_time", watermark_delay)
    if cfg.streaming.use_global_dedup:
        watermarked = watermarked.dropDuplicatesWithinWatermark(["transaction_id"])

    def _update_customer_state(
        key: tuple[str],
        pdf_iter: Iterator[pd.DataFrame],
        state: GroupState,
    ) -> Iterator[pd.DataFrame]:
        del key  # customer_id already carried in each row
        if state.hasTimedOut:
            state.remove()
            return

        current_wm_ms = int(state.getCurrentWatermarkMs())
        if current_wm_ms < 0:
            current_wm_ms = 0

        existing_state: CustomerState | None = None
        if state.exists:
            raw_tuple = state.get
            if raw_tuple and raw_tuple[0] is not None:
                existing_state = CustomerState.from_json_bytes(bytes(raw_tuple[0]))

        incoming: list[tuple[CustomerEvent, dict[str, Any]]] = []
        for pdf in pdf_iter:
            if not pdf.empty:
                incoming.extend(_rows_from_pdf(pdf))

        if not incoming:
            return

        out_rows, updated_state, _counters = process_customer_events(
            state=existing_state,
            incoming=incoming,
            feat_cfg=FeaturesConfig(**feat_dict),
            feature_version=feature_version,
            watermark_ms=current_wm_ms,
            watermark_delay_ms=watermark_delay_ms,
            dedup_ttl_ms=dedup_ttl_ms,
            late_event_grace_seconds=late_grace_s,
            processed_at_utc=datetime.now(timezone.utc),
            batch_id=None,
            track_out_of_order=True,
            prune_state=True,
        )

        state.update((updated_state.to_json_bytes(),))

        if updated_state.max_event_time_ms is not None:
            candidate_timeout = updated_state.max_event_time_ms + timeout_grace_ms
            if current_wm_ms > 0 and candidate_timeout <= current_wm_ms:
                candidate_timeout = current_wm_ms + 1000
            if candidate_timeout > 0:
                state.setTimeoutTimestamp(int(candidate_timeout))

        if out_rows:
            yield _rows_to_pdf(out_rows)

    return watermarked.groupBy("customer_id").applyInPandasWithState(
        func=_update_customer_state,
        outputStructType=FEATURES_SCHEMA,
        stateStructType=CUSTOMER_STATE_SCHEMA,
        outputMode="append",
        timeoutConf=GroupStateTimeout.EventTimeTimeout,
    )


def compute_batch_features(valid_batch_df: DataFrame, cfg: PipelineConfig) -> DataFrame:
    """Compute exact parity features in Spark batch mode using the SAME engine."""
    feat_dict = _features_cfg_dict(cfg.features)
    feature_version = cfg.app.feature_version
    watermark_delay_ms = cfg.streaming.watermark_delay_ms
    dedup_ttl_ms = cfg.streaming.dedup_ttl_seconds * 1000
    late_grace_s = cfg.streaming.late_event_grace_seconds

    def _compute_group(pdf: pd.DataFrame) -> pd.DataFrame:
        if pdf.empty:
            return pd.DataFrame(columns=_OUTPUT_COLUMNS)
        incoming = _rows_from_pdf(pdf)
        out_rows, _state, _counters = process_customer_events(
            state=None,
            incoming=incoming,
            feat_cfg=FeaturesConfig(**feat_dict),
            feature_version=feature_version,
            watermark_ms=0,
            watermark_delay_ms=watermark_delay_ms,
            dedup_ttl_ms=dedup_ttl_ms,
            late_event_grace_seconds=late_grace_s,
            processed_at_utc=datetime.now(timezone.utc),
            batch_id=None,
            track_out_of_order=False,
            prune_state=False,
        )
        return _rows_to_pdf(out_rows) if out_rows else pd.DataFrame(columns=_OUTPUT_COLUMNS)

    return valid_batch_df.groupBy("customer_id").applyInPandas(
        _compute_group,
        schema=FEATURES_SCHEMA,
    )
