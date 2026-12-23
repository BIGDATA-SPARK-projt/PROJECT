"""Pure causal point-in-time feature engine shared by batch and streaming jobs.

Design guarantees:
1. ZERO future leakage:
   - Trailing sliding windows & diversity signals use half-open (t - W, t]
     with deterministic tie-breaker (event_time_ms, transaction_id) <= (t, id).
   - Individual historical baseline, previous-tx gap, change & novelty flags
     use STRICTLY prior events (event_time_ms, transaction_id) < (t, id).
2. Exact batch/online parity:
   - Both Spark Structured Streaming (`applyInPandasWithState`) and Spark Batch
     (`applyInPandas`) call `process_customer_events(...)`.
3. Bounded state memory:
   - Events older than `eviction_cutoff_ms` (or overflowing `max_retained_events`)
     are folded into an O(1) Welford historical baseline snapshot + bounded
     known-entity sets.
   - `seen_tx_ids` for exact per-customer deduplication is pruned at
     `watermark_ms - dedup_ttl_ms`.
4. Safe serialization:
   - Customer state is serialized as compact UTF-8 JSON bytes (no pickle).
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from fraud_streaming import FEATURE_VERSION
from fraud_streaming.config import FeaturesConfig


@dataclass
class CustomerEvent:
    ts_ms: int
    tx_id: str
    amount: float
    merchant_id: str
    device_id: str
    country: str
    channel: str

    def sort_key(self) -> tuple[int, str]:
        return (self.ts_ms, self.tx_id)

    def to_compact(self) -> list[Any]:
        return [self.ts_ms, self.tx_id, self.amount, self.merchant_id, self.device_id, self.country, self.channel]

    @classmethod
    def from_compact(cls, raw: list[Any]) -> "CustomerEvent":
        return cls(
            ts_ms=int(raw[0]),
            tx_id=str(raw[1]),
            amount=float(raw[2]),
            merchant_id=str(raw[3]),
            device_id=str(raw[4]),
            country=str(raw[5]),
            channel=str(raw[6]),
        )


@dataclass
class CustomerState:
    """Compact bounded per-customer streaming state."""
    base_count: int = 0
    base_mean: float = 0.0
    base_m2: float = 0.0
    base_first_ts_ms: int | None = None
    base_last_event: CustomerEvent | None = None
    base_merchants: set[str] = field(default_factory=set)
    base_devices: set[str] = field(default_factory=set)
    base_countries: set[str] = field(default_factory=set)
    retained_events: list[CustomerEvent] = field(default_factory=list)
    seen_tx_ids: dict[str, int] = field(default_factory=dict)
    max_event_time_ms: int | None = None
    overflow_folded: bool = False

    def welford_add_base(self, evt: CustomerEvent, max_entities: int) -> None:
        self.base_count += 1
        delta = evt.amount - self.base_mean
        self.base_mean += delta / self.base_count
        delta2 = evt.amount - self.base_mean
        self.base_m2 += delta * delta2
        if self.base_first_ts_ms is None or evt.ts_ms < self.base_first_ts_ms:
            self.base_first_ts_ms = evt.ts_ms
        if self.base_last_event is None or evt.sort_key() > self.base_last_event.sort_key():
            self.base_last_event = evt
        if len(self.base_merchants) < max_entities:
            self.base_merchants.add(evt.merchant_id)
        if len(self.base_devices) < max_entities:
            self.base_devices.add(evt.device_id)
        if len(self.base_countries) < max_entities:
            self.base_countries.add(evt.country)

    def to_json_bytes(self) -> bytes:
        payload = {
            "bc": self.base_count,
            "bm": self.base_mean,
            "bm2": self.base_m2,
            "bft": self.base_first_ts_ms,
            "ble": self.base_last_event.to_compact() if self.base_last_event else None,
            "bm_set": sorted(self.base_merchants),
            "bd_set": sorted(self.base_devices),
            "bc_set": sorted(self.base_countries),
            "ev": [e.to_compact() for e in self.retained_events],
            "seen": self.seen_tx_ids,
            "max_ts": self.max_event_time_ms,
            "ovf": self.overflow_folded,
        }
        return json.dumps(payload, separators=(",", ":")).encode("utf-8")

    @classmethod
    def from_json_bytes(cls, raw: bytes) -> "CustomerState":
        d = json.loads(raw.decode("utf-8"))
        ble = CustomerEvent.from_compact(d["ble"]) if d.get("ble") else None
        return cls(
            base_count=int(d["bc"]),
            base_mean=float(d["bm"]),
            base_m2=float(d["bm2"]),
            base_first_ts_ms=None if d.get("bft") is None else int(d["bft"]),
            base_last_event=ble,
            base_merchants=set(d.get("bm_set", [])),
            base_devices=set(d.get("bd_set", [])),
            base_countries=set(d.get("bc_set", [])),
            retained_events=[CustomerEvent.from_compact(x) for x in d.get("ev", [])],
            seen_tx_ids={str(k): int(v) for k, v in d.get("seen", {}).items()},
            max_event_time_ms=None if d.get("max_ts") is None else int(d["max_ts"]),
            overflow_folded=bool(d.get("ovf", False)),
        )


def _window_stats(events: list[CustomerEvent]) -> tuple[int, float, float, float, float, float, float, float]:
    """Return (count, sum, mean, max, min, range, pop_std, cv)."""
    n = len(events)
    if n == 0:
        return (0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    total = 0.0
    mn = events[0].amount
    mx = events[0].amount
    for e in events:
        a = e.amount
        total += a
        if a < mn:
            mn = a
        if a > mx:
            mx = a
    mean = total / n
    if n == 1:
        return (1, total, mean, mx, mn, 0.0, 0.0, 0.0)
    var = sum((e.amount - mean) ** 2 for e in events) / n
    std = math.sqrt(max(var, 0.0))
    cv = (std / mean) if mean > 0.0 else 0.0
    return (n, total, mean, mx, mn, mx - mn, std, cv)


def _count_switches(events: list[CustomerEvent], attr: str) -> int:
    switches = 0
    for i in range(1, len(events)):
        if getattr(events[i], attr) != getattr(events[i - 1], attr):
            switches += 1
    return switches


def _compute_single_feature_row(
    *,
    evt: CustomerEvent,
    meta: dict[str, Any],
    state: CustomerState,
    sorted_history: list[CustomerEvent],
    feat_cfg: FeaturesConfig,
    feature_version: str,
    prev_batch_max_ts_ms: int | None,
    watermark_ms: int,
    late_event_grace_seconds: int,
    processed_at_utc: datetime,
    batch_id: int | None,
) -> dict[str, Any]:
    """Compute all catalog features for one transaction with strict causality."""
    cur_key = evt.sort_key()
    short_ms = feat_cfg.short_window_seconds * 1000
    med_ms = feat_cfg.medium_window_seconds * 1000
    long_ms = feat_cfg.long_window_seconds * 1000
    short_minutes = feat_cfg.short_window_seconds / 60.0

    # Strict causal split:
    # - prior_events: strictly before current tx -> baseline, prev_tx, changes, novelty
    # - win_*: half-open (t - W, t] and <= cur_key -> ZERO future data!
    prior_events: list[CustomerEvent] = []
    win_10m: list[CustomerEvent] = []
    win_10m_prior: list[CustomerEvent] = []
    win_1h: list[CustomerEvent] = []
    win_24h: list[CustomerEvent] = []

    for e in sorted_history:
        ek = e.sort_key()
        if ek > cur_key:
            break
        diff_ms = evt.ts_ms - e.ts_ms
        if diff_ms < long_ms:
            win_24h.append(e)
        if diff_ms < med_ms:
            win_1h.append(e)
        if diff_ms < short_ms:
            win_10m.append(e)
            if ek < cur_key:
                win_10m_prior.append(e)
        if ek < cur_key:
            prior_events.append(e)

    # Window aggregates
    c10, s10, m10, mx10, mn10, r10, sd10, cv10 = _window_stats(win_10m)
    c1h, s1h, m1h, mx1h, _mn1h, _r1h, sd1h, _cv1h = _window_stats(win_1h)
    c24, s24, m24, mx24, _mn24, _r24, sd24, _cv24 = _window_stats(win_24h)

    # Exact causal historical baseline (base Welford snapshot + strictly prior buffered events)
    h_count = state.base_count
    h_mean = state.base_mean
    h_m2 = state.base_m2
    first_ts_ms = state.base_first_ts_ms
    prev_evt = state.base_last_event
    seen_merchants = state.base_merchants
    seen_devices = state.base_devices
    seen_countries = state.base_countries

    prior_m_extra: set[str] = set()
    prior_d_extra: set[str] = set()
    prior_c_extra: set[str] = set()

    for pe in prior_events:
        h_count += 1
        delta = pe.amount - h_mean
        h_mean += delta / h_count
        delta2 = pe.amount - h_mean
        h_m2 += delta * delta2
        if first_ts_ms is None or pe.ts_ms < first_ts_ms:
            first_ts_ms = pe.ts_ms
        if prev_evt is None or pe.sort_key() > prev_evt.sort_key():
            prev_evt = pe
        prior_m_extra.add(pe.merchant_id)
        prior_d_extra.add(pe.device_id)
        prior_c_extra.add(pe.country)

    has_baseline = h_count >= 1
    is_cold_start = h_count < feat_cfg.min_baseline_tx

    hist_amount_mean: float | None = h_mean if has_baseline else None
    hist_amount_std: float | None = math.sqrt(max(h_m2 / h_count, 0.0)) if h_count >= 2 else None

    if has_baseline and hist_amount_mean is not None:
        amount_diff_baseline = evt.amount - hist_amount_mean
        amount_ratio_baseline = (evt.amount / hist_amount_mean) if hist_amount_mean > 0.0 else 1.0
    else:
        amount_diff_baseline = 0.0
        amount_ratio_baseline = 1.0

    if hist_amount_std is not None and hist_amount_std > 1e-9 and hist_amount_mean is not None:
        amount_zscore_baseline = (evt.amount - hist_amount_mean) / hist_amount_std
    else:
        amount_zscore_baseline = 0.0

    # Prior 10m amount ratio
    if win_10m_prior:
        prev_10m_mean = sum(e.amount for e in win_10m_prior) / len(win_10m_prior)
        amount_ratio_10m_prev: float | None = (evt.amount / prev_10m_mean) if prev_10m_mean > 0.0 else None
    else:
        amount_ratio_10m_prev = None

    # Frequency deviation vs historical baseline
    elapsed_s = ((evt.ts_ms - first_ts_ms) / 1000.0) if (has_baseline and first_ts_ms is not None and evt.ts_ms >= first_ts_ms) else 0.0
    if has_baseline:
        elapsed_buckets_10m = max(elapsed_s / float(feat_cfg.short_window_seconds), 1.0)
        baseline_tx_rate_per_10m = h_count / elapsed_buckets_10m
        freq_diff_10m_vs_baseline = c10 - baseline_tx_rate_per_10m
        denom = max(baseline_tx_rate_per_10m, feat_cfg.freq_baseline_floor_per_10m)
        freq_change_ratio_10m = c10 / denom
    else:
        baseline_tx_rate_per_10m = 0.0
        freq_diff_10m_vs_baseline = float(c10)
        freq_change_ratio_10m = 1.0

    # Inter-transaction timing
    if prev_evt is not None:
        seconds_since_prev_tx: float | None = max((evt.ts_ms - prev_evt.ts_ms) / 1000.0, 0.0)
        if has_baseline and elapsed_s > 0.0:
            avg_gap = elapsed_s / h_count
            prev_tx_gap_ratio: float | None = (seconds_since_prev_tx / avg_gap) if avg_gap > 0.0 else None
        else:
            prev_tx_gap_ratio = None
        merchant_changed = int(evt.merchant_id != prev_evt.merchant_id)
        device_changed = int(evt.device_id != prev_evt.device_id)
        country_changed = int(evt.country != prev_evt.country)
        channel_changed = int(evt.channel != prev_evt.channel)
    else:
        seconds_since_prev_tx = None
        prev_tx_gap_ratio = None
        merchant_changed = 0
        device_changed = 0
        country_changed = 0
        channel_changed = 0

    is_new_merchant = int(evt.merchant_id not in seen_merchants and evt.merchant_id not in prior_m_extra)
    is_new_device = int(evt.device_id not in seen_devices and evt.device_id not in prior_d_extra)
    is_new_country = int(evt.country not in seen_countries and evt.country not in prior_c_extra)

    # Diversity signals
    d_m_10m = len({e.merchant_id for e in win_10m})
    d_d_10m = len({e.device_id for e in win_10m})
    d_c_10m = len({e.country for e in win_10m})
    d_ch_10m = len({e.channel for e in win_10m})
    d_m_1h = len({e.merchant_id for e in win_1h})
    d_d_1h = len({e.device_id for e in win_1h})
    d_c_1h = len({e.country for e in win_1h})
    d_m_24h = len({e.merchant_id for e in win_24h})
    d_d_24h = len({e.device_id for e in win_24h})
    d_c_24h = len({e.country for e in win_24h})

    event_dt_utc = datetime.fromtimestamp(evt.ts_ms / 1000.0, tz=timezone.utc)
    hour_utc = event_dt_utc.hour
    dow_utc = event_dt_utc.isoweekday()

    # Streaming arrival/lateness flags (operational metadata, NOT ml_feature)
    if prev_batch_max_ts_ms is not None and evt.ts_ms < prev_batch_max_ts_ms:
        is_out_of_order = True
        lateness_seconds = (prev_batch_max_ts_ms - evt.ts_ms) / 1000.0
    else:
        is_out_of_order = False
        lateness_seconds = 0.0
    is_late_event = is_out_of_order and (lateness_seconds > float(late_event_grace_seconds))
    watermark_utc = datetime.fromtimestamp(watermark_ms / 1000.0, tz=timezone.utc) if watermark_ms > 0 else None

    return {
        "transaction_id": evt.tx_id,
        "event_time": event_dt_utc,
        "event_date": event_dt_utc.date(),
        "customer_id": meta["customer_id"],
        "merchant_id": evt.merchant_id,
        "device_id": evt.device_id,
        "amount": evt.amount,
        "currency": meta["currency"],
        "country": evt.country,
        "channel": evt.channel,
        "schema_version": meta["schema_version"],
        "feature_version": feature_version,
        "source_topic": meta["source_topic"],
        "source_partition": meta["source_partition"],
        "source_offset": meta["source_offset"],
        "ingested_at_utc": meta["ingested_at_utc"],
        "processed_at_utc": processed_at_utc,
        "batch_id": batch_id,
        "event_hour_utc": hour_utc,
        "event_day_of_week_utc": dow_utc,
        "is_weekend_utc": int(dow_utc in (6, 7)),
        "is_night_tx_utc": int(hour_utc in feat_cfg.night_hours_utc),
        "tx_count_10m": c10,
        "tx_amount_sum_10m": s10,
        "tx_amount_mean_10m": m10,
        "tx_amount_max_10m": mx10,
        "tx_amount_min_10m": mn10,
        "tx_amount_range_10m": r10,
        "tx_amount_std_10m": sd10,
        "tx_amount_cv_10m": cv10,
        "tx_velocity_per_min_10m": c10 / short_minutes,
        "amount_velocity_per_min_10m": s10 / short_minutes,
        "seconds_since_prev_tx": seconds_since_prev_tx,
        "tx_count_1h": c1h,
        "tx_amount_sum_1h": s1h,
        "tx_amount_mean_1h": m1h,
        "tx_amount_max_1h": mx1h,
        "tx_amount_std_1h": sd1h,
        "tx_count_24h": c24,
        "tx_amount_sum_24h": s24,
        "tx_amount_mean_24h": m24,
        "tx_amount_max_24h": mx24,
        "tx_amount_std_24h": sd24,
        "hist_tx_count": h_count,
        "has_baseline": has_baseline,
        "is_cold_start": is_cold_start,
        "hist_amount_mean": hist_amount_mean,
        "hist_amount_std": hist_amount_std,
        "amount_diff_baseline": amount_diff_baseline,
        "amount_ratio_baseline": amount_ratio_baseline,
        "amount_zscore_baseline": amount_zscore_baseline,
        "amount_ratio_10m_prev": amount_ratio_10m_prev,
        "baseline_tx_rate_per_10m": baseline_tx_rate_per_10m,
        "freq_diff_10m_vs_baseline": freq_diff_10m_vs_baseline,
        "freq_change_ratio_10m": freq_change_ratio_10m,
        "prev_tx_gap_ratio": prev_tx_gap_ratio,
        "merchant_changed": merchant_changed,
        "device_changed": device_changed,
        "country_changed": country_changed,
        "channel_changed": channel_changed,
        "is_new_merchant": is_new_merchant,
        "is_new_device": is_new_device,
        "is_new_country": is_new_country,
        "merchant_switches_10m": _count_switches(win_10m, "merchant_id"),
        "device_switches_10m": _count_switches(win_10m, "device_id"),
        "distinct_merchants_10m": d_m_10m,
        "distinct_devices_10m": d_d_10m,
        "distinct_countries_10m": d_c_10m,
        "distinct_channels_10m": d_ch_10m,
        "distinct_merchants_1h": d_m_1h,
        "distinct_devices_1h": d_d_1h,
        "distinct_countries_1h": d_c_1h,
        "distinct_merchants_24h": d_m_24h,
        "distinct_devices_24h": d_d_24h,
        "distinct_countries_24h": d_c_24h,
        "merchant_diversity_ratio_10m": d_m_10m / c10,
        "device_diversity_ratio_10m": d_d_10m / c10,
        "is_out_of_order": is_out_of_order,
        "is_late_event": is_late_event,
        "lateness_seconds": lateness_seconds,
        "watermark_utc": watermark_utc,
        "label_field_stripped": bool(meta["label_field_stripped"]),
        "state_overflow_folded": state.overflow_folded,
    }


def _prune_and_fold_state(
    state: CustomerState,
    *,
    watermark_ms: int,
    feat_cfg: FeaturesConfig,
    watermark_delay_ms: int,
    dedup_ttl_ms: int,
) -> None:
    """Evict old buffered events into O(1) Welford base snapshot & bound memory."""
    state.retained_events.sort(key=lambda e: e.sort_key())
    max_window_ms = feat_cfg.max_window_seconds * 1000

    # Fold events guaranteed to be older than any future in-watermark event's longest window
    if watermark_ms > 0:
        fold_cutoff = watermark_ms - max_window_ms
        if fold_cutoff > 0:
            keep: list[CustomerEvent] = []
            for e in state.retained_events:
                if e.ts_ms <= fold_cutoff:
                    state.welford_add_base(e, feat_cfg.max_known_entities_per_customer)
                else:
                    keep.append(e)
            state.retained_events = keep
    elif state.max_event_time_ms is not None:
        # Batch mode / batch 0: keep only what can impact the latest event + watermark margin
        fold_cutoff = state.max_event_time_ms - max_window_ms - watermark_delay_ms
        keep = []
        for e in state.retained_events:
            if e.ts_ms <= fold_cutoff:
                state.welford_add_base(e, feat_cfg.max_known_entities_per_customer)
            else:
                keep.append(e)
        state.retained_events = keep

    # Hard cap to protect JVM/Python memory during extreme bursts
    if len(state.retained_events) > feat_cfg.max_retained_events_per_customer:
        excess = len(state.retained_events) - feat_cfg.max_retained_events_per_customer
        for e in state.retained_events[:excess]:
            state.welford_add_base(e, feat_cfg.max_known_entities_per_customer)
        state.retained_events = state.retained_events[excess:]
        state.overflow_folded = True

    # Prune seen_tx_ids outside dedup retention TTL
    if watermark_ms > 0 and dedup_ttl_ms > 0:
        seen_cutoff = watermark_ms - dedup_ttl_ms
        if seen_cutoff > 0:
            state.seen_tx_ids = {tid: ts for tid, ts in state.seen_tx_ids.items() if ts >= seen_cutoff}


def process_customer_events(
    *,
    state: CustomerState | None,
    incoming: list[tuple[CustomerEvent, dict[str, Any]]],
    feat_cfg: FeaturesConfig,
    feature_version: str = FEATURE_VERSION,
    watermark_ms: int = 0,
    watermark_delay_ms: int = 120_000,
    dedup_ttl_ms: int = 86_400_000,
    late_event_grace_seconds: int = 0,
    processed_at_utc: datetime | None = None,
    batch_id: int | None = None,
    track_out_of_order: bool = True,
    prune_state: bool = True,
) -> tuple[list[dict[str, Any]], CustomerState, dict[str, int]]:
    """Process one customer's micro-batch (or full batch) deterministically.

    Returns (output_feature_rows, updated_state, counters).
    """
    st = state if state is not None else CustomerState()
    proc_dt = (processed_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    counters = {"received": len(incoming), "emitted": 0, "duplicates_dropped": 0, "late_dropped_by_watermark": 0}

    prev_batch_max_ts_ms = st.max_event_time_ms if track_out_of_order else None

    # Sort incoming deterministically for tie-break stability
    incoming_sorted = sorted(incoming, key=lambda pair: pair[0].sort_key())

    accepted: list[tuple[CustomerEvent, dict[str, Any]]] = []
    for evt, meta in incoming_sorted:
        if watermark_ms > 0 and evt.ts_ms < watermark_ms:
            counters["late_dropped_by_watermark"] += 1
            continue
        if evt.tx_id in st.seen_tx_ids:
            counters["duplicates_dropped"] += 1
            continue
        st.seen_tx_ids[evt.tx_id] = evt.ts_ms
        st.retained_events.append(evt)
        accepted.append((evt, meta))

    if not accepted:
        if prune_state:
            _prune_and_fold_state(
                st,
                watermark_ms=watermark_ms,
                feat_cfg=feat_cfg,
                watermark_delay_ms=watermark_delay_ms,
                dedup_ttl_ms=dedup_ttl_ms,
            )
        return [], st, counters

    # Sort full retained history once so every event gets exact causal slices
    st.retained_events.sort(key=lambda e: e.sort_key())

    out_rows: list[dict[str, Any]] = []
    for evt, meta in accepted:
        row = _compute_single_feature_row(
            evt=evt,
            meta=meta,
            state=st,
            sorted_history=st.retained_events,
            feat_cfg=feat_cfg,
            feature_version=feature_version,
            prev_batch_max_ts_ms=prev_batch_max_ts_ms,
            watermark_ms=watermark_ms,
            late_event_grace_seconds=late_event_grace_seconds,
            processed_at_utc=proc_dt,
            batch_id=batch_id,
        )
        out_rows.append(row)
        if st.max_event_time_ms is None or evt.ts_ms > st.max_event_time_ms:
            st.max_event_time_ms = evt.ts_ms

    counters["emitted"] = len(out_rows)

    if prune_state:
        _prune_and_fold_state(
            st,
            watermark_ms=watermark_ms,
            feat_cfg=feat_cfg,
            watermark_delay_ms=watermark_delay_ms,
            dedup_ttl_ms=dedup_ttl_ms,
        )
    return out_rows, st, counters
