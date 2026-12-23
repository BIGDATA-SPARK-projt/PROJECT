"""Single source of truth for Haitham online/batch features (v1.0.0).

Every column emitted on `transactions-features` and persisted in the Parquet
`features` zone is defined here with exact type, formula, window boundary,
cold-start/null policy, availability, freshness, anti-leakage guarantee, and
whether it is safe as an ML model input (`ml_feature=True`).

CRITICAL: `is_fraud` is NEVER listed here and is forbidden in inference.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path

from fraud_streaming import FEATURE_VERSION, SCHEMA_VERSION


@dataclass(frozen=True)
class FeatureSpec:
    name: str
    spark_type: str              # string | int | long | double | boolean | timestamp | date
    json_type: str               # string | integer | number | boolean
    nullable: bool
    group: str                   # identifier | provenance | temporal_context | window_10m | window_1h | window_24h | baseline | diversity | streaming_meta
    window: str                  # e.g. "(t-10m, t]", "strict < t", "event", "n/a"
    definition: str
    formula: str
    null_policy: str
    availability: str            # "online_and_batch" | "online_only_meta"
    freshness: str               # e.g. "per-transaction (micro-batch trigger)"
    ml_feature: bool
    uses_future_data: bool = False


FEATURE_CATALOG: tuple[FeatureSpec, ...] = (
    # --- Identifiers & transaction attributes ---
    FeatureSpec("transaction_id", "string", "string", False, "identifier", "event", "Unique transaction identifier.", "canonical field", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("event_time", "timestamp", "string", False, "identifier", "event", "UTC event timestamp from source system.", "ISO-8601 UTC", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("event_date", "date", "string", False, "identifier", "event", "UTC calendar date derived from event_time (Parquet partition key).", "to_date(event_time)", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("customer_id", "string", "string", False, "identifier", "event", "Customer account identifier (Kafka partition key & state key).", "canonical field", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("merchant_id", "string", "string", False, "identifier", "event", "Merchant identifier.", "canonical field", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("device_id", "string", "string", False, "identifier", "event", "Device/terminal identifier.", "canonical field", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("amount", "double", "number", False, "identifier", "event", "Transaction amount in explicit currency (> 0).", "canonical field", "not null", "online_and_batch", "real-time", True),
    FeatureSpec("currency", "string", "string", False, "identifier", "event", "ISO-4217 currency code (e.g. EUR, USD, MAD).", "upper(trim(currency))", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("country", "string", "string", False, "identifier", "event", "Transaction country or normalized location alias.", "coalesce(country, location)", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("channel", "string", "string", False, "identifier", "event", "Payment channel (CARD, ONLINE, POS, ATM, MOBILE, WIRE, TRANSFER, OTHER).", "upper(trim(channel))", "not null", "online_and_batch", "real-time", False),

    # --- Versioning & provenance ---
    FeatureSpec("schema_version", "string", "string", False, "provenance", "n/a", "Canonical raw input event schema version.", f"'{SCHEMA_VERSION}'", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("feature_version", "string", "string", False, "provenance", "n/a", "Feature catalog/definition version for parity tracking.", f"'{FEATURE_VERSION}'", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("source_topic", "string", "string", False, "provenance", "n/a", "Source Kafka topic or file_json tag.", "Kafka metadata.topic", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("source_partition", "int", "integer", True, "provenance", "n/a", "Source Kafka partition.", "Kafka metadata.partition", "null for file_json", "online_and_batch", "real-time", False),
    FeatureSpec("source_offset", "long", "integer", True, "provenance", "n/a", "Source Kafka offset.", "Kafka metadata.offset", "null for file_json", "online_and_batch", "real-time", False),
    FeatureSpec("ingested_at_utc", "timestamp", "string", False, "provenance", "n/a", "UTC timestamp when event was ingested/received by streaming validator.", "coalesce(ingested_at, kafka_ts, now_utc)", "not null", "online_only_meta", "real-time", False),
    FeatureSpec("processed_at_utc", "timestamp", "string", False, "provenance", "n/a", "UTC timestamp when features were emitted.", "processing clock UTC", "not null", "online_only_meta", "real-time", False),
    FeatureSpec("batch_id", "long", "integer", True, "provenance", "n/a", "Spark micro-batch identifier for idempotency & lineage (null in batch job).", "foreachBatch batch_id", "null in batch mode", "online_only_meta", "real-time", False),

    # --- Temporal context (UTC, strictly from event_time) ---
    FeatureSpec("event_hour_utc", "int", "integer", False, "temporal_context", "event", "Hour of day in UTC [0..23].", "hour(event_time_utc)", "not null", "online_and_batch", "real-time", True),
    FeatureSpec("event_day_of_week_utc", "int", "integer", False, "temporal_context", "event", "ISO day of week in UTC (1=Monday .. 7=Sunday).", "isoweekday(event_time_utc)", "not null", "online_and_batch", "real-time", True),
    FeatureSpec("is_weekend_utc", "int", "integer", False, "temporal_context", "event", "1 if Saturday or Sunday in UTC else 0.", "int(dow in (6, 7))", "not null", "online_and_batch", "real-time", True),
    FeatureSpec("is_night_tx_utc", "int", "integer", False, "temporal_context", "event", "1 if event_hour_utc is in configured night hours [0..5] else 0.", "int(hour in night_hours_utc)", "not null", "online_and_batch", "real-time", True),

    # --- Primary sliding window: 10 minutes (trailing half-open (t-10m, t], causal) ---
    FeatureSpec("tx_count_10m", "int", "integer", False, "window_10m", "(t-10m, t]", "Number of customer transactions in trailing 10 minutes including current tx.", "count(e: t-600s < e.t <= t)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_sum_10m", "double", "number", False, "window_10m", "(t-10m, t]", "Cumulative amount spent by customer in trailing 10 minutes.", "sum(e.amount)", "not null (>0)", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_mean_10m", "double", "number", False, "window_10m", "(t-10m, t]", "Mean transaction amount in trailing 10 minutes.", "sum_10m / count_10m", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_max_10m", "double", "number", False, "window_10m", "(t-10m, t]", "Maximum transaction amount in trailing 10 minutes.", "max(e.amount)", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_min_10m", "double", "number", False, "window_10m", "(t-10m, t]", "Minimum transaction amount in trailing 10 minutes.", "min(e.amount)", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_range_10m", "double", "number", False, "window_10m", "(t-10m, t]", "Amount dispersion range in trailing 10 minutes.", "max_10m - min_10m", "0.0 when count==1", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_std_10m", "double", "number", False, "window_10m", "(t-10m, t]", "Population standard deviation of amounts in trailing 10 minutes.", "sqrt(mean((x - mean_10m)^2))", "0.0 when count==1", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_cv_10m", "double", "number", False, "window_10m", "(t-10m, t]", "Coefficient of variation (relative dispersion) in trailing 10 minutes.", "std_10m / mean_10m", "0.0 when count==1 or mean<=0", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_velocity_per_min_10m", "double", "number", False, "window_10m", "(t-10m, t]", "Transaction frequency velocity over trailing 10 minutes.", "tx_count_10m / 10.0", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("amount_velocity_per_min_10m", "double", "number", False, "window_10m", "(t-10m, t]", "Spend velocity (amount per minute) over trailing 10 minutes.", "tx_amount_sum_10m / 10.0", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("seconds_since_prev_tx", "double", "number", True, "window_10m", "strict < t", "Elapsed seconds since the customer's immediately preceding transaction.", "(t - prev_t) / 1000.0", "null on first transaction (impute with median/sentinel in ML)", "online_and_batch", "per-transaction", True),

    # --- Secondary sliding window: 1 hour ---
    FeatureSpec("tx_count_1h", "int", "integer", False, "window_1h", "(t-1h, t]", "Number of customer transactions in trailing 1 hour including current tx.", "count(e: t-3600s < e.t <= t)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_sum_1h", "double", "number", False, "window_1h", "(t-1h, t]", "Cumulative amount in trailing 1 hour.", "sum(e.amount)", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_mean_1h", "double", "number", False, "window_1h", "(t-1h, t]", "Mean transaction amount in trailing 1 hour.", "sum_1h / count_1h", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_max_1h", "double", "number", False, "window_1h", "(t-1h, t]", "Maximum transaction amount in trailing 1 hour.", "max(e.amount)", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_std_1h", "double", "number", False, "window_1h", "(t-1h, t]", "Population standard deviation of amounts in trailing 1 hour.", "sqrt(mean((x - mean_1h)^2))", "0.0 when count==1", "online_and_batch", "per-transaction", True),

    # --- Long sliding window: 24 hours ---
    FeatureSpec("tx_count_24h", "int", "integer", False, "window_24h", "(t-24h, t]", "Number of customer transactions in trailing 24 hours including current tx.", "count(e: t-86400s < e.t <= t)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_sum_24h", "double", "number", False, "window_24h", "(t-24h, t]", "Cumulative amount in trailing 24 hours.", "sum(e.amount)", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_mean_24h", "double", "number", False, "window_24h", "(t-24h, t]", "Mean transaction amount in trailing 24 hours.", "sum_24h / count_24h", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_max_24h", "double", "number", False, "window_24h", "(t-24h, t]", "Maximum transaction amount in trailing 24 hours.", "max(e.amount)", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("tx_amount_std_24h", "double", "number", False, "window_24h", "(t-24h, t]", "Population standard deviation of amounts in trailing 24 hours.", "sqrt(mean((x - mean_24h)^2))", "0.0 when count==1", "online_and_batch", "per-transaction", True),

    # --- Individual behavioral deviation & baseline (STRICTLY < t, excluding current tx!) ---
    FeatureSpec("hist_tx_count", "long", "integer", False, "baseline", "strict < t", "Total prior transactions seen for this customer before current tx.", "Welford prior count", "0 on first transaction", "online_and_batch", "per-transaction", True),
    FeatureSpec("has_baseline", "boolean", "boolean", False, "baseline", "strict < t", "True if customer has at least 1 prior transaction.", "hist_tx_count >= 1", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("is_cold_start", "boolean", "boolean", False, "baseline", "strict < t", "True if hist_tx_count < min_baseline_tx (configured default 3).", "hist_tx_count < min_baseline_tx", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("hist_amount_mean", "double", "number", True, "baseline", "strict < t", "Historical mean amount across prior transactions (Welford online).", "Welford mean(< t)", "null when hist_tx_count==0", "online_and_batch", "per-transaction", True),
    FeatureSpec("hist_amount_std", "double", "number", True, "baseline", "strict < t", "Historical population std across prior transactions (Welford online).", "sqrt(m2 / hist_tx_count)", "null when hist_tx_count < 2", "online_and_batch", "per-transaction", True),
    FeatureSpec("amount_diff_baseline", "double", "number", False, "baseline", "strict < t", "Current amount minus historical baseline mean.", "amount - hist_amount_mean", "0.0 when hist_tx_count==0", "online_and_batch", "per-transaction", True),
    FeatureSpec("amount_ratio_baseline", "double", "number", False, "baseline", "strict < t", "Current amount divided by historical baseline mean.", "amount / hist_amount_mean", "1.0 when hist_tx_count==0", "online_and_batch", "per-transaction", True),
    FeatureSpec("amount_zscore_baseline", "double", "number", False, "baseline", "strict < t", "Standardized deviation of current amount from customer's historical baseline.", "(amount - hist_amount_mean) / hist_amount_std", "0.0 when hist_tx_count < 2 or std <= 1e-9", "online_and_batch", "per-transaction", True),
    FeatureSpec("amount_ratio_10m_prev", "double", "number", True, "baseline", "(t-10m, t)", "Current amount divided by mean of strictly prior transactions in trailing 10 minutes.", "amount / mean(prev 10m)", "null when no prior tx in 10m", "online_and_batch", "per-transaction", True),
    FeatureSpec("baseline_tx_rate_per_10m", "double", "number", False, "baseline", "strict < t", "Historical average transaction frequency per 10-minute bucket (min 1 bucket elapsed).", "hist_tx_count / max(elapsed_s / 600, 1.0)", "0.0 when hist_tx_count==0", "online_and_batch", "per-transaction", True),
    FeatureSpec("freq_diff_10m_vs_baseline", "double", "number", False, "baseline", "(t-10m, t] vs < t", "Difference between current 10m count and historical 10m rate.", "tx_count_10m - baseline_tx_rate_per_10m", "not null", "online_and_batch", "per-transaction", True),
    FeatureSpec("freq_change_ratio_10m", "double", "number", False, "baseline", "(t-10m, t] vs < t", "Ratio of current 10m count to historical 10m rate (floored denominator 0.1).", "tx_count_10m / max(baseline_tx_rate_per_10m, floor)", "1.0 when hist_tx_count==0", "online_and_batch", "per-transaction", True),
    FeatureSpec("prev_tx_gap_ratio", "double", "number", True, "baseline", "strict < t", "Gap since previous tx relative to historical mean inter-tx gap (<1 = faster than usual).", "seconds_since_prev_tx / (elapsed_s / hist_tx_count)", "null on first tx or zero elapsed", "online_and_batch", "per-transaction", True),
    FeatureSpec("merchant_changed", "int", "integer", False, "baseline", "strict < t", "1 if merchant_id differs from immediately preceding transaction else 0.", "int(prev exists and merchant_id != prev.merchant_id)", "0 on first transaction", "online_and_batch", "per-transaction", True),
    FeatureSpec("device_changed", "int", "integer", False, "baseline", "strict < t", "1 if device_id differs from immediately preceding transaction else 0.", "int(prev exists and device_id != prev.device_id)", "0 on first transaction", "online_and_batch", "per-transaction", True),
    FeatureSpec("country_changed", "int", "integer", False, "baseline", "strict < t", "1 if country differs from immediately preceding transaction else 0.", "int(prev exists and country != prev.country)", "0 on first transaction", "online_and_batch", "per-transaction", True),
    FeatureSpec("channel_changed", "int", "integer", False, "baseline", "strict < t", "1 if channel differs from immediately preceding transaction else 0.", "int(prev exists and channel != prev.channel)", "0 on first transaction", "online_and_batch", "per-transaction", True),
    FeatureSpec("is_new_merchant", "int", "integer", False, "baseline", "strict < t", "1 if merchant_id was never seen before in customer's retained/base history else 0.", "int(merchant_id not in prior_merchants)", "1 on first transaction", "online_and_batch", "per-transaction", True),
    FeatureSpec("is_new_device", "int", "integer", False, "baseline", "strict < t", "1 if device_id was never seen before in customer's retained/base history else 0.", "int(device_id not in prior_devices)", "1 on first transaction", "online_and_batch", "per-transaction", True),
    FeatureSpec("is_new_country", "int", "integer", False, "baseline", "strict < t", "1 if country was never seen before in customer's retained/base history else 0.", "int(country not in prior_countries)", "1 on first transaction", "online_and_batch", "per-transaction", True),
    FeatureSpec("merchant_switches_10m", "int", "integer", False, "baseline", "(t-10m, t]", "Number of consecutive merchant changes within trailing 10-minute window.", "sum(m[i] != m[i-1] in 10m)", "0 when count <= 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("device_switches_10m", "int", "integer", False, "baseline", "(t-10m, t]", "Number of consecutive device changes within trailing 10-minute window.", "sum(d[i] != d[i-1] in 10m)", "0 when count <= 1", "online_and_batch", "per-transaction", True),

    # --- Diversity signals (strictly causal, zero future leakage) ---
    FeatureSpec("distinct_merchants_10m", "int", "integer", False, "diversity", "(t-10m, t]", "Exact distinct merchants used by customer in trailing 10 minutes.", "nunique(merchant_id in 10m)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("distinct_devices_10m", "int", "integer", False, "diversity", "(t-10m, t]", "Exact distinct devices used by customer in trailing 10 minutes.", "nunique(device_id in 10m)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("distinct_countries_10m", "int", "integer", False, "diversity", "(t-10m, t]", "Exact distinct countries used by customer in trailing 10 minutes.", "nunique(country in 10m)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("distinct_channels_10m", "int", "integer", False, "diversity", "(t-10m, t]", "Exact distinct channels used by customer in trailing 10 minutes.", "nunique(channel in 10m)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("distinct_merchants_1h", "int", "integer", False, "diversity", "(t-1h, t]", "Exact distinct merchants in trailing 1 hour.", "nunique(merchant_id in 1h)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("distinct_devices_1h", "int", "integer", False, "diversity", "(t-1h, t]", "Exact distinct devices in trailing 1 hour.", "nunique(device_id in 1h)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("distinct_countries_1h", "int", "integer", False, "diversity", "(t-1h, t]", "Exact distinct countries in trailing 1 hour.", "nunique(country in 1h)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("distinct_merchants_24h", "int", "integer", False, "diversity", "(t-24h, t]", "Exact distinct merchants in trailing 24 hours.", "nunique(merchant_id in 24h)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("distinct_devices_24h", "int", "integer", False, "diversity", "(t-24h, t]", "Exact distinct devices in trailing 24 hours.", "nunique(device_id in 24h)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("distinct_countries_24h", "int", "integer", False, "diversity", "(t-24h, t]", "Exact distinct countries in trailing 24 hours.", "nunique(country in 24h)", "min 1", "online_and_batch", "per-transaction", True),
    FeatureSpec("merchant_diversity_ratio_10m", "double", "number", False, "diversity", "(t-10m, t]", "Fraction of trailing 10m transactions at distinct merchants.", "distinct_merchants_10m / tx_count_10m", "1.0 when count==1", "online_and_batch", "per-transaction", True),
    FeatureSpec("device_diversity_ratio_10m", "double", "number", False, "diversity", "(t-10m, t]", "Fraction of trailing 10m transactions on distinct devices.", "distinct_devices_10m / tx_count_10m", "1.0 when count==1", "online_and_batch", "per-transaction", True),

    # --- Streaming operational metadata (NOT ML features!) ---
    FeatureSpec("is_out_of_order", "boolean", "boolean", False, "streaming_meta", "arrival", "True if event_time < previously observed max event_time for this customer.", "event_time_ms < prev_max_ts_ms", "False in batch mode", "online_only_meta", "per-transaction", False),
    FeatureSpec("is_late_event", "boolean", "boolean", False, "streaming_meta", "arrival", "True if out-of-order past configured late_event_grace_seconds.", "lateness_seconds > grace", "False in batch mode", "online_only_meta", "per-transaction", False),
    FeatureSpec("lateness_seconds", "double", "number", False, "streaming_meta", "arrival", "Seconds behind customer's previously observed max event_time (>= 0).", "max(0, (prev_max_ts_ms - event_time_ms) / 1000)", "0.0 for on-time / batch", "online_only_meta", "per-transaction", False),
    FeatureSpec("watermark_utc", "timestamp", "string", True, "streaming_meta", "arrival", "Active Spark global watermark UTC at processing time.", "state.getCurrentWatermarkMs()", "null on batch 0 or batch mode", "online_only_meta", "micro-batch", False),
    FeatureSpec("label_field_stripped", "boolean", "boolean", False, "streaming_meta", "n/a", "True if raw input carried is_fraud and validator stripped it (anti-leakage audit).", "validator flag", "not null", "online_and_batch", "real-time", False),
    FeatureSpec("state_overflow_folded", "boolean", "boolean", False, "streaming_meta", "n/a", "True if customer history exceeded max_retained_events_per_customer and oldest events were folded into base stats.", "state buffer overflow guard", "not null", "online_and_batch", "per-transaction", False),
)


def feature_names() -> list[str]:
    return [f.name for f in FEATURE_CATALOG]


def ml_feature_names() -> list[str]:
    return [f.name for f in FEATURE_CATALOG if f.ml_feature]


def parity_feature_names() -> list[str]:
    """Columns guaranteed identical between batch and online streaming execution."""
    return [f.name for f in FEATURE_CATALOG if f.availability == "online_and_batch"]


def build_json_schema() -> dict:
    properties: dict[str, dict] = {}
    required: list[str] = []
    for spec in FEATURE_CATALOG:
        prop: dict = {
            "description": f"{spec.definition} Window: {spec.window}. Formula: {spec.formula}.",
        }
        if spec.nullable:
            prop["type"] = [spec.json_type, "null"]
        else:
            prop["type"] = spec.json_type
            required.append(spec.name)
        if spec.spark_type in {"timestamp", "date"}:
            prop["format"] = "date-time" if spec.spark_type == "timestamp" else "date"
        properties[spec.name] = prop

    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://github.com/BIGDATA-SPARK-projt/PROJECT/schemas/transaction_features_v1.schema.json",
        "title": f"Normalized Real-Time Fraud Features v{FEATURE_VERSION}",
        "description": (
            "Output contract published by Haitham on Kafka topic transactions-features "
            "and Parquet zone features/. Strictly causal (no future data) and NEVER contains is_fraud."
        ),
        "type": "object",
        "required": required,
        "properties": properties,
        "not": {"required": ["is_fraud"]},
        "additionalProperties": False,
    }


def build_catalog_json() -> dict:
    return {
        "feature_version": FEATURE_VERSION,
        "schema_version": SCHEMA_VERSION,
        "total_columns": len(FEATURE_CATALOG),
        "ml_feature_count": len(ml_feature_names()),
        "forbidden_fields": ["is_fraud"],
        "window_boundary_convention": "Trailing half-open (t - W, t] for windows & diversity; strict < t for baseline, prev-tx, change & novelty flags. Deterministic tie-breaker: (event_time_ms, transaction_id).",
        "features": [asdict(spec) for spec in FEATURE_CATALOG],
    }


def build_catalog_markdown() -> str:
    lines = [
        f"# Catalogue de Features — Haitham (v{FEATURE_VERSION})",
        "",
        f"- **Version des features** : `{FEATURE_VERSION}`",
        f"- **Version du schéma d'entrée** : `{SCHEMA_VERSION}`",
        f"- **Nombre total de colonnes publiées** : `{len(FEATURE_CATALOG)}`",
        f"- **Nombre de features ML (`ml_feature=true`)** : `{len(ml_feature_names())}`",
        "- **Champ interdit (anti-fuite)** : `is_fraud` (supprimé dès la validation, jamais publié ni dans `curated`, ni dans `features`, ni sur `transactions-features`).",
        "- **Convention de bornes temporelles** :",
        "  - Fenêtres glissantes & diversité : semi-ouvertes à gauche `(t - W, t]` (inclut la transaction courante, aucune donnée future).",
        "  - Baseline historique, écarts, `prev_tx`, changements & nouveautés : strictement antérieures (`< (t, transaction_id)`) pour éviter qu'une fraude massive ne masque son propre écart.",
        "  - Départage déterministe des timestamps égaux : `(event_time_ms, transaction_id)`.",
        "- **Parité batch/online** : les jobs streaming et batch appellent exactement le même moteur pur Python (`src/fraud_streaming/feature_engine.py`).",
        "- **Source unique de vérité** : généré automatiquement par `scripts/export_feature_catalog.py` depuis `src/fraud_streaming/feature_catalog.py`.",
        "",
        "| Colonne | Type Spark | Groupe | Fenêtre | ML | Disponibilité | Fraîcheur | Formule | Politique null / cold-start | Description |",
        "| --- | --- | --- | --- | :---: | --- | --- | --- | --- | --- |",
    ]
    for s in FEATURE_CATALOG:
        ml_badge = "oui" if s.ml_feature else "non"
        lines.append(
            f"| `{s.name}` | `{s.spark_type}` | `{s.group}` | `{s.window}` | {ml_badge} | `{s.availability}` | {s.freshness} | `{s.formula}` | {s.null_policy} | {s.definition} |"
        )
    lines.append("")
    return "\n".join(lines)


def export_catalog(docs_dir: str | Path, schemas_dir: str | Path) -> None:
    docs_path = Path(docs_dir)
    schemas_path = Path(schemas_dir)
    docs_path.mkdir(parents=True, exist_ok=True)
    schemas_path.mkdir(parents=True, exist_ok=True)

    (docs_path / "feature_catalog.json").write_text(
        json.dumps(build_catalog_json(), indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    (docs_path / "feature_catalog.md").write_text(
        build_catalog_markdown(),
        encoding="utf-8",
    )
    (schemas_path / "transaction_features_v1.schema.json").write_text(
        json.dumps(build_json_schema(), indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
