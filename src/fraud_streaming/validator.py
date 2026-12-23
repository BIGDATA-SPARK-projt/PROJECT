"""Non-blocking contract validator, anti-leakage stripper, and DLQ formatter."""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from fraud_streaming.config import ValidationConfig

_REQUIRED_ID_FIELDS = ("transaction_id", "customer_id", "merchant_id", "device_id")
_LABEL_FIELDS = ("is_fraud", "fraud_label", "label")
_ISO_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"Non-standard JSON numeric constant rejected: {token}")


def parse_utc_timestamp(value: Any) -> datetime:
    """Strictly parse ISO-8601 timestamp string into timezone-aware UTC datetime."""
    if not isinstance(value, str):
        raise ValueError(f"event_time must be string ISO-8601, got {type(value).__name__}")
    text = value.strip()
    if not text:
        raise ValueError("event_time is blank")
    if _ISO_DATE_ONLY_RE.match(text):
        raise ValueError(f"event_time missing time component: {text!r}")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _deterministic_error_id(
    source_topic: str,
    source_partition: int | None,
    source_offset: int | None,
    raw_payload: str | None,
    detected_at_iso: str,
) -> str:
    seed = f"{source_topic}|{source_partition}|{source_offset}|{raw_payload or ''}|{'' if source_offset is not None else detected_at_iso}"
    return "err-" + hashlib.sha256(seed.encode("utf-8", errors="replace")).hexdigest()[:24]


def _build_invalid_record(
    *,
    error_code: str,
    error_reasons: list[str],
    raw_payload: str | None,
    raw_key: str | None,
    transaction_id: str | None,
    source_topic: str,
    source_partition: int | None,
    source_offset: int | None,
    kafka_timestamp: datetime | None,
    detected_at_utc: datetime,
    schema_version: str,
) -> dict[str, Any]:
    return {
        "is_valid": False,
        "transaction_id": transaction_id,
        "event_time": None,
        "event_date": None,
        "customer_id": None,
        "merchant_id": None,
        "device_id": None,
        "amount": None,
        "currency": None,
        "country": None,
        "channel": None,
        "schema_version": schema_version,
        "source_topic": source_topic,
        "source_partition": source_partition,
        "source_offset": source_offset,
        "kafka_timestamp": kafka_timestamp,
        "ingested_at_utc": None,
        "label_field_stripped": False,
        "error_id": _deterministic_error_id(
            source_topic, source_partition, source_offset, raw_payload, detected_at_utc.isoformat()
        ),
        "error_code": error_code if len(set(r.split(":")[0] for r in error_reasons)) == 1 else "MULTIPLE_VALIDATION_ERRORS",
        "error_reasons": error_reasons,
        "raw_payload": raw_payload,
        "raw_key": raw_key,
        "detected_at_utc": detected_at_utc,
    }


def validate_raw_record(
    raw_payload: str | None,
    raw_key: str | None,
    source_topic: str,
    source_partition: int | None,
    source_offset: int | None,
    kafka_timestamp: datetime | None,
    val_cfg: ValidationConfig,
    supported_schema_versions: list[str],
    default_schema_version: str = "1.0",
    reference_now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Validate one raw JSON transaction record without raising exceptions.

    Returns a dictionary matching VALIDATOR_OUTPUT_SCHEMA.
    Strips `is_fraud` (and known label aliases) so labels NEVER leak downstream.
    """
    now_utc = (reference_now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if kafka_timestamp is not None and kafka_timestamp.tzinfo is None:
        kafka_timestamp = kafka_timestamp.replace(tzinfo=timezone.utc)

    if raw_payload is None or not str(raw_payload).strip():
        return _build_invalid_record(
            error_code="JSON_PARSE_ERROR",
            error_reasons=["JSON_PARSE_ERROR: empty or null payload"],
            raw_payload=raw_payload,
            raw_key=raw_key,
            transaction_id=None,
            source_topic=source_topic,
            source_partition=source_partition,
            source_offset=source_offset,
            kafka_timestamp=kafka_timestamp,
            detected_at_utc=now_utc,
            schema_version=default_schema_version,
        )

    try:
        obj = json.loads(raw_payload, parse_constant=_reject_json_constant)
    except Exception as exc:
        return _build_invalid_record(
            error_code="JSON_PARSE_ERROR",
            error_reasons=[f"JSON_PARSE_ERROR: {exc}"],
            raw_payload=raw_payload,
            raw_key=raw_key,
            transaction_id=None,
            source_topic=source_topic,
            source_partition=source_partition,
            source_offset=source_offset,
            kafka_timestamp=kafka_timestamp,
            detected_at_utc=now_utc,
            schema_version=default_schema_version,
        )

    if not isinstance(obj, dict):
        return _build_invalid_record(
            error_code="JSON_PARSE_ERROR",
            error_reasons=[f"JSON_PARSE_ERROR: expected JSON object, got {type(obj).__name__}"],
            raw_payload=raw_payload,
            raw_key=raw_key,
            transaction_id=None,
            source_topic=source_topic,
            source_partition=source_partition,
            source_offset=source_offset,
            kafka_timestamp=kafka_timestamp,
            detected_at_utc=now_utc,
            schema_version=default_schema_version,
        )

    # Anti-leakage: strip any label fields immediately before doing anything else
    label_field_stripped = False
    if val_cfg.strip_label_field:
        for lbl in _LABEL_FIELDS:
            if lbl in obj:
                del obj[lbl]
                label_field_stripped = True

    errors: list[str] = []
    primary_code = ""

    def add_error(code: str, msg: str) -> None:
        nonlocal primary_code
        if not primary_code:
            primary_code = code
        errors.append(f"{code}: {msg}")

    # Schema version check
    schema_version = str(obj.get("schema_version", default_schema_version)).strip()
    if not schema_version:
        schema_version = default_schema_version
    if schema_version not in supported_schema_versions:
        add_error("UNSUPPORTED_SCHEMA_VERSION", f"version={schema_version!r} not in {supported_schema_versions}")

    # Required identifiers
    ids: dict[str, str | None] = {}
    for field_name in _REQUIRED_ID_FIELDS:
        raw_val = obj.get(field_name)
        if raw_val is None or not isinstance(raw_val, str) or not raw_val.strip():
            add_error("MISSING_REQUIRED_FIELD", f"{field_name} must be a non-empty string")
            ids[field_name] = None
        else:
            cleaned = raw_val.strip()
            if len(cleaned) > 128:
                add_error("MISSING_REQUIRED_FIELD", f"{field_name} exceeds max length 128")
                ids[field_name] = None
            else:
                ids[field_name] = cleaned

    # event_time (UTC + impossible date check)
    event_time_utc: datetime | None = None
    if obj.get("event_time") is None:
        add_error("MISSING_REQUIRED_FIELD", "event_time is required")
    else:
        try:
            event_time_utc = parse_utc_timestamp(obj.get("event_time"))
            if event_time_utc.year < val_cfg.min_year_utc:
                add_error("IMPOSSIBLE_DATE", f"event_time year {event_time_utc.year} < {val_cfg.min_year_utc}")
            else:
                # Reference upper bound uses max(now_utc, kafka_timestamp) to tolerate clock drift
                ref_dt = now_utc
                if kafka_timestamp is not None and kafka_timestamp > ref_dt:
                    ref_dt = kafka_timestamp
                skew_s = (event_time_utc - ref_dt).total_seconds()
                if skew_s > val_cfg.max_future_skew_seconds:
                    add_error(
                        "IMPOSSIBLE_DATE",
                        f"event_time is {skew_s:.1f}s in the future (> {val_cfg.max_future_skew_seconds}s allowed)",
                    )
        except Exception as exc:
            add_error("INVALID_EVENT_TIME", str(exc))

    # amount (must be finite numeric > 0 and <= max_amount; reject booleans!)
    amount: float | None = None
    raw_amount = obj.get("amount")
    if raw_amount is None:
        add_error("MISSING_REQUIRED_FIELD", "amount is required")
    elif isinstance(raw_amount, bool) or not isinstance(raw_amount, (int, float)):
        add_error("INVALID_AMOUNT", f"amount must be numeric, got {type(raw_amount).__name__}")
    else:
        amount_f = float(raw_amount)
        if not math.isfinite(amount_f):
            add_error("INVALID_AMOUNT", f"amount must be finite, got {raw_amount!r}")
        elif amount_f < val_cfg.min_amount:
            add_error("INVALID_AMOUNT", f"amount {amount_f} < min_amount {val_cfg.min_amount}")
        elif amount_f > val_cfg.max_amount:
            add_error("INVALID_AMOUNT", f"amount {amount_f} > max_amount {val_cfg.max_amount}")
        else:
            amount = amount_f

    # currency (ISO-4217 uppercase 3 letters)
    currency: str | None = None
    raw_currency = obj.get("currency")
    if raw_currency is None or not isinstance(raw_currency, str) or not raw_currency.strip():
        add_error("MISSING_REQUIRED_FIELD", "currency is required")
    else:
        cur = raw_currency.strip().upper()
        if not re.fullmatch(val_cfg.currency_pattern, cur):
            add_error("INVALID_CURRENCY", f"currency {raw_currency!r} does not match {val_cfg.currency_pattern}")
        else:
            currency = cur

    # country (supports canonical alias `location` from cahier des charges)
    country: str | None = None
    raw_country = obj.get("country") if obj.get("country") is not None else obj.get("location")
    if raw_country is None or not isinstance(raw_country, str) or not raw_country.strip():
        add_error("MISSING_REQUIRED_FIELD", "country (or location) is required")
    else:
        ctry = raw_country.strip()
        if not re.fullmatch(val_cfg.country_pattern, ctry):
            add_error("INVALID_COUNTRY", f"country {raw_country!r} does not match {val_cfg.country_pattern}")
        else:
            country = ctry

    # channel (allowed enumeration)
    channel: str | None = None
    raw_channel = obj.get("channel")
    allowed_upper = {c.upper() for c in val_cfg.allowed_channels}
    if raw_channel is None or not isinstance(raw_channel, str) or not raw_channel.strip():
        add_error("MISSING_REQUIRED_FIELD", "channel is required")
    else:
        ch = raw_channel.strip().upper()
        if ch not in allowed_upper:
            add_error("INVALID_CHANNEL", f"channel {raw_channel!r} not in {sorted(allowed_upper)}")
        else:
            channel = ch

    if errors:
        return _build_invalid_record(
            error_code=primary_code,
            error_reasons=errors,
            raw_payload=raw_payload,
            raw_key=raw_key,
            transaction_id=ids.get("transaction_id"),
            source_topic=source_topic,
            source_partition=source_partition,
            source_offset=source_offset,
            kafka_timestamp=kafka_timestamp,
            detected_at_utc=now_utc,
            schema_version=schema_version,
        )

    # Provenance ingested_at_utc
    ingested_at_utc = kafka_timestamp or now_utc
    if obj.get("ingested_at") is not None:
        try:
            ingested_at_utc = parse_utc_timestamp(obj.get("ingested_at"))
        except Exception:
            # Do not reject an otherwise valid transaction due to optional provenance parse issue
            ingested_at_utc = kafka_timestamp or now_utc

    assert event_time_utc is not None
    return {
        "is_valid": True,
        "transaction_id": ids["transaction_id"],
        "event_time": event_time_utc,
        "event_date": event_time_utc.date(),
        "customer_id": ids["customer_id"],
        "merchant_id": ids["merchant_id"],
        "device_id": ids["device_id"],
        "amount": amount,
        "currency": currency,
        "country": country,
        "channel": channel,
        "schema_version": schema_version,
        "source_topic": source_topic,
        "source_partition": source_partition,
        "source_offset": source_offset,
        "kafka_timestamp": kafka_timestamp,
        "ingested_at_utc": ingested_at_utc,
        "label_field_stripped": label_field_stripped,
        "error_id": None,
        "error_code": None,
        "error_reasons": None,
        "raw_payload": None,
        "raw_key": None,
        "detected_at_utc": None,
    }


def _to_utc_datetime(val: Any) -> datetime | None:
    if val is None or pd.isna(val):
        return None
    if isinstance(val, pd.Timestamp):
        if val.tzinfo is None:
            return val.tz_localize("UTC").to_pydatetime()
        return val.tz_convert("UTC").to_pydatetime()
    if isinstance(val, datetime):
        return val.replace(tzinfo=timezone.utc) if val.tzinfo is None else val.astimezone(timezone.utc)
    return None


def _to_naive_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def validate_raw_stream(
    raw_df,
    val_cfg: ValidationConfig,
    supported_schema_versions: list[str],
    default_schema_version: str = "1.0",
    reference_now_utc: datetime | None = None,
):
    """Apply non-blocking validator over a Spark DataFrame matching RAW_ENVELOPE_SCHEMA.

    Returns (valid_curated_df, invalid_dlq_df).
    """
    from pyspark.sql import functions as F

    from fraud_streaming.schemas import (
        CURATED_TRANSACTION_SCHEMA,
        INVALID_EVENT_SCHEMA,
        VALIDATOR_OUTPUT_SCHEMA,
    )

    val_dict = {
        "min_amount": val_cfg.min_amount,
        "max_amount": val_cfg.max_amount,
        "min_year_utc": val_cfg.min_year_utc,
        "max_future_skew_seconds": val_cfg.max_future_skew_seconds,
        "allowed_channels": list(val_cfg.allowed_channels),
        "currency_pattern": val_cfg.currency_pattern,
        "country_pattern": val_cfg.country_pattern,
        "strip_label_field": val_cfg.strip_label_field,
    }
    supported = list(supported_schema_versions)
    ref_now = reference_now_utc

    def _validate_partition(pdf_iter):
        local_cfg = ValidationConfig(**val_dict)
        for pdf in pdf_iter:
            rows: list[dict[str, Any]] = []
            for row in pdf.itertuples(index=False):
                raw_part = None if (row.source_partition is None or pd.isna(row.source_partition)) else int(row.source_partition)
                raw_off = None if (row.source_offset is None or pd.isna(row.source_offset)) else int(row.source_offset)
                raw_payload = None if (row.raw_payload is None or pd.isna(row.raw_payload)) else str(row.raw_payload)
                raw_key = None if (row.raw_key is None or pd.isna(row.raw_key)) else str(row.raw_key)
                kafka_ts = _to_utc_datetime(row.kafka_timestamp)
                rec = validate_raw_record(
                    raw_payload=raw_payload,
                    raw_key=raw_key,
                    source_topic=str(row.source_topic),
                    source_partition=raw_part,
                    source_offset=raw_off,
                    kafka_timestamp=kafka_ts,
                    val_cfg=local_cfg,
                    supported_schema_versions=supported,
                    default_schema_version=default_schema_version,
                    reference_now_utc=ref_now,
                )
                # Convert tz-aware datetimes to naive UTC for PyArrow TimestampType consistency
                for ts_col in ("event_time", "kafka_timestamp", "ingested_at_utc", "detected_at_utc"):
                    rec[ts_col] = _to_naive_utc(rec[ts_col])
                rows.append(rec)

            if rows:
                yield pd.DataFrame(rows)

    validated = raw_df.mapInPandas(_validate_partition, schema=VALIDATOR_OUTPUT_SCHEMA)

    curated_cols = [f.name for f in CURATED_TRANSACTION_SCHEMA.fields]
    valid_df = validated.filter(F.col("is_valid") == True).select(*curated_cols)  # noqa: E712

    invalid_df = (
        validated.filter(F.col("is_valid") == False)  # noqa: E712
        .select(
            "error_id",
            "error_code",
            "error_reasons",
            "raw_payload",
            "raw_key",
            "transaction_id",
            "source_topic",
            "source_partition",
            "source_offset",
            "kafka_timestamp",
            "detected_at_utc",
            F.to_date(F.col("detected_at_utc")).alias("event_date"),
            "schema_version",
            F.lit(None).cast("bigint").alias("batch_id"),
        )
    )
    return valid_df, invalid_df
