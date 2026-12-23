"""Unit and Spark tests for non-blocking validation, DLQ routing, and anti-leakage stripping."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from fraud_streaming.config import ValidationConfig
from fraud_streaming.validator import validate_raw_record

REF_NOW = datetime(2026, 12, 23, 12, 0, 0, tzinfo=timezone.utc)


def _valid_tx(**overrides) -> dict:
    base = {
        "transaction_id": "TX-001",
        "event_time": "2026-12-23T11:55:00.000Z",
        "customer_id": "CUST-1",
        "merchant_id": "MERCH-1",
        "device_id": "DEV-1",
        "amount": 125.50,
        "currency": "eur",
        "country": "FR",
        "channel": "card",
        "schema_version": "1.0",
    }
    base.update(overrides)
    return base


def _call(payload, cfg=None, reference_now_utc=REF_NOW, **kw):
    return validate_raw_record(
        raw_payload=payload,
        raw_key="CUST-1",
        source_topic="transactions-raw",
        source_partition=0,
        source_offset=42,
        kafka_timestamp=REF_NOW,
        val_cfg=cfg or ValidationConfig(),
        supported_schema_versions=["1.0"],
        default_schema_version="1.0",
        reference_now_utc=reference_now_utc,
        **kw,
    )


def test_valid_record_normalizes_utc_currency_and_channel():
    rec = _call(json.dumps(_valid_tx(event_time="2026-12-23T13:55:00+02:00", is_fraud=1)))
    assert rec["is_valid"] is True
    assert rec["event_time"] == datetime(2026, 12, 23, 11, 55, 0, tzinfo=timezone.utc)
    assert rec["currency"] == "EUR"
    assert rec["channel"] == "CARD"
    assert rec["label_field_stripped"] is True
    assert "is_fraud" not in rec


def test_location_alias_supported_when_country_missing():
    tx = _valid_tx(location="Casablanca, MA")
    del tx["country"]
    rec = _call(json.dumps(tx))
    assert rec["is_valid"] is True
    assert rec["country"] == "Casablanca, MA"


@pytest.mark.parametrize(
    "bad_payload,expected_code",
    [
        (None, "JSON_PARSE_ERROR"),
        ("   ", "JSON_PARSE_ERROR"),
        ("{bad json", "JSON_PARSE_ERROR"),
        ("[1, 2, 3]", "JSON_PARSE_ERROR"),
        (json.dumps(_valid_tx()).replace("125.5", "NaN"), "JSON_PARSE_ERROR"),
        (json.dumps(_valid_tx(amount=-10.0)), "INVALID_AMOUNT"),
        (json.dumps(_valid_tx(amount=0.0)), "INVALID_AMOUNT"),
        (json.dumps(_valid_tx(amount=True)), "INVALID_AMOUNT"),
        (json.dumps(_valid_tx(amount="99.9")), "INVALID_AMOUNT"),
        (json.dumps(_valid_tx(amount=2_000_000.0)), "INVALID_AMOUNT"),
        (json.dumps(_valid_tx(currency="EURO")), "INVALID_CURRENCY"),
        (json.dumps(_valid_tx(channel="PIGEON")), "INVALID_CHANNEL"),
        (json.dumps(_valid_tx(event_time="2026-02-30T10:00:00Z")), "INVALID_EVENT_TIME"),
        (json.dumps(_valid_tx(event_time="2026-12-23")), "INVALID_EVENT_TIME"),
        (json.dumps(_valid_tx(event_time="1995-01-01T00:00:00Z")), "IMPOSSIBLE_DATE"),
        (json.dumps(_valid_tx(event_time="2027-01-01T00:00:00Z")), "IMPOSSIBLE_DATE"),
        (json.dumps(_valid_tx(schema_version="9.9")), "UNSUPPORTED_SCHEMA_VERSION"),
        (json.dumps({k: v for k, v in _valid_tx().items() if k != "customer_id"}), "MISSING_REQUIRED_FIELD"),
        (json.dumps({k: v for k, v in _valid_tx().items() if k != "country"}), "MISSING_REQUIRED_FIELD"),
        (json.dumps(_valid_tx(merchant_id="   ")), "MISSING_REQUIRED_FIELD"),
    ],
)
def test_invalid_records_produce_structured_dlq_without_raising(bad_payload, expected_code):
    rec = _call(bad_payload)
    assert rec["is_valid"] is False
    assert rec["error_code"] == expected_code
    assert rec["error_reasons"]
    assert rec["error_id"].startswith("err-")


def test_multiple_errors_labeled_properly():
    tx = _valid_tx(amount=-5.0, currency="??", channel="INVALID")
    rec = _call(json.dumps(tx))
    assert rec["is_valid"] is False
    assert rec["error_code"] == "MULTIPLE_VALIDATION_ERRORS"
    assert len(rec["error_reasons"]) == 3


def test_deterministic_error_id_for_same_kafka_offset():
    bad = json.dumps(_valid_tx(amount=-5.0))
    r1 = _call(bad, reference_now_utc=REF_NOW)
    r2 = _call(bad, reference_now_utc=REF_NOW + timedelta(seconds=30))
    assert r1["error_id"] == r2["error_id"]


@pytest.mark.spark
def test_spark_validator_non_blocking_split(spark, local_cfg):
    from datetime import datetime, timezone
    from pyspark.sql import Row
    from fraud_streaming.schemas import RAW_ENVELOPE_SCHEMA
    from fraud_streaming.validator import validate_raw_stream

    now_naive = datetime.now(timezone.utc).replace(tzinfo=None)
    evt_iso = (datetime.now(timezone.utc) - timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = [
        Row(None, json.dumps(_valid_tx(transaction_id="OK-1", event_time=evt_iso, is_fraud=1)), "t", 0, 1, now_naive),
        Row(None, "{not-valid-json", "t", 0, 2, now_naive),
        Row(None, json.dumps(_valid_tx(transaction_id="BAD-1", event_time=evt_iso, amount=-1.0)), "t", 0, 3, now_naive),
        Row(None, json.dumps(_valid_tx(transaction_id="OK-2", event_time=evt_iso, is_fraud=0)), "t", 0, 4, now_naive),
    ]
    df = spark.createDataFrame(rows, schema=RAW_ENVELOPE_SCHEMA)
    valid_df, invalid_df = validate_raw_stream(
        df,
        val_cfg=local_cfg.validation,
        supported_schema_versions=["1.0"],
        default_schema_version="1.0",
    )
    valid_rows = valid_df.collect()
    invalid_rows = invalid_df.collect()

    assert "is_fraud" not in valid_df.columns
    assert {r.transaction_id for r in valid_rows} == {"OK-1", "OK-2"}
    assert all(r.label_field_stripped for r in valid_rows)
    assert {r.error_code for r in invalid_rows} == {"JSON_PARSE_ERROR", "INVALID_AMOUNT"}
