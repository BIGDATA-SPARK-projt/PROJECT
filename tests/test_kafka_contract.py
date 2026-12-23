"""Tests validating Kafka serialization contracts (JSON Schema) and optional live Kafka."""

from __future__ import annotations

import json
import os
import socket
from datetime import datetime, timezone
from pathlib import Path

import jsonschema
import pytest

from fraud_streaming.config import FeaturesConfig
from fraud_streaming.feature_engine import CustomerEvent, process_customer_events
from fraud_streaming.sinks import format_features_for_kafka, format_invalid_for_kafka
from fraud_streaming.validator import validate_raw_record
from fraud_streaming.config import ValidationConfig


def _kafka_reachable(bootstrap: str) -> bool:
    host, _, port_s = bootstrap.split(",")[0].partition(":")
    port = int(port_s or 9092)
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.mark.spark
def test_kafka_features_and_invalid_payloads_match_json_schema(spark, project_root: Path):
    feat_schema = json.loads((project_root / "configs" / "schemas" / "transaction_features_v1.schema.json").read_text(encoding="utf-8"))
    inv_schema = json.loads((project_root / "configs" / "schemas" / "transaction_invalid_v1.schema.json").read_text(encoding="utf-8"))

    ts_dt = datetime(2026, 12, 23, 12, 0, 0, tzinfo=timezone.utc)
    raw = json.dumps({
        "transaction_id": "K-1",
        "event_time": "2026-12-23T12:00:00Z",
        "customer_id": "CUST-K1",
        "merchant_id": "M-1",
        "device_id": "D-1",
        "amount": 42.5,
        "currency": "EUR",
        "country": "FR",
        "channel": "CARD",
        "schema_version": "1.0",
        "is_fraud": 1,
    })
    rec = validate_raw_record(raw, "CUST-K1", "transactions-raw", 0, 10, ts_dt, ValidationConfig(), ["1.0"], "1.0", ts_dt)
    assert rec["is_valid"] is True

    evt = CustomerEvent(int(ts_dt.timestamp() * 1000), "K-1", 42.5, "M-1", "D-1", "FR", "CARD")
    out_rows, _, _ = process_customer_events(
        state=None,
        incoming=[(evt, {
            "customer_id": "CUST-K1",
            "currency": "EUR",
            "schema_version": "1.0",
            "source_topic": "transactions-raw",
            "source_partition": 0,
            "source_offset": 10,
            "ingested_at_utc": ts_dt,
            "label_field_stripped": True,
        })],
        feat_cfg=FeaturesConfig(),
        batch_id=1,
        processed_at_utc=ts_dt,
    )
    from fraud_streaming.stateful_processor import _rows_to_pdf
    from fraud_streaming.schemas import FEATURES_SCHEMA, INVALID_EVENT_SCHEMA

    feat_df = spark.createDataFrame(_rows_to_pdf(out_rows), schema=FEATURES_SCHEMA)
    k_feat = format_features_for_kafka(feat_df, batch_id=1).collect()[0]
    assert k_feat.key == "CUST-K1"
    hdr_keys = {h["key"] for h in k_feat.headers}
    assert {"schema_version", "feature_version", "transaction_id", "batch_id"} <= hdr_keys
    payload_obj = json.loads(k_feat.value)
    assert "is_fraud" not in payload_obj
    jsonschema.validate(instance=payload_obj, schema=feat_schema)

    inv_rec = validate_raw_record("{bad", "k", "transactions-raw", 0, 11, ts_dt, ValidationConfig(), ["1.0"], "1.0", ts_dt)
    inv_row = {k: inv_rec[k] for k in [f.name for f in INVALID_EVENT_SCHEMA.fields] if k in inv_rec}
    inv_row["event_date"] = ts_dt.date()
    inv_row["batch_id"] = 1
    inv_row["detected_at_utc"] = ts_dt.replace(tzinfo=None)
    inv_row["kafka_timestamp"] = ts_dt.replace(tzinfo=None)
    inv_df = spark.createDataFrame([inv_row], schema=INVALID_EVENT_SCHEMA)
    k_inv = format_invalid_for_kafka(inv_df, batch_id=1).collect()[0]
    jsonschema.validate(instance=json.loads(k_inv.value), schema=inv_schema)


@pytest.mark.kafka
def test_live_kafka_roundtrip_if_broker_available():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    if not _kafka_reachable(bootstrap):
        pytest.skip(f"Kafka broker not reachable at {bootstrap}; start docker-compose.haitham.yml to run live test.")
    from kafka import KafkaAdminClient
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    topics = set(admin.list_topics())
    admin.close()
    assert {"transactions-raw", "transactions-features", "transactions-invalid"} <= topics
