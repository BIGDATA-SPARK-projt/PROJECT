"""Spark StructTypes aligned with canonical JSON schemas and feature catalog."""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from fraud_streaming.feature_catalog import FEATURE_CATALOG

_SPARK_TYPES = {
    "string": StringType(),
    "int": IntegerType(),
    "long": LongType(),
    "double": DoubleType(),
    "boolean": BooleanType(),
    "timestamp": TimestampType(),
    "date": DateType(),
}

FORBIDDEN_INFERENCE_FIELDS = frozenset({"is_fraud", "fraud_label", "label"})

# Raw envelope produced by both Kafka source and file_json source adapter
RAW_ENVELOPE_SCHEMA = StructType([
    StructField("raw_key", StringType(), True),
    StructField("raw_payload", StringType(), True),
    StructField("source_topic", StringType(), False),
    StructField("source_partition", IntegerType(), True),
    StructField("source_offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
])

# Combined output of non-blocking validator (split downstream into valid & invalid)
VALIDATOR_OUTPUT_SCHEMA = StructType([
    StructField("is_valid", BooleanType(), False),
    # Validated canonical columns (null when is_valid=False)
    StructField("transaction_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("event_date", DateType(), True),
    StructField("customer_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("country", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("schema_version", StringType(), False),
    StructField("source_topic", StringType(), False),
    StructField("source_partition", IntegerType(), True),
    StructField("source_offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("ingested_at_utc", TimestampType(), True),
    StructField("label_field_stripped", BooleanType(), False),
    # DLQ columns (null when is_valid=True)
    StructField("error_id", StringType(), True),
    StructField("error_code", StringType(), True),
    StructField("error_reasons", ArrayType(StringType()), True),
    StructField("raw_payload", StringType(), True),
    StructField("raw_key", StringType(), True),
    StructField("detected_at_utc", TimestampType(), True),
])

# Curated valid transaction schema (NO is_fraud!)
CURATED_TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("event_time", TimestampType(), False),
    StructField("event_date", DateType(), False),
    StructField("customer_id", StringType(), False),
    StructField("merchant_id", StringType(), False),
    StructField("device_id", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("currency", StringType(), False),
    StructField("country", StringType(), False),
    StructField("channel", StringType(), False),
    StructField("schema_version", StringType(), False),
    StructField("source_topic", StringType(), False),
    StructField("source_partition", IntegerType(), True),
    StructField("source_offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("ingested_at_utc", TimestampType(), False),
    StructField("label_field_stripped", BooleanType(), False),
])

# Dead-letter / invalid event schema
INVALID_EVENT_SCHEMA = StructType([
    StructField("error_id", StringType(), False),
    StructField("error_code", StringType(), False),
    StructField("error_reasons", ArrayType(StringType()), False),
    StructField("raw_payload", StringType(), True),
    StructField("raw_key", StringType(), True),
    StructField("transaction_id", StringType(), True),
    StructField("source_topic", StringType(), False),
    StructField("source_partition", IntegerType(), True),
    StructField("source_offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("detected_at_utc", TimestampType(), False),
    StructField("event_date", DateType(), False),
    StructField("schema_version", StringType(), False),
    StructField("batch_id", LongType(), True),
])

# Feature output schema derived 1-to-1 from FEATURE_CATALOG (single source of truth)
FEATURES_SCHEMA = StructType([
    StructField(spec.name, _SPARK_TYPES[spec.spark_type], spec.nullable)
    for spec in FEATURE_CATALOG
])

# Compact binary JSON state schema for Spark applyInPandasWithState
CUSTOMER_STATE_SCHEMA = StructType([
    StructField("state_json", BinaryType(), False),
])
