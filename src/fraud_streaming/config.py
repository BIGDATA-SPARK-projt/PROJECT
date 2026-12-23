"""Typed configuration loader with YAML base files and environment overrides."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


def parse_duration_seconds(value: str) -> float:
    """Parse Spark-style duration strings (e.g. '2 minutes', '500 milliseconds', '30s')."""
    text = value.strip().lower()
    if text in {"available_now", "once"}:
        return 0.0
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(ms|millisecond|milliseconds|s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hrs|hour|hours|d|day|days)", text)
    if not m:
        raise ValueError(f"Unsupported duration string: {value!r}")
    amount = float(m.group(1))
    unit = m.group(2)
    if unit in {"ms", "millisecond", "milliseconds"}:
        return amount / 1000.0
    if unit in {"s", "sec", "secs", "second", "seconds"}:
        return amount
    if unit in {"m", "min", "mins", "minute", "minutes"}:
        return amount * 60.0
    if unit in {"h", "hr", "hrs", "hour", "hours"}:
        return amount * 3600.0
    if unit in {"d", "day", "days"}:
        return amount * 86400.0
    raise ValueError(f"Unsupported duration unit in {value!r}")


def _env_str(name: str, default: str) -> str:
    val = os.getenv(name)
    return val if val not in (None, "") else default


def _env_int(name: str, default: int) -> int:
    val = os.getenv(name)
    return int(val) if val not in (None, "") else default


def _env_bool(name: str, default: bool) -> bool:
    val = os.getenv(name)
    if val in (None, ""):
        return default
    return val.strip().lower() in {"1", "true", "yes", "on"}


@dataclass
class AppConfig:
    name: str = "fraud-detection-m2-streaming"
    environment: str = "local"
    schema_version: str = "1.0"
    supported_schema_versions: list[str] = field(default_factory=lambda: ["1.0"])
    feature_version: str = "1.0.0"


@dataclass
class SparkConfig:
    master: str = "local[2]"
    timezone: str = "UTC"
    shuffle_partitions: int = 4
    state_store_provider: str = "hdfs"
    rocksdb_changelog_checkpointing: bool = False
    kafka_package: str = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"
    extra_conf: dict[str, str] = field(default_factory=dict)


@dataclass
class KafkaSourceConfig:
    bootstrap_servers: str = "localhost:9092"
    topic_raw: str = "transactions-raw"
    starting_offsets: str = "earliest"
    fail_on_data_loss: bool = False
    max_offsets_per_trigger: int = 5000
    consumer_group_prefix: str = "fraud-m2"


@dataclass
class FileJsonSourceConfig:
    input_path: str = "data/input_raw"
    max_files_per_trigger: int = 1


@dataclass
class SourceConfig:
    type: str = "file_json"
    kafka: KafkaSourceConfig = field(default_factory=KafkaSourceConfig)
    file_json: FileJsonSourceConfig = field(default_factory=FileJsonSourceConfig)


@dataclass
class KafkaSinkConfig:
    bootstrap_servers: str = "localhost:9092"
    topic_features: str = "transactions-features"
    topic_invalid: str = "transactions-invalid"
    acks: str = "all"
    retries: int = 3


@dataclass
class IdempotencyConfig:
    enable_batch_ledger: bool = True
    ledger_subdir: str = "_committed_batches"


@dataclass
class ParquetZonesConfig:
    curated: str = "curated"
    features: str = "features"
    invalid: str = "invalid"
    window_metrics_10m: str = "window_metrics_10m"


@dataclass
class SinksConfig:
    storage_base_uri: str = "data/lake"
    checkpoint_base_uri: str = "checkpoints/m2_local"
    enable_parquet: bool = True
    enable_kafka: bool = False
    parquet_zones: ParquetZonesConfig = field(default_factory=ParquetZonesConfig)
    kafka: KafkaSinkConfig = field(default_factory=KafkaSinkConfig)
    idempotency: IdempotencyConfig = field(default_factory=IdempotencyConfig)

    def zone_uri(self, zone_name: str) -> str:
        rel = getattr(self.parquet_zones, zone_name)
        return f"{self.storage_base_uri.rstrip('/')}/{rel.strip('/')}"

    def checkpoint_uri(self, query_name: str) -> str:
        return f"{self.checkpoint_base_uri.rstrip('/')}/{query_name.strip('/')}"


@dataclass
class StreamingConfig:
    trigger_interval: str = "1 second"
    watermark_delay: str = "2 minutes"
    late_event_grace_seconds: int = 0
    timeout_grace_seconds: int = 60
    use_global_dedup: bool = False
    dedup_ttl_seconds: int = 86400

    @property
    def watermark_delay_ms(self) -> int:
        return int(round(parse_duration_seconds(self.watermark_delay) * 1000))


@dataclass
class ValidationConfig:
    min_amount: float = 0.01
    max_amount: float = 1_000_000.0
    min_year_utc: int = 2000
    max_future_skew_seconds: int = 300
    allowed_channels: list[str] = field(
        default_factory=lambda: ["CARD", "ONLINE", "POS", "ATM", "MOBILE", "WIRE", "TRANSFER", "OTHER"]
    )
    currency_pattern: str = r"^[A-Z]{3}$"
    country_pattern: str = r"^[A-Za-z0-9 ,._\-]{2,64}$"
    strip_label_field: bool = True


@dataclass
class FeaturesConfig:
    short_window_seconds: int = 600
    medium_window_seconds: int = 3600
    long_window_seconds: int = 86400
    min_baseline_tx: int = 3
    max_retained_events_per_customer: int = 2000
    max_known_entities_per_customer: int = 5000
    night_hours_utc: list[int] = field(default_factory=lambda: [0, 1, 2, 3, 4, 5])
    freq_baseline_floor_per_10m: float = 0.1

    @property
    def max_window_seconds(self) -> int:
        return max(self.short_window_seconds, self.medium_window_seconds, self.long_window_seconds)


@dataclass
class MetricsConfig:
    enabled: bool = True
    output_dir: str = "metrics"
    jsonl_filename: str = "streaming_metrics.jsonl"
    validation_filename: str = "validation_metrics.jsonl"
    enable_query_listener: bool = True


@dataclass
class PipelineConfig:
    app: AppConfig = field(default_factory=AppConfig)
    spark: SparkConfig = field(default_factory=SparkConfig)
    source: SourceConfig = field(default_factory=SourceConfig)
    sinks: SinksConfig = field(default_factory=SinksConfig)
    streaming: StreamingConfig = field(default_factory=StreamingConfig)
    validation: ValidationConfig = field(default_factory=ValidationConfig)
    features: FeaturesConfig = field(default_factory=FeaturesConfig)
    metrics: MetricsConfig = field(default_factory=MetricsConfig)

    def validate(self) -> None:
        if self.spark.timezone != "UTC":
            raise ValueError(f"Cahier des charges requires UTC timezone, got {self.spark.timezone!r}")
        if self.source.type not in {"kafka", "file_json"}:
            raise ValueError(f"Unsupported source.type: {self.source.type!r}")
        if self.spark.state_store_provider not in {"hdfs", "rocksdb"}:
            raise ValueError(f"Unsupported state_store_provider: {self.spark.state_store_provider!r}")
        if self.validation.min_amount <= 0 or self.validation.max_amount <= self.validation.min_amount:
            raise ValueError("validation.min_amount must be > 0 and < validation.max_amount")
        if not self.validation.strip_label_field:
            raise ValueError("Anti-leakage rule violated: validation.strip_label_field must stay True")
        if self.features.short_window_seconds <= 0 or self.features.medium_window_seconds < self.features.short_window_seconds:
            raise ValueError("Invalid feature window ordering")
        if self.features.long_window_seconds < self.features.medium_window_seconds:
            raise ValueError("Invalid feature window ordering (long < medium)")
        parse_duration_seconds(self.streaming.watermark_delay)
        parse_duration_seconds(self.streaming.trigger_interval)


def _from_dict(raw: dict[str, Any]) -> PipelineConfig:
    app_d = raw.get("app", {})
    spark_d = raw.get("spark", {})
    src_d = raw.get("source", {})
    sinks_d = raw.get("sinks", {})
    st_d = raw.get("streaming", {})
    val_d = raw.get("validation", {})
    feat_d = raw.get("features", {})
    met_d = raw.get("metrics", {})
    win_d = feat_d.get("windows_seconds", {})

    cfg = PipelineConfig(
        app=AppConfig(
            name=app_d.get("name", "fraud-detection-m2-streaming"),
            environment=app_d.get("environment", "local"),
            schema_version=str(app_d.get("schema_version", "1.0")),
            supported_schema_versions=[str(v) for v in app_d.get("supported_schema_versions", ["1.0"])],
            feature_version=str(app_d.get("feature_version", "1.0.0")),
        ),
        spark=SparkConfig(
            master=spark_d.get("master", "local[2]"),
            timezone=spark_d.get("timezone", "UTC"),
            shuffle_partitions=int(spark_d.get("shuffle_partitions", 4)),
            state_store_provider=spark_d.get("state_store_provider", "hdfs"),
            rocksdb_changelog_checkpointing=bool(spark_d.get("rocksdb_changelog_checkpointing", False)),
            kafka_package=spark_d.get("kafka_package", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"),
            extra_conf={str(k): str(v) for k, v in (spark_d.get("extra_conf") or {}).items()},
        ),
        source=SourceConfig(
            type=src_d.get("type", "file_json"),
            kafka=KafkaSourceConfig(**(src_d.get("kafka") or {})),
            file_json=FileJsonSourceConfig(**(src_d.get("file_json") or {})),
        ),
        sinks=SinksConfig(
            storage_base_uri=sinks_d.get("storage_base_uri", "data/lake"),
            checkpoint_base_uri=sinks_d.get("checkpoint_base_uri", "checkpoints/m2_local"),
            enable_parquet=bool(sinks_d.get("enable_parquet", True)),
            enable_kafka=bool(sinks_d.get("enable_kafka", False)),
            parquet_zones=ParquetZonesConfig(**(sinks_d.get("parquet_zones") or {})),
            kafka=KafkaSinkConfig(**(sinks_d.get("kafka") or {})),
            idempotency=IdempotencyConfig(**(sinks_d.get("idempotency") or {})),
        ),
        streaming=StreamingConfig(
            trigger_interval=str(st_d.get("trigger_interval", "1 second")),
            watermark_delay=str(st_d.get("watermark_delay", "2 minutes")),
            late_event_grace_seconds=int(st_d.get("late_event_grace_seconds", 0)),
            timeout_grace_seconds=int(st_d.get("timeout_grace_seconds", 60)),
            use_global_dedup=bool(st_d.get("use_global_dedup", False)),
            dedup_ttl_seconds=int(st_d.get("dedup_ttl_seconds", 86400)),
        ),
        validation=ValidationConfig(
            min_amount=float(val_d.get("min_amount", 0.01)),
            max_amount=float(val_d.get("max_amount", 1_000_000.0)),
            min_year_utc=int(val_d.get("min_year_utc", 2000)),
            max_future_skew_seconds=int(val_d.get("max_future_skew_seconds", 300)),
            allowed_channels=[c.upper() for c in val_d.get("allowed_channels", ["CARD", "ONLINE", "POS", "ATM", "MOBILE", "WIRE", "TRANSFER", "OTHER"])],
            currency_pattern=val_d.get("currency_pattern", r"^[A-Z]{3}$"),
            country_pattern=val_d.get("country_pattern", r"^[A-Za-z0-9 _\-]{2,64}$"),
            strip_label_field=bool(val_d.get("strip_label_field", True)),
        ),
        features=FeaturesConfig(
            short_window_seconds=int(win_d.get("short", 600)),
            medium_window_seconds=int(win_d.get("medium", 3600)),
            long_window_seconds=int(win_d.get("long", 86400)),
            min_baseline_tx=int(feat_d.get("min_baseline_tx", 3)),
            max_retained_events_per_customer=int(feat_d.get("max_retained_events_per_customer", 2000)),
            max_known_entities_per_customer=int(feat_d.get("max_known_entities_per_customer", 5000)),
            night_hours_utc=[int(h) for h in feat_d.get("night_hours_utc", [0, 1, 2, 3, 4, 5])],
            freq_baseline_floor_per_10m=float(feat_d.get("freq_baseline_floor_per_10m", 0.1)),
        ),
        metrics=MetricsConfig(
            enabled=bool(met_d.get("enabled", True)),
            output_dir=met_d.get("output_dir", "metrics"),
            jsonl_filename=met_d.get("jsonl_filename", "streaming_metrics.jsonl"),
            validation_filename=met_d.get("validation_filename", "validation_metrics.jsonl"),
            enable_query_listener=bool(met_d.get("enable_query_listener", True)),
        ),
    )
    return cfg


def load_config(config_path: str | Path | None = None, apply_env: bool = True) -> PipelineConfig:
    """Load YAML configuration and apply optional environment variable overrides."""
    resolved = config_path or os.getenv("STREAMING_CONFIG")
    raw: dict[str, Any] = {}
    if resolved:
        path = Path(resolved)
        if not path.exists():
            raise FileNotFoundError(f"Configuration file not found: {path}")
        with path.open("r", encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}

    cfg = _from_dict(raw)
    if apply_env:
        cfg.source.kafka.bootstrap_servers = _env_str("KAFKA_BOOTSTRAP_SERVERS", cfg.source.kafka.bootstrap_servers)
        cfg.sinks.kafka.bootstrap_servers = _env_str("KAFKA_BOOTSTRAP_SERVERS", cfg.sinks.kafka.bootstrap_servers)
        cfg.source.kafka.topic_raw = _env_str("KAFKA_TOPIC_RAW", cfg.source.kafka.topic_raw)
        cfg.sinks.kafka.topic_features = _env_str("KAFKA_TOPIC_FEATURES", cfg.sinks.kafka.topic_features)
        cfg.sinks.kafka.topic_invalid = _env_str("KAFKA_TOPIC_INVALID", cfg.sinks.kafka.topic_invalid)
        cfg.source.kafka.starting_offsets = _env_str("KAFKA_STARTING_OFFSETS", cfg.source.kafka.starting_offsets)
        cfg.source.kafka.max_offsets_per_trigger = _env_int("KAFKA_MAX_OFFSETS_PER_TRIGGER", cfg.source.kafka.max_offsets_per_trigger)
        cfg.sinks.storage_base_uri = _env_str("STORAGE_BASE_URI", cfg.sinks.storage_base_uri)
        cfg.sinks.checkpoint_base_uri = _env_str("CHECKPOINT_BASE_URI", cfg.sinks.checkpoint_base_uri)
        cfg.metrics.output_dir = _env_str("METRICS_OUTPUT_DIR", cfg.metrics.output_dir)
        cfg.streaming.watermark_delay = _env_str("WATERMARK_DELAY", cfg.streaming.watermark_delay)
        cfg.streaming.trigger_interval = _env_str("TRIGGER_INTERVAL", cfg.streaming.trigger_interval)
        cfg.spark.shuffle_partitions = _env_int("SPARK_SHUFFLE_PARTITIONS", cfg.spark.shuffle_partitions)
        cfg.spark.state_store_provider = _env_str("STATE_STORE_PROVIDER", cfg.spark.state_store_provider)
        cfg.sinks.enable_kafka = _env_bool("ENABLE_KAFKA_SINK", cfg.sinks.enable_kafka)
        cfg.sinks.enable_parquet = _env_bool("ENABLE_PARQUET_SINK", cfg.sinks.enable_parquet)

    cfg.validate()
    return cfg
