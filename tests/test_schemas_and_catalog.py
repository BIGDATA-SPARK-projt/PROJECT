"""Tests verifying schema contracts, JSON Schema validity, catalog drift, and anti-leakage."""

from __future__ import annotations

import json
from pathlib import Path

import jsonschema

from fraud_streaming.feature_catalog import (
    FEATURE_CATALOG,
    build_catalog_json,
    build_catalog_markdown,
    build_json_schema,
    feature_names,
    ml_feature_names,
)
from fraud_streaming.schemas import CURATED_TRANSACTION_SCHEMA, FEATURES_SCHEMA, FORBIDDEN_INFERENCE_FIELDS


def test_no_forbidden_fields_in_catalog_or_schemas():
    catalog_set = set(feature_names())
    curated_set = {f.name for f in CURATED_TRANSACTION_SCHEMA.fields}
    features_set = {f.name for f in FEATURES_SCHEMA.fields}

    for forbidden in FORBIDDEN_INFERENCE_FIELDS:
        assert forbidden not in catalog_set
        assert forbidden not in curated_set
        assert forbidden not in features_set


def test_catalog_ml_features_never_use_future_data():
    for spec in FEATURE_CATALOG:
        assert spec.uses_future_data is False, f"{spec.name} must never use future data"
        if spec.availability == "online_only_meta":
            assert spec.ml_feature is False, f"{spec.name} is streaming meta, not ML feature"
    assert len(ml_feature_names()) >= 40


def test_catalog_names_unique():
    names = feature_names()
    assert len(names) == len(set(names))


def test_exported_catalog_and_json_schemas_are_in_sync(project_root: Path):
    docs_dir = project_root / "docs"
    schemas_dir = project_root / "configs" / "schemas"

    assert json.loads((docs_dir / "feature_catalog.json").read_text(encoding="utf-8")) == build_catalog_json()
    assert (docs_dir / "feature_catalog.md").read_text(encoding="utf-8") == build_catalog_markdown()
    assert json.loads((schemas_dir / "transaction_features_v1.schema.json").read_text(encoding="utf-8")) == build_json_schema()

    for schema_file in (
        "transaction_raw_v1.schema.json",
        "transaction_features_v1.schema.json",
        "transaction_invalid_v1.schema.json",
    ):
        schema_obj = json.loads((schemas_dir / schema_file).read_text(encoding="utf-8"))
        jsonschema.Draft202012Validator.check_schema(schema_obj)
