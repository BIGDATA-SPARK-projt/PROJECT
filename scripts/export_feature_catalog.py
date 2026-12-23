#!/usr/bin/env python3
"""Export docs/feature_catalog.{md,json} and configs/schemas/transaction_features_v1.schema.json."""

from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from fraud_streaming.feature_catalog import export_catalog  # noqa: E402


if __name__ == "__main__":
    export_catalog(ROOT / "docs", ROOT / "configs" / "schemas")
    print("Exported feature catalog JSON, Markdown, and JSON Schema successfully.")
