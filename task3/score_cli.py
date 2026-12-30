"""CLI de démonstration / scoring batch du modèle de fraude (Tâche 3)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from . import config as C
from .data import load_dataset, save_dataset
from .score import load_scorer


def demo_payloads() -> list[dict]:
    return [
        {
            "transaction_id": "DEMO-NORMAL",
            "event_time": "2026-01-10T14:32:00Z",
            "customer_id": "CUST-DEMO-1",
            "merchant_id": "MERCH-0001",
            "device_id": "DEV-0001",
            "amount": 42.5,
            "currency": "EUR",
            "country": "FR",
            "channel": "POS",
            "tx_amount_mean_10m": 45.0,
            "tx_amount_std_10m": 12.0,
            "tx_count_10m": 2,
            "distinct_merchants_10m": 1,
            "distinct_devices_10m": 1,
            "seconds_since_prev_tx": 3600.0,
        },
        {
            "transaction_id": "DEMO-SUSPICIOUS",
            "event_time": "2026-01-10T03:15:00Z",
            "customer_id": "CUST-DEMO-2",
            "merchant_id": "MERCH-0142",
            "device_id": "DEV-SHARED-01",
            "amount": 50000.0,
            "currency": "USD",
            "country": "US",
            "channel": "ONLINE",
            "tx_amount_mean_10m": 5.0,
            "tx_amount_std_10m": 1.0,
            "tx_count_10m": 12,
            "distinct_merchants_10m": 8,
            "distinct_devices_10m": 8,
            "seconds_since_prev_tx": 1.0,
        },
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Scoring de fraude (Tâche 3)")
    parser.add_argument("--artifact", default=str(C.DEFAULT_ARTIFACTS_DIR / C.MODEL_ARTIFACT_FILENAME))
    parser.add_argument("--demo", action="store_true", help="Score deux transactions d'exemple")
    parser.add_argument("--input", default=None, help="CSV/Parquet de transactions à scorer")
    parser.add_argument("--output", default=None, help="Chemin de sortie CSV/Parquet")
    args = parser.parse_args()

    scorer = load_scorer(args.artifact)

    if args.demo or not args.input:
        for payload in demo_payloads():
            result = scorer.score(payload)
            print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
        return

    df = load_dataset(args.input)
    scored = scorer.score_dataframe(df)
    output = args.output or str(Path(args.input).with_name(Path(args.input).stem + "_scored.csv"))
    save_dataset(scored, output)
    alerts = int(scored["is_alert"].sum())
    print(f"{len(scored)} transactions scorées · {alerts} alertes · écrites dans {output}")


if __name__ == "__main__":
    main()
