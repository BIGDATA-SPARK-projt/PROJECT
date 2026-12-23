"""Deterministic synthetic transaction generator for Haitham tests & benchmarks.

NOTE: Membre 1 owns the canonical team generator & Kafka producer. This module
is strictly a reproducible local fixture/benchmark harness covering:
- normal baseline customer spending
- velocity bursts (10-minute rapid transactions)
- high-amount anomaly spikes relative to customer baseline
- merchant/device/country hopping
- controlled out-of-order & late events (within and beyond watermark)
- exact duplicate transaction_ids
- invalid/malformed records (DLQ validation testing)
- optional `is_fraud` field to prove anti-leakage stripping!
"""

from __future__ import annotations

import json
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

CURRENCIES = ["EUR", "MAD", "USD"]
CHANNELS = ["CARD", "ONLINE", "POS", "ATM", "MOBILE"]
COUNTRIES = ["MA", "FR", "ES", "DE", "GB"]


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def generate_transactions(
    *,
    num_transactions: int = 500,
    num_customers: int = 25,
    num_merchants: int = 40,
    num_devices: int = 35,
    start_time_utc: datetime | None = None,
    step_seconds_range: tuple[int, int] = (2, 12),
    fraud_rate: float = 0.05,
    late_rate: float = 0.0,
    late_delay_seconds_range: tuple[int, int] = (30, 600),
    duplicate_rate: float = 0.0,
    invalid_rate: float = 0.0,
    include_label_probe: bool = True,
    seed: int = 42,
) -> list[str]:
    """Generate deterministic JSON-line transaction payloads (some invalid if invalid_rate>0)."""
    rng = random.Random(seed)
    base_dt = (start_time_utc or (datetime.now(timezone.utc) - timedelta(hours=2))).astimezone(timezone.utc)

    customers = [f"CUST-{i:04d}" for i in range(1, num_customers + 1)]
    merchants = [f"MERCH-{i:04d}" for i in range(1, num_merchants + 1)]
    devices = [f"DEV-{i:04d}" for i in range(1, num_devices + 1)]

    # Stable baseline profile per customer
    profiles = {
        cid: {
            "base_amount": rng.uniform(25.0, 220.0),
            "home_country": rng.choice(COUNTRIES[:2]),
            "home_merchant": rng.choice(merchants),
            "home_device": rng.choice(devices),
            "currency": rng.choice(CURRENCIES),
        }
        for cid in customers
    }

    payloads: list[str] = []
    emitted_valid: list[dict[str, Any]] = []
    cur_dt = base_dt

    for idx in range(1, num_transactions + 1):
        # Occasional malformed record injection
        if invalid_rate > 0 and rng.random() < invalid_rate:
            kind = rng.choice(["bad_json", "neg_amount", "missing_cid", "bad_currency", "bad_date", "bad_channel"])
            if kind == "bad_json":
                payloads.append("{broken_json: true")
            elif kind == "neg_amount":
                payloads.append(json.dumps({
                    "transaction_id": f"TX-INV-{idx:06d}",
                    "event_time": _iso_utc(cur_dt),
                    "customer_id": rng.choice(customers),
                    "merchant_id": rng.choice(merchants),
                    "device_id": rng.choice(devices),
                    "amount": -42.5,
                    "currency": "EUR",
                    "country": "FR",
                    "channel": "CARD",
                    "schema_version": "1.0",
                }))
            elif kind == "missing_cid":
                payloads.append(json.dumps({
                    "transaction_id": f"TX-INV-{idx:06d}",
                    "event_time": _iso_utc(cur_dt),
                    "merchant_id": rng.choice(merchants),
                    "device_id": rng.choice(devices),
                    "amount": 50.0,
                    "currency": "EUR",
                    "country": "FR",
                    "channel": "CARD",
                    "schema_version": "1.0",
                }))
            elif kind == "bad_currency":
                payloads.append(json.dumps({
                    "transaction_id": f"TX-INV-{idx:06d}",
                    "event_time": _iso_utc(cur_dt),
                    "customer_id": rng.choice(customers),
                    "merchant_id": rng.choice(merchants),
                    "device_id": rng.choice(devices),
                    "amount": 50.0,
                    "currency": "EURO",
                    "country": "FR",
                    "channel": "CARD",
                    "schema_version": "1.0",
                }))
            elif kind == "bad_date":
                payloads.append(json.dumps({
                    "transaction_id": f"TX-INV-{idx:06d}",
                    "event_time": "2026-02-30T10:00:00Z",
                    "customer_id": rng.choice(customers),
                    "merchant_id": rng.choice(merchants),
                    "device_id": rng.choice(devices),
                    "amount": 50.0,
                    "currency": "EUR",
                    "country": "FR",
                    "channel": "CARD",
                    "schema_version": "1.0",
                }))
            else:
                payloads.append(json.dumps({
                    "transaction_id": f"TX-INV-{idx:06d}",
                    "event_time": _iso_utc(cur_dt),
                    "customer_id": rng.choice(customers),
                    "merchant_id": rng.choice(merchants),
                    "device_id": rng.choice(devices),
                    "amount": 50.0,
                    "currency": "EUR",
                    "country": "FR",
                    "channel": "CRYPTO_UNKNOWN",
                    "schema_version": "1.0",
                }))
            continue

        # Duplicate replay injection
        if duplicate_rate > 0 and emitted_valid and rng.random() < duplicate_rate:
            dup = dict(rng.choice(emitted_valid))
            payloads.append(json.dumps(dup))
            continue

        cur_dt = cur_dt + timedelta(seconds=rng.randint(step_seconds_range[0], step_seconds_range[1]))
        cid = rng.choice(customers)
        prof = profiles[cid]
        is_fraud = 1 if (fraud_rate > 0 and rng.random() < fraud_rate) else 0

        if is_fraud:
            amount = round(prof["base_amount"] * rng.uniform(5.0, 15.0), 2)
            merchant_id = rng.choice(merchants)
            device_id = f"DEV-NEW-{rng.randint(100, 999)}"
            country = rng.choice(COUNTRIES[2:])
            channel = "ONLINE"
        else:
            amount = round(max(1.0, rng.gauss(prof["base_amount"], prof["base_amount"] * 0.2)), 2)
            merchant_id = prof["home_merchant"] if rng.random() < 0.75 else rng.choice(merchants)
            device_id = prof["home_device"] if rng.random() < 0.88 else rng.choice(devices)
            country = prof["home_country"] if rng.random() < 0.92 else rng.choice(COUNTRIES)
            channel = rng.choice(CHANNELS)

        evt_dt = cur_dt
        if late_rate > 0 and rng.random() < late_rate:
            evt_dt = cur_dt - timedelta(seconds=rng.randint(late_delay_seconds_range[0], late_delay_seconds_range[1]))

        rec: dict[str, Any] = {
            "transaction_id": f"TX-{idx:06d}",
            "event_time": _iso_utc(evt_dt),
            "customer_id": cid,
            "merchant_id": merchant_id,
            "device_id": device_id,
            "amount": amount,
            "currency": prof["currency"],
            "country": country,
            "channel": channel,
            "schema_version": "1.0",
            "source": "synthetic_m2_fixture",
        }
        if include_label_probe:
            rec["is_fraud"] = is_fraud

        emitted_valid.append(rec)
        payloads.append(json.dumps(rec))

    return payloads


def write_jsonl_batches(
    payloads: list[str],
    output_dir: str | Path,
    batch_size: int = 200,
    prefix: str = "batch",
) -> list[Path]:
    """Split payloads into numbered JSONL files with strictly increasing mtimes.

    Spark FileStreamSource orders unseen files by modificationTime (millisecond
    precision); setting monotonic mtimes ensures deterministic chronological replay.
    """
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    files: list[Path] = []
    num_chunks = (len(payloads) + batch_size - 1) // batch_size
    base_ts = time.time() - max(num_chunks, 1) - 1.0
    for idx, i in enumerate(range(0, len(payloads), batch_size)):
        chunk = payloads[i : i + batch_size]
        p = out / f"{prefix}_{idx:04d}.jsonl"
        p.write_text("\n".join(chunk) + "\n", encoding="utf-8")
        ts = base_ts + idx
        os.utime(p, (ts, ts))
        files.append(p)
    return files
