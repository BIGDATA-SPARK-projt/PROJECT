#!/usr/bin/env python3
"""Produce synthetic test transactions (including late, dup, invalid, is_fraud probe) to Kafka."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from fraud_streaming.synthetic_generator import generate_transactions  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Send synthetic transactions to Kafka transactions-raw")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="transactions-raw")
    parser.add_argument("--count", type=int, default=200)
    parser.add_argument("--customers", type=int, default=20)
    parser.add_argument("--invalid-rate", type=float, default=0.05)
    parser.add_argument("--late-rate", type=float, default=0.08)
    parser.add_argument("--duplicate-rate", type=float, default=0.05)
    parser.add_argument("--delay-ms", type=float, default=0.0, help="Optional pause between messages")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: v.encode("utf-8"),
        acks="all",
    )
    payloads = generate_transactions(
        num_transactions=args.count,
        num_customers=args.customers,
        invalid_rate=args.invalid_rate,
        late_rate=args.late_rate,
        duplicate_rate=args.duplicate_rate,
        include_label_probe=True,
        seed=args.seed,
    )
    try:
        for i, payload in enumerate(payloads):
            key = None
            try:
                parsed = json.loads(payload)
                if isinstance(parsed, dict) and isinstance(parsed.get("customer_id"), str):
                    key = parsed["customer_id"]
            except Exception:
                key = f"corrupt-{i}"
            producer.send(args.topic, key=key, value=payload)
            if args.delay_ms > 0:
                time.sleep(args.delay_ms / 1000.0)
        producer.flush()
    finally:
        producer.close()
    print(f"Published {len(payloads)} synthetic events to {args.topic} ({args.bootstrap_servers}).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
