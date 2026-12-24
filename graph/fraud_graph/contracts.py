"""Project a curated payment and a separate, versioned tabular score onto safe fields."""

import math
import re
from datetime import datetime, timezone


def _id(value, field):
    if not isinstance(value, str) or not value.strip() or len(value) > 128:
        raise ValueError(f"{field} absent ou invalide")
    return value


def _utc(value):
    if isinstance(value, datetime):
        # Spark writes INT96 timestamps without timezone in the UTC curated zone.
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
    elif isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            raise ValueError("event_time invalide") from None
    if not isinstance(value, datetime) or value.tzinfo is None or value.year < 2000:
        raise ValueError("event_time invalide ou sans fuseau")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _number(value, field, low, high):
    if type(value) not in (float, int) or not low <= value <= high:
        raise ValueError(f"{field} hors limites")
    return float(value)


def payment(row):
    # Never pass the original row (possibly carrying a training target) to Neo4j.
    tx = {k: _id(row.get(k), k) for k in ("transaction_id", "customer_id", "merchant_id", "device_id")}
    if row.get("schema_version") != "1.0":
        raise ValueError("schema_version attendu 1.0")
    currency = _id(row.get("currency"), "currency").upper()
    if not re.fullmatch("[A-Z]{3}", currency):
        raise ValueError("currency invalide")
    channel = _id(row.get("channel"), "channel").upper()
    if channel not in {"CARD", "ONLINE", "POS", "ATM", "MOBILE", "WIRE", "TRANSFER", "OTHER"}:
        raise ValueError("channel invalide")
    tx.update(
        event_time=_utc(row.get("event_time")),
        amount=_number(row.get("amount"), "amount", 0.01, 1_000_000),
        currency=currency, country=_id(row.get("country") or row.get("location"), "country").upper(),
        channel=channel, schema_version="1.0",
        source_topic=_id(row.get("source_topic") or row.get("source") or "curated", "source_topic"),
    )
    for key in ("source_partition", "source_offset"):
        value = row.get(key)
        if value is not None and (type(value) is not int or not 0 <= value < 2**63):
            raise ValueError(f"{key} invalide")
        tx[key] = value
    return tx


def _score(row, tx):
    for key in ("customer_id", "device_id", "merchant_id"):
        if key in row and row[key] != tx[key]:
            raise ValueError(f"{key} incohérent")
    if "event_time" in row and _utc(row["event_time"]) != tx["event_time"]:
        raise ValueError("event_time incohérent")
    features = row.get("window_features", {})
    if not isinstance(features, dict):
        raise ValueError("window_features doit être un objet plat")
    safe = {}
    for key, value in features.items():
        if key.lower() in {"is_fraud", "fraud_label", "label", "injected_group", "target"}:
            raise ValueError("Label interdit dans window_features")
        if value is not None and (type(value) not in (int, float, bool) or not math.isfinite(value)):
            raise ValueError("window_features attend des valeurs numériques, booléennes ou nulles")
        safe[key] = value
    return {
        "model_version": _id(row.get("model_version"), "model_version"),
        "feature_version": _id(row.get("feature_version"), "feature_version"),
        "fraud_score": _number(row.get("fraud_score"), "fraud_score", 0, 1),
        "window_features": safe,
    }


def prepare(transactions, scores):
    """Fail closed on conflicting replays or partial joins. Return redacted diagnostics."""
    payments, by_id, errors = {}, {}, []
    duplicates = 0
    for source, rows, dest in (("curated", transactions, payments), ("scores", scores, by_id)):
        for i, row in enumerate(rows, 1):
            try:
                if not isinstance(row, dict):
                    raise ValueError("Objet JSON attendu")
                tid = _id(row.get("transaction_id"), "transaction_id")
                if source == "curated":
                    value = payment(row)
                else:
                    if tid not in payments:
                        raise ValueError("Score sans paiement")
                    value = _score(row, payments[tid])
                if tid in dest:
                    if dest[tid] != value:
                        raise ValueError("Doublon contradictoire")
                    duplicates += 1
                else:
                    dest[tid] = value
            except (ValueError, OverflowError) as exc:
                errors.append({"source": source, "row": i, "error": str(exc)})
    for tid in sorted(payments.keys() - by_id.keys()):
        errors.append({"source": "scores", "transaction_id": tid, "error": "Score absent"})
    if not payments:
        errors.append({"source": "curated", "error": "Lot vide"})
    ordered = sorted(payments.values(), key=lambda tx: (tx["event_time"], tx["transaction_id"]))
    return ordered, by_id, duplicates, errors
