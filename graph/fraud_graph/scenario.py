"""Controlled transactions and an independent tabular reference for the graph demo."""

from datetime import datetime, timedelta, timezone
from math import exp, log
from random import Random


MODEL_VERSION = "demo-logit-1.0"
TRAIN_START = datetime(2025, 1, 1, tzinfo=timezone.utc)
TEST_START = TRAIN_START + timedelta(days=1, hours=8)


def _time(start: datetime, minute: int) -> str:
    return (start + timedelta(minutes=minute)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _payment(rng: Random, unusual: bool) -> dict:
    """Both populations overlap, including large legitimate payments."""
    median = 1700 if unusual else 190
    return {
        "amount": round(rng.lognormvariate(log(median), 0.8), 2),
        "channel": "ONLINE" if rng.random() < (0.85 if unusual else 0.35) else "CARD",
        "country": "FR" if rng.random() < (0.75 if unusual else 0.08) else "MA",
    }


def _history():
    rng = Random(507)
    for minute in range(1440):
        fraud = rng.random() < 0.075
        # A fraction of historical fraud looks like ordinary spending.
        payment = _payment(rng, unusual=fraud and rng.random() < 0.8)
        yield {"event_time": _time(TRAIN_START, minute), **payment}, int(fraud)


def _features(payment: dict) -> tuple[float, bool, bool]:
    return log(payment["amount"] / 190), payment["channel"] == "ONLINE", payment["country"] != "MA"


def _probability(weights, features) -> float:
    intercept, amount, online, abroad = weights
    x, y, z = features
    return 1 / (1 + exp(-(intercept + amount * x + online * y + abroad * z)))


def _train() -> list[float]:
    """Batch gradient descent on mean binary cross-entropy, history only."""
    samples = [(_features(row), label) for row, label in _history()]
    weights = [0.0] * 4
    for _ in range(200):
        gradient = [0.0] * 4
        for features, label in samples:
            error = _probability(weights, features) - label
            for k, value in enumerate((1, *features)):
                gradient[k] += error * value
        for k in range(4):
            weights[k] -= 0.8 * gradient[k] / len(samples)
    return weights


def _score(row: dict, weights: list[float]) -> dict:
    return {
        "transaction_id": row["transaction_id"],
        "customer_id": row["customer_id"],
        "event_time": row["event_time"],
        "model_version": MODEL_VERSION,
        "feature_version": "demo-payment-1.0",
        "window_features": {},
        "fraud_score": round(_probability(weights, _features(row)), 8),
    }


def _injections() -> dict:
    """Map minute to (customer, device, merchant, ground truth group)."""
    events = {}
    for i in range(6):
        events[30 + i * 2] = (121 + i, 207, 184, "A")  # Same device and merchant.
        events[150 + i * 2] = (132 + i, 132 + i, 156, "C")  # Merchant only.
        events[240 + i * 2] = (146 + i, 146 + i, 167, None)  # Popular shop.
    for i in range(5):
        events[95 + i * 2] = (127 + i, 183, 171 + i, "B")  # Merchant hopping.
    for i in range(4):
        events[14 + i * 42] = (138 + i, 189, 191 + i, "D")  # Slow sharing.
        events[200 + i * 2] = (142 + i, 216, 201 + i, None)  # Shared terminal.
    return events


def generate() -> tuple[list[dict], list[dict], list[dict]]:
    """Return separate transactions, model scores and offline labels sorted by UTC time."""
    weights = _train()
    rng = Random(508)
    events = _injections()
    transactions, labels = [], []
    for minute in range(320):
        customer = rng.randint(1, 120)
        device, merchant = customer, rng.randint(1, 150)
        single_fraud = minute in {9, 63, 177, 230, 279, 299, 318}
        # One ordinary-looking fraud and one unusually large legitimate purchase.
        payment = _payment(rng, unusual=(single_fraud and minute != 318) or minute == 270)
        group = None
        if minute in events:
            customer, device, merchant, group = events[minute]
            payment.update(channel="ONLINE", country="MA")
        txid = f"TX-{minute + 1:04}"
        transactions.append({
            "transaction_id": txid,
            "event_time": _time(TEST_START, minute),
            "customer_id": f"C-{customer:03}",
            "merchant_id": f"M-{merchant:03}",
            "device_id": f"D-{device:03}",
            "schema_version": "1.0",
            "source": "demo-m5",
            "currency": "MAD",
            **payment,
        })
        labels.append({
            "transaction_id": txid,
            "is_fraud": int(group is not None or single_fraud),
            "injected_group": group,
        })
    return transactions, [_score(row, weights) for row in transactions], labels
