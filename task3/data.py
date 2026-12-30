"""Générateur de transactions synthétiques pour le développement local du lot 3.

Le vrai générateur du projet est fourni par l'équipe. Ce module sert à :
- disposer d'un jeu reproductible pour entraîner/tester le pipeline ML ;
- injecter des fraudes contrôlées (montant inhabituel, appareil partagé, etc.) ;
- calculer les features de fenêtre du Membre 2 selon la même sémantique :
  fenêtre glissante de 10 minutes sur les transactions STRICTEMENT antérieures.
"""

from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np
import pandas as pd

from . import config as C

DEVICE_SHARED_POOL = [f"DEV-SHARED-{i:02d}" for i in range(8)]
CURRENCY_BY_COUNTRY = {"FR": "EUR", "DE": "EUR", "ES": "EUR", "US": "USD", "GB": "GBP", "TN": "TND", "DZ": "DZD", "MA": "MAD"}


def _random_time(rng: np.random.Generator, start: datetime, days: int) -> datetime:
    seconds = rng.uniform(0, days * 24 * 3600)
    return start + timedelta(seconds=float(seconds))


def generate_transactions(
    n_rows: int = C.DEFAULT_SYNTHETIC_ROWS,
    fraud_rate: float = C.DEFAULT_FRAUD_RATE,
    seed: int = C.RANDOM_SEED,
    n_customers: int = 350,
    n_merchants: int = 120,
    days: int = 14,
) -> pd.DataFrame:
    """Génère un flux déséquilibré de transactions avec fraudes injectées."""
    rng = np.random.default_rng(seed)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)

    # --- Profils clients ---------------------------------------------------
    customer_ids = [f"CUST-{i:05d}" for i in range(n_customers)]
    customer_country = rng.choice(C.COUNTRY_VALUES, size=n_customers)
    customer_channel = rng.choice(C.CHANNEL_VALUES, size=n_customers, p=[0.45, 0.25, 0.30])
    customer_base_amount = rng.lognormal(mean=np.log(45.0), sigma=0.6, size=n_customers)
    customer_devices = {
        cid: [f"DEV-{cid}-{j}" for j in range(int(rng.integers(1, 3)))]
        for cid in customer_ids
    }

    merchant_ids = [f"MERCH-{i:04d}" for i in range(n_merchants)]
    rows: list[dict[str, Any]] = []

    def _base_row(transaction_id: str, event_time: datetime, c_idx: int, amount: float, fraud: int) -> dict[str, Any]:
        cid = customer_ids[c_idx]
        country = str(customer_country[c_idx])
        if fraud and rng.random() < 0.35:
            country = str(rng.choice([c for c in C.COUNTRY_VALUES if c != country]))
        channel = str(customer_channel[c_idx])
        if fraud and rng.random() < 0.35:
            channel = str(rng.choice([c for c in C.CHANNEL_VALUES if c != channel]))
        return {
            "transaction_id": transaction_id,
            "event_time": event_time,
            "customer_id": cid,
            "merchant_id": str(rng.choice(merchant_ids)),
            "device_id": str(rng.choice(customer_devices[cid])),
            "amount": round(float(amount), 2),
            "currency": CURRENCY_BY_COUNTRY.get(country, "EUR"),
            "country": country,
            "channel": channel,
            "is_fraud": int(fraud),
        }

    # --- Transactions normales --------------------------------------------
    normal_count = int(round(n_rows * (1 - fraud_rate)))
    for i in range(normal_count):
        c_idx = int(rng.integers(0, n_customers))
        amount = customer_base_amount[c_idx] * rng.lognormal(mean=0.0, sigma=0.35)
        rows.append(_base_row(f"TXN-N-{i:07d}", _random_time(rng, start, days), c_idx, amount, 0))

    # --- Fraudes injectées -------------------------------------------------
    fraud_count = int(round(n_rows * fraud_rate))
    shared_device_events = 0
    for i in range(fraud_count):
        pattern = rng.choice(["high_amount", "burst", "shared_device", "unusual_context"], p=[0.45, 0.20, 0.20, 0.15])
        c_idx = int(rng.integers(0, n_customers))
        event_time = _random_time(rng, start, days)

        if pattern == "high_amount":
            amount = customer_base_amount[c_idx] * rng.uniform(5.0, 14.0) + 20.0
            row = _base_row(f"TXN-F-{i:07d}", event_time, c_idx, amount, 1)
            if rng.random() < 0.6:
                row["device_id"] = f"DEV-NEW-{c_idx}-{i}"
        elif pattern == "burst":
            # Série de paiements très rapprochés pour le même client.
            amount = customer_base_amount[c_idx] * rng.uniform(1.0, 3.0)
            row = _base_row(f"TXN-F-{i:07d}", event_time, c_idx, amount, 1)
            if shared_device_events < fraud_count * 0.15:
                row["device_id"] = str(rng.choice(DEVICE_SHARED_POOL))
                shared_device_events += 1
        elif pattern == "shared_device":
            device = str(rng.choice(DEVICE_SHARED_POOL))
            row = _base_row(f"TXN-F-{i:07d}", event_time, c_idx, customer_base_amount[c_idx] * rng.uniform(1.5, 5.0), 1)
            row["device_id"] = device
        else:
            amount = customer_base_amount[c_idx] * rng.uniform(1.2, 4.0)
            row = _base_row(f"TXN-F-{i:07d}", event_time, c_idx, amount, 1)
        rows.append(row)

    df = pd.DataFrame(rows)
    df = df.sort_values("event_time", kind="mergesort").reset_index(drop=True)
    return df


def _empty_window() -> dict[str, Any]:
    return {
        "amount_mean_10m": 0.0,
        "amount_std_10m": 0.0,
        "txn_count_10m": 0,
        "merchant_count_10m": 0,
        "device_count_10m": 0,
        "time_since_prev_txn_sec": C.NO_PREVIOUS_TXN_SENTINEL_SEC,
    }


def add_window_features(df: pd.DataFrame) -> pd.DataFrame:
    """Calcule les features de fenêtre 10 min strictement antérieures.

    Sémantique : pour un événement au temps t, la fenêtre contient les
    transactions du même client dont le temps est dans [t - 10 min, t[.
    Les événements d'un même horodatage ne se voient pas entre eux.
    """
    data = df.sort_values("event_time", kind="mergesort").copy()
    data["event_time"] = pd.to_datetime(data["event_time"], utc=True)
    out = pd.DataFrame(index=data.index)

    window = timedelta(minutes=C.WINDOW_MINUTES)
    states: dict[str, deque[tuple[pd.Timestamp, float, str, str]]] = defaultdict(deque)
    last_seen: dict[str, pd.Timestamp] = {}
    features_by_index: dict[Any, dict[str, Any]] = {}

    for timestamp, group in data.groupby("event_time", sort=True):
        # 1) Calculer les features avec l'état AVANT ce timestamp.
        for idx, row in group.iterrows():
            cid = row["customer_id"]
            state = states[cid]
            threshold = timestamp - window
            # Élaguer les événements trop anciens.
            while state and state[0][0] < threshold:
                state.popleft()

            features: dict[str, Any] = _empty_window()
            if state:
                amounts = [entry[1] for entry in state]
                count = len(amounts)
                total = float(sum(amounts))
                mean = total / count
                variance = max(float(sum(a * a for a in amounts)) / count - mean * mean, 0.0)
                features.update(
                    amount_mean_10m=mean,
                    amount_std_10m=float(np.sqrt(variance)),
                    txn_count_10m=count,
                    merchant_count_10m=len({entry[2] for entry in state}),
                    device_count_10m=len({entry[3] for entry in state}),
                )
            if cid in last_seen:
                features["time_since_prev_txn_sec"] = max((timestamp - last_seen[cid]).total_seconds(), 0.0)
            features_by_index[idx] = features

        # 2) Mettre à jour l'état avec les événements de ce timestamp.
        for _, row in group.iterrows():
            cid = row["customer_id"]
            states[cid].append((timestamp, float(row["amount"]), str(row["merchant_id"]), str(row["device_id"])))
            last_seen[cid] = timestamp

    for idx in data.index:
        for key, value in features_by_index[idx].items():
            out.loc[idx, key] = value

    for column in C.UPSTREAM_WINDOW_FEATURES:
        data[column] = out[column]
    return data.reset_index(drop=True)


def make_dataset(
    n_rows: int = C.DEFAULT_SYNTHETIC_ROWS,
    fraud_rate: float = C.DEFAULT_FRAUD_RATE,
    seed: int = C.RANDOM_SEED,
) -> pd.DataFrame:
    """Transactions + features de fenêtre, prêtes pour `features.prepare_features`."""
    transactions = generate_transactions(n_rows=n_rows, fraud_rate=fraud_rate, seed=seed)
    return add_window_features(transactions)


def save_dataset(df: pd.DataFrame, path: str) -> None:
    if path.lower().endswith(".parquet"):
        df.to_parquet(path, index=False)
    else:
        df.to_csv(path, index=False)


def load_dataset(path: str) -> pd.DataFrame:
    if path.lower().endswith(".parquet"):
        return pd.read_parquet(path)
    return pd.read_csv(path)
