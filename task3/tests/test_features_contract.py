"""Contrat de features : pas de fuite de cible, stabilité online."""

import math

from task3 import config as C
from task3.features import prepare_online


def test_label_is_never_a_feature():
    assert C.LABEL_COLUMN not in C.FEATURE_COLUMNS
    assert C.LABEL_COLUMN not in C.NUMERIC_FEATURES
    assert C.LABEL_COLUMN not in C.CATEGORICAL_FEATURES
    assert set(C.NUMERIC_FEATURES).isdisjoint(C.CATEGORICAL_FEATURES)
    assert C.FEATURE_COLUMNS == C.NUMERIC_FEATURES + C.CATEGORICAL_FEATURES


def test_prepare_online_ignores_label():
    payload = {
        "transaction_id": "T1",
        "event_time": "2026-01-10T03:15:00Z",
        "customer_id": "C1",
        "amount": 120.0,
        "channel": "web",
        "country": "FR",
        "amount_mean_10m": 50.0,
        "amount_std_10m": 10.0,
        "txn_count_10m": 3,
        "merchant_count_10m": 2,
        "device_count_10m": 1,
        "time_since_prev_txn_sec": 30,
    }
    clean = prepare_online(payload)
    with_label = prepare_online({**payload, C.LABEL_COLUMN: 1})
    assert clean == with_label
    assert C.LABEL_COLUMN not in clean
    assert set(clean) == set(C.FEATURE_COLUMNS)


def test_prepare_online_defaults_without_history():
    features = prepare_online(
        {"transaction_id": "T2", "event_time": "2026-01-10T12:00:00Z", "amount": 20.0, "channel": "pos", "country": "FR"}
    )
    assert features["txn_count_10m"] == 0.0
    assert features["amount_deviation"] == 0.0
    assert features["amount_ratio_to_mean"] == 20.0
    assert features["hour_of_day"] == 12
    assert features["is_night"] == 0
    assert features["txn_time_since_prev_log1p"] == math.log1p(C.NO_PREVIOUS_TXN_SENTINEL_SEC)


def test_unknown_categories_are_neutralized():
    features = prepare_online({"transaction_id": "T3", "event_time": "2026-01-10T23:00:00Z", "amount": 10.0})
    assert features["channel"] == "unknown"
    assert features["country"] == "unknown"
    assert features["is_night"] == 1
