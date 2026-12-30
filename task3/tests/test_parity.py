"""Parité batch / online des transformations de features."""

import math

import numpy as np
import pytest

from task3 import config as C
from task3.data import make_dataset
from task3.features import prepare_features, prepare_online


@pytest.fixture(scope="module")
def small_dataset():
    return make_dataset(n_rows=400, fraud_rate=0.05, seed=7)


def _close(left, right) -> bool:
    if isinstance(left, str) or isinstance(right, str):
        return str(left) == str(right)
    if left is None or right is None:
        return left is right
    if isinstance(left, (int, np.integer)) and isinstance(right, (int, np.integer)):
        return int(left) == int(right)
    try:
        a, b = float(left), float(right)
    except (TypeError, ValueError):
        return left == right
    if math.isnan(a) or math.isnan(b):
        return math.isnan(a) and math.isnan(b)
    return abs(a - b) <= 1e-9 * max(1.0, abs(a), abs(b))


def test_batch_online_parity(small_dataset):
    batch = prepare_features(small_dataset)
    for _, row in batch.sample(n=80, random_state=3).iterrows():
        payload = small_dataset.loc[row.name].to_dict()
        online = prepare_online(payload)
        for column in C.FEATURE_COLUMNS:
            assert _close(row[column], online[column]), (row.name, column, row[column], online[column])


def test_windows_exclude_current_transaction():
    dataset = make_dataset(n_rows=300, fraud_rate=0.05, seed=11)
    # Le premier événement du premier client n'a aucun historique.
    first = dataset.sort_values("event_time").iloc[0]
    assert first["txn_count_10m"] == 0
    assert first["amount_mean_10m"] == 0
    assert first["time_since_prev_txn_sec"] == C.NO_PREVIOUS_TXN_SENTINEL_SEC


def test_feature_frame_has_expected_columns(small_dataset):
    prepared = prepare_features(small_dataset)
    assert list(prepared.columns) == C.FEATURE_COLUMNS + [C.LABEL_COLUMN]
    assert not prepared[C.NUMERIC_FEATURES].isna().all().any()
