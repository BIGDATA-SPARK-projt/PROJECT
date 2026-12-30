"""Surveillance : dérive de features et performance différée."""

import numpy as np
import pandas as pd

from task3.data import make_dataset
from task3.monitor import (
    categorical_drift,
    compute_delayed_performance,
    compute_feature_drift,
    population_stability_index,
)


def test_psi_zero_for_identical_distributions():
    rng = np.random.default_rng(0)
    values = rng.normal(size=2000)
    psi = population_stability_index(values, values)
    assert psi is not None
    assert abs(psi) < 1e-9


def test_psi_detects_shift():
    rng = np.random.default_rng(1)
    reference = rng.normal(0.0, 1.0, size=3000)
    current = rng.normal(3.0, 1.0, size=3000)
    psi = population_stability_index(reference, current)
    assert psi is not None and psi > 0.25


def test_categorical_drift():
    assert categorical_drift(["web", "pos"], ["web", "pos"]) == 0.0
    drift = categorical_drift(["web", "web", "pos"], ["web", "pos", "pos"])
    assert 0.0 < drift <= 1.0


def test_feature_drift_report_and_delayed_performance():
    reference = make_dataset(n_rows=1500, fraud_rate=0.05, seed=1)
    current = make_dataset(n_rows=800, fraud_rate=0.05, seed=2)
    report = compute_feature_drift(reference, current)
    assert "amount" in report and "channel" in report
    assert report["amount"]["metric"] == "psi"
    assert report["channel"]["metric"] == "total_variation_distance"
    assert all(item["status"] in {"stable", "moderate", "significant", "unknown"} for item in report.values())

    scored = reference.copy()
    scored["fraud_score"] = np.where(scored["is_fraud"] == 1, 0.9, 0.1)
    performance = compute_delayed_performance(scored, threshold=0.5)
    assert performance["precision"] == 1.0
    assert performance["recall"] == 1.0
    assert performance["support"] == len(scored)
