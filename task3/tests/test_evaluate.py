"""Métriques et sélection de seuil."""

import numpy as np

from task3.evaluate import compute_binary_metrics, select_threshold


def test_perfect_separation_metrics():
    y_true = [0, 0, 0, 1, 1]
    scores = [0.05, 0.10, 0.20, 0.80, 0.95]
    metrics = compute_binary_metrics(y_true, scores, threshold=0.5)
    assert metrics["precision"] == 1.0
    assert metrics["recall"] == 1.0
    assert metrics["f1"] == 1.0
    assert metrics["false_positives"] == 0
    assert metrics["false_negatives"] == 0
    assert metrics["pr_auc"] == 1.0
    assert metrics["roc_auc"] == 1.0


def test_imbalanced_metrics_and_threshold():
    rng = np.random.default_rng(0)
    y_true = rng.binomial(1, 0.05, size=2000)
    scores = np.where(y_true == 1, rng.uniform(0.5, 1.0, size=2000), rng.uniform(0.0, 0.6, size=2000))
    threshold = select_threshold(y_true, scores)
    assert 0.0 <= threshold <= 1.0
    metrics = compute_binary_metrics(y_true, scores, threshold)
    # Les fraudes sont globalement mieux notées que le bruit.
    assert metrics["pr_auc"] > 0.5
    assert metrics["recall"] > 0.5
    assert metrics["positives"] == int(y_true.sum())


def test_single_class_does_not_crash():
    metrics = compute_binary_metrics([0, 0, 0], [0.1, 0.2, 0.3], threshold=0.5)
    assert metrics["pr_auc"] is None
    assert select_threshold([0, 0, 0], [0.1, 0.2, 0.3], default=0.42) == 0.42
