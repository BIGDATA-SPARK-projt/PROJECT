"""Métriques d'évaluation adaptées au déséquilibre des classes."""

from __future__ import annotations

from typing import Any

import numpy as np
from sklearn.metrics import average_precision_score, confusion_matrix, precision_recall_curve, roc_auc_score


def _safe_divide(numerator: float, denominator: float) -> float:
    return float(numerator / denominator) if denominator else 0.0


def compute_binary_metrics(y_true: Any, y_score: Any, threshold: float) -> dict[str, Any]:
    """Calcule les métriques de classification binaire à un seuil donné.

    `pr_auc` (average precision) est la métrique principale en cas de fort
    déséquilibre. `roc_auc` est fournie à titre complémentaire.
    """
    truth = np.asarray(y_true, dtype=int).ravel()
    scores = np.asarray(y_score, dtype=float).ravel()
    if truth.shape[0] != scores.shape[0]:
        raise ValueError("y_true et y_score doivent avoir la même longueur")

    predictions = (scores >= threshold).astype(int)
    tn, fp, fn, tp = confusion_matrix(truth, predictions, labels=[0, 1]).ravel()
    precision = _safe_divide(tp, tp + fp)
    recall = _safe_divide(tp, tp + fn)
    f1 = _safe_divide(2 * precision * recall, precision + recall) if (precision + recall) else 0.0
    fbeta = _safe_divide((1 + 4) * precision * recall, 4 * precision + recall) if (4 * precision + recall) else 0.0
    specificity = _safe_divide(tn, tn + fp)
    fpr = _safe_divide(fp, fp + tn)
    accuracy = _safe_divide(tp + tn, truth.size)

    both_classes = len(np.unique(truth)) == 2
    pr_auc = float(average_precision_score(truth, scores)) if both_classes else None
    roc_auc = float(roc_auc_score(truth, scores)) if both_classes else None

    return {
        "threshold": float(threshold),
        "support": int(truth.size),
        "positives": int(truth.sum()),
        "negatives": int(truth.size - truth.sum()),
        "true_positives": int(tp),
        "false_positives": int(fp),
        "true_negatives": int(tn),
        "false_negatives": int(fn),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "f2": fbeta,
        "specificity": specificity,
        "false_positive_rate": fpr,
        "accuracy": accuracy,
        "alert_rate": _safe_divide(tp + fp, truth.size),
        "pr_auc": pr_auc,
        "roc_auc": roc_auc,
    }


def select_threshold(y_true: Any, y_score: Any, default: float = 0.5) -> float:
    """Choisit le seuil maximisant le F1 sur un jeu de validation.

    En cas d'égalité, le seuil le plus élevé est retenu (moins d'alertes).
    Retourne `default` si les classes sont insuffisantes pour calculer la
    courbe précision-rappel.
    """
    truth = np.asarray(y_true, dtype=int).ravel()
    scores = np.asarray(y_score, dtype=float).ravel()
    if len(np.unique(truth)) < 2:
        return float(default)

    precision, recall, thresholds = precision_recall_curve(truth, scores)
    if thresholds.size == 0:
        return float(default)

    # precision_recall_curve retourne un point final sans threshold associé.
    precision = precision[:-1]
    recall = recall[:-1]
    denominator = precision + recall
    f1 = np.divide(2 * precision * recall, denominator, out=np.zeros_like(denominator), where=denominator > 0)

    best_score = float(np.max(f1))
    best_indices = np.flatnonzero(np.isclose(f1, best_score, rtol=0.0, atol=1e-12))
    best_index = int(best_indices[-1])  # seuil le plus élevé à F1 maximal
    return float(thresholds[best_index])


def threshold_candidates(y_true: Any, y_score: Any, n_points: int = 10) -> list[dict[str, Any]]:
    """Aperçu des métriques pour plusieurs seuils (rapport d'expérimentation)."""
    scores = np.asarray(y_score, dtype=float).ravel()
    if scores.size == 0:
        return []
    grid = np.unique(np.clip(np.quantile(scores, np.linspace(0.0, 1.0, n_points)), 0.0, 1.0))
    grid = np.union1d(grid, [0.5])
    return [compute_binary_metrics(y_true, scores, float(threshold)) for threshold in grid]
