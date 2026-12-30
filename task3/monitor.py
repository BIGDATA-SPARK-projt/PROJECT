"""Surveillance de la dérive des features et de la performance différée.

- Dérive des features : PSI (Population Stability Index) pour les numériques,
  distance de variation totale pour les catégorielles.
- Performance différée : lorsque les labels `is_fraud` arrivent après coup,
  calcule les métriques du modèle sur une période récente.

Interprétation usuelle du PSI / de la distance :
< 0.10 stable · 0.10–0.25 dérive modérée · >= 0.25 dérive significative.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from . import config as C
from .data import load_dataset
from .evaluate import compute_binary_metrics


def _numeric(values: Any) -> np.ndarray:
    array = pd.to_numeric(pd.Series(values), errors="coerce").dropna().to_numpy(dtype=float)
    return array[np.isfinite(array)]


def population_stability_index(expected: Any, actual: Any, buckets: int = 10) -> float | None:
    """PSI entre une distribution de référence et une distribution courante."""
    reference = _numeric(expected)
    current = _numeric(actual)
    if reference.size == 0 or current.size == 0:
        return None
    if reference.size < 2:
        return 0.0

    quantiles = np.quantile(reference, np.linspace(0.0, 1.0, buckets + 1))
    interior = np.unique(quantiles[1:-1])
    if interior.size == 0:
        interior = np.array([float(np.median(reference))])

    bin_count = interior.size + 1
    reference_counts = np.bincount(np.digitize(reference, interior), minlength=bin_count)
    current_counts = np.bincount(np.digitize(current, interior), minlength=bin_count)

    epsilon = 1e-6
    reference_pct = reference_counts / reference.size + epsilon
    current_pct = current_counts / current.size + epsilon
    return float(np.sum((current_pct - reference_pct) * np.log(current_pct / reference_pct)))


def categorical_drift(reference: Any, actual: Any) -> float | None:
    """Distance de variation totale entre deux distributions catégorielles (0 à 1)."""
    ref = pd.Series(reference).fillna("missing").astype(str).value_counts(normalize=True)
    cur = pd.Series(actual).fillna("missing").astype(str).value_counts(normalize=True)
    if ref.empty or cur.empty:
        return None
    categories = ref.index.union(cur.index)
    diff = (cur.reindex(categories, fill_value=0.0) - ref.reindex(categories, fill_value=0.0)).abs()
    return float(0.5 * diff.sum())


def _status(score: float | None) -> str:
    if score is None:
        return "unknown"
    if score < 0.10:
        return "stable"
    if score < 0.25:
        return "moderate"
    return "significant"


def compute_feature_drift(
    reference_df: pd.DataFrame,
    current_df: pd.DataFrame,
    numeric_features: list[str] | None = None,
    categorical_features: list[str] | None = None,
) -> dict[str, Any]:
    """Calcule la dérive par feature entre un jeu de référence et un flux courant."""
    numeric = list(numeric_features or C.NUMERIC_FEATURES)
    categorical = list(categorical_features or C.CATEGORICAL_FEATURES)
    report: dict[str, Any] = {}
    for column in numeric:
        if column not in reference_df.columns or column not in current_df.columns:
            continue
        value = population_stability_index(reference_df[column], current_df[column])
        report[column] = {
            "type": "numeric",
            "metric": "psi",
            "value": None if value is None else round(value, 6),
            "status": _status(value),
        }
    for column in categorical:
        if column not in reference_df.columns or column not in current_df.columns:
            continue
        value = categorical_drift(reference_df[column], current_df[column])
        report[column] = {
            "type": "categorical",
            "metric": "total_variation_distance",
            "value": None if value is None else round(value, 6),
            "status": _status(value),
        }
    return report


def compute_delayed_performance(scored_df: pd.DataFrame, threshold: float = 0.5) -> dict[str, Any]:
    """Métriques réelles une fois les labels disponibles après la décision."""
    missing = {C.LABEL_COLUMN, "fraud_score"} - set(scored_df.columns)
    if missing:
        raise ValueError(f"Colonnes manquantes pour l'évaluation différée : {sorted(missing)}")
    metrics = compute_binary_metrics(
        scored_df[C.LABEL_COLUMN].astype(int), scored_df["fraud_score"].astype(float), threshold
    )
    metrics["mean_score"] = float(scored_df["fraud_score"].mean())
    metrics["alert_rate"] = float((scored_df["fraud_score"] >= threshold).mean())
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description="Surveillance dérive et performance différée (Tâche 3)")
    parser.add_argument("--reference", default=None, help="Jeu de référence (CSV/Parquet)")
    parser.add_argument("--current", default=None, help="Flux courant à comparer (CSV/Parquet)")
    parser.add_argument("--scored", default=None, help="Transactions scorées avec label is_fraud pour évaluation différée")
    parser.add_argument("--threshold", type=float, default=0.5)
    parser.add_argument("--output", default=None, help="Fichier JSON de sortie")
    args = parser.parse_args()

    output: dict[str, Any] = {}
    if args.reference and args.current:
        reference = load_dataset(args.reference)
        current = load_dataset(args.current)
        output["feature_drift"] = compute_feature_drift(reference, current)
    if args.scored:
        scored = load_dataset(args.scored)
        output["delayed_performance"] = compute_delayed_performance(scored, args.threshold)
    if not output:
        parser.error("Fournir --reference et --current, et/ou --scored")

    text = json.dumps(output, ensure_ascii=False, indent=2, default=str)
    print(text)
    if args.output:
        Path(args.output).write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
