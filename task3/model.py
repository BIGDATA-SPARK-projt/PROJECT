"""Construction, entraînement, sélection et explication des modèles de fraude."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from . import config as C
from .evaluate import compute_binary_metrics, select_threshold


# ---------------------------------------------------------------------------
# Préprocesseur commun
# ---------------------------------------------------------------------------
def build_preprocessor() -> ColumnTransformer:
    """Imputation + normalisation des numériques, one-hot des catégorielles."""
    numeric_pipeline = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
        ]
    )
    categorical_pipeline = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="most_frequent")),
            ("onehot", OneHotEncoder(handle_unknown="ignore", sparse_output=False)),
        ]
    )
    return ColumnTransformer(
        transformers=[
            ("num", numeric_pipeline, list(C.NUMERIC_FEATURES)),
            ("cat", categorical_pipeline, list(C.CATEGORICAL_FEATURES)),
        ],
        remainder="drop",
    )


def build_candidate_models() -> dict[str, Pipeline]:
    """Deux familles comparées : baseline linéaire et modèle non linéaire."""
    return {
        "logistic_regression": Pipeline(
            steps=[
                ("preprocessor", build_preprocessor()),
                (
                    "classifier",
                    LogisticRegression(
                        class_weight="balanced",
                        max_iter=2000,
                        solver="lbfgs",
                        random_state=C.RANDOM_SEED,
                    ),
                ),
            ]
        ),
        "random_forest": Pipeline(
            steps=[
                ("preprocessor", build_preprocessor()),
                (
                    "classifier",
                    RandomForestClassifier(
                        n_estimators=200,
                        max_depth=10,
                        min_samples_leaf=4,
                        class_weight="balanced_subsample",
                        n_jobs=-1,
                        random_state=C.RANDOM_SEED,
                    ),
                ),
            ]
        ),
    }


# ---------------------------------------------------------------------------
# Entraînement et sélection
# ---------------------------------------------------------------------------
def fit_candidate(
    name: str,
    model: Pipeline,
    X_train: pd.DataFrame,
    y_train: pd.Series,
    X_val: pd.DataFrame,
    y_val: pd.Series,
) -> dict[str, Any]:
    model.fit(X_train, y_train)
    val_scores = model.predict_proba(X_val)[:, 1]
    threshold = select_threshold(y_val, val_scores, default=C.DEFAULT_ALERT_THRESHOLD)
    metrics_at_threshold = compute_binary_metrics(y_val, val_scores, threshold)
    metrics_at_half = compute_binary_metrics(y_val, val_scores, 0.5)
    return {
        "name": name,
        "model": model,
        "threshold": threshold,
        "validation_metrics": metrics_at_threshold,
        "validation_metrics_threshold_0_5": metrics_at_half,
    }


def train_and_select(
    X_train: pd.DataFrame,
    y_train: pd.Series,
    X_val: pd.DataFrame,
    y_val: pd.Series,
) -> dict[str, Any]:
    """Entraîne les candidats, choisit le meilleur par PR-AUC de validation."""
    candidates = build_candidate_models()
    results: dict[str, dict[str, Any]] = {}
    for name, model in candidates.items():
        results[name] = fit_candidate(name, model, X_train, y_train, X_val, y_val)

    def _rank_key(item: tuple[str, dict[str, Any]]) -> tuple[float, float]:
        metrics = item[1]["validation_metrics"]
        pr_auc = metrics["pr_auc"] if metrics["pr_auc"] is not None else -1.0
        return (float(pr_auc), float(metrics["f1"]))

    best_name, best_result = max(results.items(), key=_rank_key)
    return {
        "best_name": best_name,
        "best": best_result,
        "candidates": results,
    }


# ---------------------------------------------------------------------------
# Explication des scores
# ---------------------------------------------------------------------------
def _clean_feature_name(raw_name: str) -> str:
    name = raw_name.split("__", 1)[-1]
    if name.startswith("channel_"):
        return "channel=" + name[len("channel_") :]
    if name.startswith("country_"):
        return "country=" + name[len("country_") :]
    return name


def explain_row(model: Pipeline, row: pd.Series | dict[str, Any], top_k: int = 3) -> list[dict[str, Any]]:
    """Retourne les principaux facteurs associés au score.

    - Régression logistique : contribution locale `valeur transformée × coefficient`.
    - Forêt aléatoire : importance globale des variables (pas une explication
      locale exacte ; documenté comme tel).
    """
    try:
        frame = row.to_frame().T if isinstance(row, pd.Series) else pd.DataFrame([row])
        preprocessor = model.named_steps["preprocessor"]
        classifier = model.named_steps["classifier"]
        transformed = np.asarray(preprocessor.transform(frame), dtype=float)
        names = [_clean_feature_name(str(n)) for n in preprocessor.get_feature_names_out()]

        if hasattr(classifier, "coef_"):
            coefs = np.asarray(classifier.coef_).ravel()
            contributions = transformed[0] * coefs
            order = np.argsort(contributions)[::-1]
            reasons = []
            for index in order[:top_k]:
                if contributions[index] <= 0:
                    continue
                reasons.append(
                    {
                        "feature": names[index],
                        "contribution": round(float(contributions[index]), 6),
                        "value": round(float(transformed[0][index]), 6),
                        "scope": "local",
                    }
                )
            return reasons

        if hasattr(classifier, "feature_importances_"):
            importances = np.asarray(classifier.feature_importances_).ravel()
            order = np.argsort(importances)[::-1]
            return [
                {
                    "feature": names[index],
                    "importance": round(float(importances[index]), 6),
                    "value": round(float(transformed[0][index]), 6),
                    "scope": "global",
                }
                for index in order[:top_k]
                if importances[index] > 0
            ]
    except Exception:
        return []
    return []


# ---------------------------------------------------------------------------
# Artifact versionné
# ---------------------------------------------------------------------------
def build_artifact(
    *,
    best: dict[str, Any],
    comparison: dict[str, dict[str, Any]],
    test_metrics: dict[str, Any],
    test_metrics_threshold_0_5: dict[str, Any],
    split_info: dict[str, Any],
) -> dict[str, Any]:
    return {
        "model_version": C.MODEL_VERSION,
        "feature_version": C.FEATURE_VERSION,
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "model_name": best["name"],
        "model": best["model"],
        "threshold": float(best["threshold"]),
        "feature_columns": list(C.FEATURE_COLUMNS),
        "numeric_features": list(C.NUMERIC_FEATURES),
        "categorical_features": list(C.CATEGORICAL_FEATURES),
        "label_column": C.LABEL_COLUMN,
        "validation_metrics": best["validation_metrics"],
        "test_metrics": test_metrics,
        "test_metrics_threshold_0_5": test_metrics_threshold_0_5,
        "comparison": {
            name: {
                "threshold": result["threshold"],
                "validation_metrics": result["validation_metrics"],
            }
            for name, result in comparison.items()
        },
        "split": split_info,
    }


def save_artifact(artifact: dict[str, Any], path: str | Path) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(artifact, target, compress=3)
    return target


def load_artifact(path: str | Path) -> dict[str, Any]:
    target = Path(path)
    if not target.exists():
        raise FileNotFoundError(
            f"Artifact introuvable : {target}. Lancez d'abord `python -m task3.train`."
        )
    artifact = joblib.load(target)
    required = {"model", "threshold", "model_version", "feature_columns"}
    missing = required - set(artifact)
    if missing:
        raise ValueError(f"Artifact invalide, clés manquantes : {sorted(missing)}")
    return artifact
