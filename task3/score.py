"""Scoring en ligne / batch à partir de l'artifact versionné."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping

import numpy as np
import pandas as pd

from . import config as C
from .features import prepare_features, prepare_online
from .model import explain_row, load_artifact


class FraudScorer:
    """Charge un artifact et produit un score de fraude explicable.

    Utilisable :
    - online : `scorer.score(payload)` pour une transaction (dict) ;
    - batch  : `scorer.score_dataframe(df)` pour un DataFrame de features ;
    - Spark  : appelé depuis `task3.streaming` (foreachBatch / mapInPandas).
    """

    def __init__(self, artifact_path: str | Path | None = None, threshold: float | None = None) -> None:
        self.artifact_path = Path(artifact_path) if artifact_path else C.DEFAULT_ARTIFACTS_DIR / C.MODEL_ARTIFACT_FILENAME
        self.artifact = load_artifact(self.artifact_path)
        self.model = self.artifact["model"]
        chosen_threshold = float(self.artifact["threshold"]) if threshold is None else float(threshold)
        if not 0.0 <= chosen_threshold <= 1.0:
            raise ValueError("Le seuil d'alerte doit être compris entre 0 et 1")
        self.threshold = chosen_threshold
        self.model_version = str(self.artifact["model_version"])
        self.feature_version = str(self.artifact.get("feature_version", C.FEATURE_VERSION))
        self.feature_columns = list(self.artifact["feature_columns"])

        if C.LABEL_COLUMN in self.feature_columns or C.LABEL_COLUMN in self.artifact.get("numeric_features", []):
            raise ValueError("Fuite de cible : le label ne doit jamais être une feature d'inférence")

    # ------------------------------------------------------------------
    # Décision et niveau de risque
    # ------------------------------------------------------------------
    def risk_level(self, score: float) -> str:
        if score >= self.threshold:
            return "high"
        if score >= self.threshold * C.MEDIUM_RISK_RATIO:
            return "medium"
        return "low"

    # ------------------------------------------------------------------
    # Scoring unitaire (online)
    # ------------------------------------------------------------------
    def score(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        features = prepare_online(payload)
        row = pd.DataFrame([[features[column] for column in self.feature_columns]], columns=self.feature_columns)
        score = float(self.model.predict_proba(row)[0, 1])
        return self._build_result(payload, features, score)

    def _build_result(self, payload: Mapping[str, Any], features: dict[str, Any], score: float) -> dict[str, Any]:
        return {
            "transaction_id": payload.get(C.TRANSACTION_ID),
            "event_time": payload.get(C.EVENT_TIME),
            "customer_id": payload.get(C.CUSTOMER_ID),
            "merchant_id": payload.get(C.MERCHANT_ID),
            "device_id": payload.get(C.DEVICE_ID),
            "fraud_score": round(score, 6),
            "threshold": self.threshold,
            "is_alert": bool(score >= self.threshold),
            "risk_level": self.risk_level(score),
            "model_name": self.artifact.get("model_name"),
            "model_version": self.model_version,
            "feature_version": self.feature_version,
            "reasons": explain_row(self.model, features),
        }

    # ------------------------------------------------------------------
    # Scoring batch (DataFrame de transactions + features de fenêtre)
    # ------------------------------------------------------------------
    def score_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        prepared = prepare_features(df)
        features_only = prepared[self.feature_columns]
        scores = self.model.predict_proba(features_only)[:, 1]

        result = df.copy()
        result["fraud_score"] = np.round(scores.astype(float), 6)
        result["threshold"] = self.threshold
        result["is_alert"] = result["fraud_score"] >= self.threshold
        result["risk_level"] = np.where(
            result["fraud_score"] >= self.threshold,
            "high",
            np.where(result["fraud_score"] >= self.threshold * C.MEDIUM_RISK_RATIO, "medium", "low"),
        )
        result["model_version"] = self.model_version
        result["feature_version"] = self.feature_version
        return result


def load_scorer(artifact_path: str | Path | None = None, threshold: float | None = None) -> FraudScorer:
    return FraudScorer(artifact_path, threshold=threshold)
