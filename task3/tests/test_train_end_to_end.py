"""Tests de bout en bout de l'entraînement et du scoring."""

import json

import pandas as pd

from task3 import config as C
from task3.data import make_dataset
from task3.model import load_artifact
from task3.score import FraudScorer, load_scorer
from task3.train import run_training
from task3.score_cli import demo_payloads


def test_training_produces_versioned_artifact(trained_artifact_dir):
    artifact_path = trained_artifact_dir / C.MODEL_ARTIFACT_FILENAME
    assert artifact_path.exists()
    assert (trained_artifact_dir / C.METADATA_FILENAME).exists()
    assert (trained_artifact_dir / C.METRICS_FILENAME).exists()
    assert (trained_artifact_dir / C.REPORT_FILENAME).exists()

    artifact = load_artifact(artifact_path)
    assert artifact["model_version"] == C.MODEL_VERSION
    assert artifact["feature_version"] == C.FEATURE_VERSION
    assert C.LABEL_COLUMN not in artifact["feature_columns"]
    assert artifact["model_name"] in {"logistic_regression", "random_forest"}
    assert 0.0 <= artifact["threshold"] <= 1.0
    assert artifact["test_metrics"]["support"] > 0
    assert artifact["test_metrics"]["pr_auc"] is not None

    metadata = json.loads((trained_artifact_dir / C.METADATA_FILENAME).read_text(encoding="utf-8"))
    assert "model" not in metadata  # le modèle binaire n'est pas dans metadata.json
    assert metadata["model_version"] == artifact["model_version"]


def test_scorer_returns_contract_and_ignores_label(trained_artifact_dir):
    scorer = load_scorer(trained_artifact_dir / C.MODEL_ARTIFACT_FILENAME)
    for payload in demo_payloads():
        result = scorer.score(payload)
        for key in [
            "transaction_id",
            "event_time",
            "customer_id",
            "fraud_score",
            "threshold",
            "is_alert",
            "risk_level",
            "model_version",
            "feature_version",
            "reasons",
        ]:
            assert key in result, key
        assert 0.0 <= result["fraud_score"] <= 1.0
        assert result["model_version"] == C.MODEL_VERSION
        assert result["risk_level"] in {"low", "medium", "high"}
        assert result["is_alert"] == (result["fraud_score"] >= result["threshold"])
        assert isinstance(result["reasons"], list)

    payload = demo_payloads()[1]
    assert scorer.score(payload)["fraud_score"] == scorer.score({**payload, C.LABEL_COLUMN: 1})["fraud_score"]


def test_risk_levels_are_monotonic(trained_artifact_dir):
    scorer = FraudScorer(trained_artifact_dir / C.MODEL_ARTIFACT_FILENAME)
    assert scorer.risk_level(scorer.threshold) == "high"
    assert scorer.risk_level(scorer.threshold * C.MEDIUM_RISK_RATIO) == "medium"
    assert scorer.risk_level(scorer.threshold * C.MEDIUM_RISK_RATIO * 0.5) == "low"


def test_threshold_is_overridable(trained_artifact_dir):
    payload = demo_payloads()[1]
    scorer = FraudScorer(trained_artifact_dir / C.MODEL_ARTIFACT_FILENAME, threshold=0.0)
    result = scorer.score(payload)
    assert result["threshold"] == 0.0
    assert result["is_alert"] is True
    assert result["risk_level"] == "high"


def test_score_dataframe(trained_artifact_dir):
    scorer = load_scorer(trained_artifact_dir / C.MODEL_ARTIFACT_FILENAME)
    dataset = make_dataset(n_rows=60, fraud_rate=0.1, seed=5)
    scored = scorer.score_dataframe(dataset)
    assert len(scored) == len(dataset)
    assert {"fraud_score", "threshold", "is_alert", "risk_level", "model_version", "feature_version"} <= set(scored.columns)
    assert scored["fraud_score"].between(0.0, 1.0).all()
    assert (scored["model_version"] == C.MODEL_VERSION).all()


def test_training_with_raw_transactions_only(tmp_path):
    """Un CSV brut sans features de fenêtre doit fonctionner (fenêtres recalculées)."""
    raw = make_dataset(n_rows=350, fraud_rate=0.08, seed=21)
    raw = raw.drop(columns=C.UPSTREAM_WINDOW_FEATURES)
    raw_path = tmp_path / "raw.csv"
    raw.to_csv(raw_path, index=False)
    result = run_training(data_path=str(raw_path), artifact_dir=tmp_path / "artifacts")
    assert result["threshold"] >= 0.0
    assert (tmp_path / "artifacts" / C.REPORT_FILENAME).exists()
