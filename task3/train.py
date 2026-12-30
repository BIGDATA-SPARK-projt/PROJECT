"""Entraînement batch, comparaison de modèles et génération des rapports.

Usage :
    python -m task3.train
    python -m task3.train --data chemin/transactions.parquet --artifact-dir task3/artifacts
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from . import config as C
from .data import add_window_features, load_dataset, make_dataset
from .evaluate import compute_binary_metrics, threshold_candidates
from .features import prepare_features
from .model import build_artifact, save_artifact, train_and_select


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return float(value)
    if isinstance(value, np.ndarray):
        return value.tolist()
    return value


def temporal_split(df: pd.DataFrame, train_ratio: float = 0.70, val_ratio: float = 0.15) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Découpe chronologique stricte : passé -> train, milieu -> val, futur -> test."""
    if not 0 < train_ratio < 1 or not 0 < val_ratio < 1 or train_ratio + val_ratio >= 1:
        raise ValueError("Ratios de split invalides")
    ordered = df.sort_values("event_time", kind="mergesort").reset_index(drop=True)
    n = len(ordered)
    train_end = int(n * train_ratio)
    val_end = int(n * (train_ratio + val_ratio))
    train = ordered.iloc[:train_end].reset_index(drop=True)
    validation = ordered.iloc[train_end:val_end].reset_index(drop=True)
    test = ordered.iloc[val_end:].reset_index(drop=True)
    return train, validation, test


def _format_metrics_table(metrics_by_model: dict[str, dict[str, Any]]) -> list[str]:
    lines = [
        "| Modèle | Seuil | PR-AUC | ROC-AUC | Précision | Rappel | F1 | F2 | Faux positifs | Faux négatifs |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name, metrics in metrics_by_model.items():
        def fmt(key: str) -> str:
            value = metrics.get(key)
            return "n/a" if value is None else f"{value:.4f}"

        lines.append(
            "| {name} | {threshold:.4f} | {pr} | {roc} | {precision} | {recall} | {f1} | {f2} | {fp} | {fn} |".format(
                name=name,
                threshold=metrics["threshold"],
                pr=fmt("pr_auc"),
                roc=fmt("roc_auc"),
                precision=fmt("precision"),
                recall=fmt("recall"),
                f1=fmt("f1"),
                f2=fmt("f2"),
                fp=metrics["false_positives"],
                fn=metrics["false_negatives"],
            )
        )
    return lines


def build_report(
    *,
    artifact: dict[str, Any],
    test_comparison: dict[str, dict[str, Any]],
    data_info: dict[str, Any],
    candidates_on_test: dict[str, dict[str, Any]],
) -> str:
    best = artifact["model_name"]
    test_metrics = artifact["test_metrics"]
    threshold_grid = threshold_candidates(
        artifact["_y_test"], artifact["_scores_test"], n_points=8
    )
    lines: list[str] = []
    lines.append("# Rapport d'expérimentation — Scoring de fraude (Tâche 3)")
    lines.append("")
    lines.append(f"- **Version du modèle** : `{artifact['model_version']}`")
    lines.append(f"- **Version des features** : `{artifact['feature_version']}`")
    lines.append(f"- **Modèle retenu** : `{best}`")
    lines.append(f"- **Date d'entraînement (UTC)** : {artifact['trained_at']}")
    lines.append(f"- **Seuil d'alerte retenu** : {artifact['threshold']:.4f}")
    lines.append("")

    lines.append("## 1. Données et découpage temporel")
    lines.append("")
    lines.append(f"- Source : {data_info['source']}")
    lines.append(f"- Lignes : {data_info['rows']} · fraudes : {data_info['positives']} ({data_info['fraud_rate'] * 100:.2f} %)")
    lines.append("")
    lines.append("| Jeu | Lignes | Fraudes | Taux de fraude | Période |")
    lines.append("|---|---:|---:|---:|---|")
    for split_name, info in artifact["split"].items():
        lines.append(
            f"| {split_name} | {info['rows']} | {info['positives']} | {info['fraud_rate'] * 100:.2f} % | {info['start']} → {info['end']} |"
        )
    lines.append("")

    lines.append("## 2. Comparaison des modèles")
    lines.append("")
    lines.append("### Validation (sélection du modèle et du seuil)")
    lines.append("")
    lines.extend(
        _format_metrics_table({name: result["validation_metrics"] for name, result in artifact["comparison"].items()})
    )
    lines.append("")
    lines.append("### Test indépendant (seuil propre à chaque modèle)")
    lines.append("")
    lines.extend(_format_metrics_table(candidates_on_test))
    lines.append("")
    lines.append(f"**Modèle sélectionné** : `{best}` (meilleur PR-AUC de validation).")
    lines.append("")

    lines.append("## 3. Évaluation du modèle retenu sur le test")
    lines.append("")
    lines.extend(_format_metrics_table({"Modèle retenu": test_metrics}))
    lines.append("")
    lines.append("### Matrice de confusion au seuil retenu")
    lines.append("")
    lines.append("| Réel \\ Prédit | Alerte | Normal |")
    lines.append("|---|---:|---:|")
    lines.append(f"| Fraude | {test_metrics['true_positives']} | {test_metrics['false_negatives']} |")
    lines.append(f"| Normal | {test_metrics['false_positives']} | {test_metrics['true_negatives']} |")
    lines.append("")
    lines.append(f"- Taux de faux positifs : {test_metrics['false_positive_rate']:.4f}")
    lines.append(f"- Rappel : {test_metrics['recall']:.4f} · Précision : {test_metrics['precision']:.4f} · F1 : {test_metrics['f1']:.4f}")
    if test_metrics["pr_auc"] is not None:
        lines.append(f"- PR-AUC : {test_metrics['pr_auc']:.4f} · ROC-AUC : {test_metrics['roc_auc']:.4f}")
    lines.append("")
    lines.append("### Sensibilité au seuil (jeu de test)")
    lines.append("")
    lines.append("| Seuil | Précision | Rappel | F1 | Alertes | Faux positifs | Faux négatifs |")
    lines.append("|---:|---:|---:|---:|---:|---:|---:|")
    for item in threshold_grid:
        lines.append(
            f"| {item['threshold']:.4f} | {item['precision']:.4f} | {item['recall']:.4f} | {item['f1']:.4f} | {item['true_positives'] + item['false_positives']} | {item['false_positives']} | {item['false_negatives']} |"
        )
    lines.append("")
    lines.append("Le seuil est choisi sur la validation en maximisant le F1, puis appliqué tel quel au test. Le seuil 0,5 est reporté à titre de comparaison dans `metrics.json`.")
    lines.append("")

    lines.append("## 4. Features et prévention de la fuite de cible")
    lines.append("")
    lines.append("- Label `is_fraud` : utilisé uniquement comme cible d'entraînement/évaluation, jamais dans `FEATURE_COLUMNS`.")
    lines.append("- Découpage strictement chronologique, sans mélange aléatoire entre passé et futur.")
    lines.append("- Fenêtres glissantes `(t - 10 min, t]` alignées sur HAITAM : transaction courante incluse, aucune donnée future.")
    lines.append("")
    lines.append("Features numériques : " + ", ".join(f"`{c}`" for c in artifact["numeric_features"]))
    lines.append("")
    lines.append("Features catégorielles : " + ", ".join(f"`{c}`" for c in artifact["categorical_features"]))
    lines.append("")

    lines.append("## 5. Limites")
    lines.append("")
    lines.append("- Les données locales sont synthétiques ; les métriques devront être recalculées avec le générateur officiel de l'équipe.")
    lines.append("- Les explications de la régression logistique sont locales ; pour la forêt aléatoire, `reasons` contient les importances globales (pas SHAP).")
    lines.append("- Le scorer online suppose que les features de fenêtre sont fournies par le Membre 2 ; les champs absents sont neutralisés.")
    lines.append("- Le seuil devra être recalibré si le taux de fraude ou le coût métier change.")
    lines.append("")
    lines.append("## 6. Reproductibilité")
    lines.append("")
    lines.append("```bash")
    lines.append("python -m task3.train")
    lines.append("python -m pytest task3/tests -q")
    lines.append("python -m task3.score_cli --artifact task3/artifacts/fraud_model.joblib")
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


def run_training(
    *,
    data_path: str | None = None,
    artifact_dir: str | Path = C.DEFAULT_ARTIFACTS_DIR,
    n_rows: int = C.DEFAULT_SYNTHETIC_ROWS,
    fraud_rate: float = C.DEFAULT_FRAUD_RATE,
    seed: int = C.RANDOM_SEED,
) -> dict[str, Any]:
    artifact_dir = Path(artifact_dir)
    artifact_dir.mkdir(parents=True, exist_ok=True)

    if data_path:
        df = load_dataset(data_path)
        source = data_path
    else:
        df = make_dataset(n_rows=n_rows, fraud_rate=fraud_rate, seed=seed)
        source = f"générateur synthétique local (n={n_rows}, fraud_rate={fraud_rate}, seed={seed})"

    if C.LABEL_COLUMN not in df.columns:
        raise ValueError(f"Le jeu d'entraînement doit contenir la colonne label `{C.LABEL_COLUMN}`")

    missing_windows = [c for c in C.UPSTREAM_WINDOW_FEATURES if c not in df.columns]
    if missing_windows:
        # Le fichier fourni ne contient que les transactions brutes : on calcule
        # les fenêtres localement selon la sémantique documentée.
        df = add_window_features(df)

    df = df.copy()
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    df = df.dropna(subset=[C.LABEL_COLUMN]).reset_index(drop=True)
    df[C.LABEL_COLUMN] = df[C.LABEL_COLUMN].astype(int)

    prepared = prepare_features(df)
    prepared["event_time"] = df["event_time"].to_numpy()
    # Les méta-données utiles au rapport sont conservées hors features modèle.
    for meta in (C.TRANSACTION_ID, C.CUSTOMER_ID, "amount"):
        if meta in df.columns:
            prepared[meta] = df[meta].to_numpy()

    train_df, val_df, test_df = temporal_split(prepared)

    def _split(df_part: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
        return df_part[list(C.FEATURE_COLUMNS)], df_part[C.LABEL_COLUMN].astype(int)

    X_train, y_train = _split(train_df)
    X_val, y_val = _split(val_df)
    X_test, y_test = _split(test_df)

    selection = train_and_select(X_train, y_train, X_val, y_val)
    best = selection["best"]
    candidates = selection["candidates"]

    test_scores_by_model: dict[str, np.ndarray] = {}
    candidates_on_test: dict[str, dict[str, Any]] = {}
    for name, result in candidates.items():
        scores = result["model"].predict_proba(X_test)[:, 1]
        test_scores_by_model[name] = scores
        candidates_on_test[name] = compute_binary_metrics(y_test, scores, result["threshold"])

    best_scores = test_scores_by_model[best["name"]]
    test_metrics = compute_binary_metrics(y_test, best_scores, best["threshold"])
    test_metrics_half = compute_binary_metrics(y_test, best_scores, 0.5)

    def _split_info(part: pd.DataFrame) -> dict[str, Any]:
        count = int(len(part))
        positives = int(part[C.LABEL_COLUMN].sum())
        return {
            "rows": count,
            "positives": positives,
            "fraud_rate": float(positives / count) if count else 0.0,
            "start": str(part["event_time"].min()),
            "end": str(part["event_time"].max()),
        }

    split_info = {
        "train": _split_info(train_df),
        "validation": _split_info(val_df),
        "test": _split_info(test_df),
    }

    artifact = build_artifact(
        best=best,
        comparison=candidates,
        test_metrics=test_metrics,
        test_metrics_threshold_0_5=test_metrics_half,
        split_info=split_info,
    )
    artifact["candidates_on_test"] = candidates_on_test

    # Champs temporaires utiles au rapport uniquement (retirés avant sauvegarde).
    artifact["_y_test"] = y_test.to_numpy()
    artifact["_scores_test"] = best_scores
    report = build_report(
        artifact=artifact,
        test_comparison={},
        data_info={
            "source": source,
            "rows": int(len(df)),
            "positives": int(df[C.LABEL_COLUMN].sum()),
            "fraud_rate": float(df[C.LABEL_COLUMN].mean()),
        },
        candidates_on_test=candidates_on_test,
    )
    artifact.pop("_y_test", None)
    artifact.pop("_scores_test", None)

    model_path = save_artifact(artifact, artifact_dir / C.MODEL_ARTIFACT_FILENAME)
    metadata = {key: value for key, value in artifact.items() if key != "model"}
    metadata["artifact_path"] = str(model_path)
    metadata["source"] = source

    with (artifact_dir / C.METADATA_FILENAME).open("w", encoding="utf-8") as handle:
        json.dump(_jsonable(metadata), handle, ensure_ascii=False, indent=2)
    with (artifact_dir / C.METRICS_FILENAME).open("w", encoding="utf-8") as handle:
        json.dump(
            _jsonable(
                {
                    "model_version": C.MODEL_VERSION,
                    "model_name": best["name"],
                    "threshold": best["threshold"],
                    "validation": {name: r["validation_metrics"] for name, r in candidates.items()},
                    "test_selected": test_metrics,
                    "test_selected_threshold_0_5": test_metrics_half,
                    "test_all_candidates": candidates_on_test,
                }
            ),
            handle,
            ensure_ascii=False,
            indent=2,
        )
    (artifact_dir / C.REPORT_FILENAME).write_text(report, encoding="utf-8")

    # Échantillon de prédictions de test pour inspection / démo.
    scored_test = test_df[[C.TRANSACTION_ID, C.EVENT_TIME, C.CUSTOMER_ID, C.LABEL_COLUMN]].copy()
    scored_test["fraud_score"] = np.round(best_scores, 6)
    scored_test["threshold"] = best["threshold"]
    scored_test["is_alert"] = scored_test["fraud_score"] >= best["threshold"]
    scored_test["risk_level"] = np.where(
        scored_test["is_alert"],
        "high",
        np.where(scored_test["fraud_score"] >= best["threshold"] * C.MEDIUM_RISK_RATIO, "medium", "low"),
    )
    scored_test["model_version"] = C.MODEL_VERSION
    scored_test.head(200).to_csv(artifact_dir / "test_predictions_sample.csv", index=False)

    return {
        "artifact_path": str(model_path),
        "artifact_dir": str(artifact_dir),
        "model_name": best["name"],
        "threshold": best["threshold"],
        "test_metrics": test_metrics,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Entraînement du modèle de fraude (Tâche 3)")
    parser.add_argument("--data", default=None, help="CSV/Parquet de transactions (brutes ou avec features de fenêtre)")
    parser.add_argument("--artifact-dir", default=str(C.DEFAULT_ARTIFACTS_DIR))
    parser.add_argument("--synthetic-rows", type=int, default=C.DEFAULT_SYNTHETIC_ROWS)
    parser.add_argument("--fraud-rate", type=float, default=C.DEFAULT_FRAUD_RATE)
    parser.add_argument("--seed", type=int, default=C.RANDOM_SEED)
    args = parser.parse_args()

    result = run_training(
        data_path=args.data,
        artifact_dir=args.artifact_dir,
        n_rows=args.synthetic_rows,
        fraud_rate=args.fraud_rate,
        seed=args.seed,
    )
    metrics = result["test_metrics"]
    print(f"Modèle retenu : {result['model_name']}")
    print(f"Seuil d'alerte : {result['threshold']:.4f}")
    print(f"Test PR-AUC : {metrics['pr_auc']} | F1 : {metrics['f1']:.4f} | Rappel : {metrics['recall']:.4f} | Précision : {metrics['precision']:.4f}")
    print(f"Artifact : {result['artifact_path']}")
    print(f"Rapport  : {Path(result['artifact_dir']) / C.REPORT_FILENAME}")


if __name__ == "__main__":
    main()
