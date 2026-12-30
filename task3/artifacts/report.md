# Rapport d'expérimentation — Scoring de fraude (Tâche 3)

- **Version du modèle** : `fraud_v1.1.0`
- **Version des features** : `1.0.0`
- **Modèle retenu** : `logistic_regression`
- **Date d'entraînement (UTC)** : 2026-12-30T09:37:16.064031+00:00
- **Seuil d'alerte retenu** : 0.8634

## 1. Données et découpage temporel

- Source : générateur synthétique local (n=6000, fraud_rate=0.04, seed=42)
- Lignes : 6000 · fraudes : 240 (4.00 %)

| Jeu | Lignes | Fraudes | Taux de fraude | Période |
|---|---:|---:|---:|---|
| train | 4200 | 172 | 4.10 % | 2026-01-01 00:02:11.599984+00:00 → 2026-01-10 18:42:02.979373+00:00 |
| validation | 900 | 38 | 4.22 % | 2026-01-10 18:42:42.589000+00:00 → 2026-01-12 20:28:53.302695+00:00 |
| test | 900 | 30 | 3.33 % | 2026-01-12 20:29:41.985637+00:00 → 2026-01-14 23:58:56.202617+00:00 |

## 2. Comparaison des modèles

### Validation (sélection du modèle et du seuil)

| Modèle | Seuil | PR-AUC | ROC-AUC | Précision | Rappel | F1 | F2 | Faux positifs | Faux négatifs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| logistic_regression | 0.8634 | 0.5249 | 0.8777 | 0.6552 | 0.5000 | 0.5672 | 0.5249 | 10 | 19 |
| random_forest | 0.9256 | 0.5173 | 0.8704 | 0.9286 | 0.3421 | 0.5000 | 0.3916 | 1 | 25 |

### Test indépendant (seuil propre à chaque modèle)

| Modèle | Seuil | PR-AUC | ROC-AUC | Précision | Rappel | F1 | F2 | Faux positifs | Faux négatifs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| logistic_regression | 0.8634 | 0.6915 | 0.9411 | 0.5714 | 0.6667 | 0.6154 | 0.6452 | 15 | 10 |
| random_forest | 0.9256 | 0.6831 | 0.9140 | 1.0000 | 0.4000 | 0.5714 | 0.4545 | 0 | 18 |

**Modèle sélectionné** : `logistic_regression` (meilleur PR-AUC de validation).

## 3. Évaluation du modèle retenu sur le test

| Modèle | Seuil | PR-AUC | ROC-AUC | Précision | Rappel | F1 | F2 | Faux positifs | Faux négatifs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Modèle retenu | 0.8634 | 0.6915 | 0.9411 | 0.5714 | 0.6667 | 0.6154 | 0.6452 | 15 | 10 |

### Matrice de confusion au seuil retenu

| Réel \ Prédit | Alerte | Normal |
|---|---:|---:|
| Fraude | 20 | 10 |
| Normal | 15 | 855 |

- Taux de faux positifs : 0.0172
- Rappel : 0.6667 · Précision : 0.5714 · F1 : 0.6154
- PR-AUC : 0.6915 · ROC-AUC : 0.9411

### Sensibilité au seuil (jeu de test)

| Seuil | Précision | Rappel | F1 | Alertes | Faux positifs | Faux négatifs |
|---:|---:|---:|---:|---:|---:|---:|
| 0.0000 | 0.0333 | 1.0000 | 0.0645 | 900 | 870 | 0 |
| 0.0570 | 0.0389 | 1.0000 | 0.0749 | 771 | 741 | 0 |
| 0.0948 | 0.0467 | 1.0000 | 0.0892 | 643 | 613 | 0 |
| 0.1339 | 0.0584 | 1.0000 | 0.1103 | 514 | 484 | 0 |
| 0.1867 | 0.0751 | 0.9667 | 0.1394 | 386 | 357 | 1 |
| 0.2814 | 0.1012 | 0.8667 | 0.1812 | 257 | 231 | 4 |
| 0.4652 | 0.1938 | 0.8333 | 0.3145 | 129 | 104 | 5 |
| 0.5000 | 0.2083 | 0.8333 | 0.3333 | 120 | 95 | 5 |
| 1.0000 | 1.0000 | 0.0333 | 0.0645 | 1 | 0 | 29 |

Le seuil est choisi sur la validation en maximisant le F1, puis appliqué tel quel au test. Le seuil 0,5 est reporté à titre de comparaison dans `metrics.json`.

## 4. Features et prévention de la fuite de cible

- Label `is_fraud` : utilisé uniquement comme cible d'entraînement/évaluation, jamais dans `FEATURE_COLUMNS`.
- Découpage strictement chronologique, sans mélange aléatoire entre passé et futur.
- Fenêtres glissantes `(t - 10 min, t]` alignées sur HAITAM : transaction courante incluse, aucune donnée future.

Features numériques : `amount`, `tx_amount_mean_10m`, `tx_amount_std_10m`, `tx_count_10m`, `distinct_merchants_10m`, `distinct_devices_10m`, `amount_log1p`, `amount_deviation`, `amount_ratio_to_mean`, `txn_time_since_prev_log1p`, `hour_of_day`, `is_night`

Features catégorielles : `channel`, `country`

## 5. Limites

- Les données locales sont synthétiques ; les métriques devront être recalculées avec le générateur officiel de l'équipe.
- Les explications de la régression logistique sont locales ; pour la forêt aléatoire, `reasons` contient les importances globales (pas SHAP).
- Le scorer online suppose que les features de fenêtre sont fournies par le Membre 2 ; les champs absents sont neutralisés.
- Le seuil devra être recalibré si le taux de fraude ou le coût métier change.

## 6. Reproductibilité

```bash
python -m task3.train
python -m pytest task3/tests -q
python -m task3.score_cli --artifact task3/artifacts/fraud_model.joblib
```
