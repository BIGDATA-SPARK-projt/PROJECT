# Rapport d'expérimentation — Scoring de fraude (Tâche 3)

- **Version du modèle** : `fraud_v1.0.0`
- **Version des features** : `features_v1`
- **Modèle retenu** : `random_forest`
- **Date d'entraînement (UTC)** : 2026-12-29T15:29:03.081583+00:00
- **Seuil d'alerte retenu** : 0.6573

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
| logistic_regression | 0.9404 | 0.4808 | 0.8733 | 0.7368 | 0.3684 | 0.4912 | 0.4094 | 5 | 24 |
| random_forest | 0.6573 | 0.5103 | 0.8703 | 0.6400 | 0.4211 | 0.5079 | 0.4520 | 9 | 22 |

### Test indépendant (seuil propre à chaque modèle)

| Modèle | Seuil | PR-AUC | ROC-AUC | Précision | Rappel | F1 | F2 | Faux positifs | Faux négatifs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| logistic_regression | 0.9404 | 0.6697 | 0.9280 | 0.7619 | 0.5333 | 0.6275 | 0.5674 | 5 | 14 |
| random_forest | 0.6573 | 0.6642 | 0.9071 | 0.5429 | 0.6333 | 0.5846 | 0.6129 | 16 | 11 |

**Modèle sélectionné** : `random_forest` (meilleur PR-AUC de validation).

## 3. Évaluation du modèle retenu sur le test

| Modèle | Seuil | PR-AUC | ROC-AUC | Précision | Rappel | F1 | F2 | Faux positifs | Faux négatifs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Modèle retenu | 0.6573 | 0.6642 | 0.9071 | 0.5429 | 0.6333 | 0.5846 | 0.6129 | 16 | 11 |

### Matrice de confusion au seuil retenu

| Réel \ Prédit | Alerte | Normal |
|---|---:|---:|
| Fraude | 19 | 11 |
| Normal | 16 | 854 |

- Taux de faux positifs : 0.0184
- Rappel : 0.6333 · Précision : 0.5429 · F1 : 0.5846
- PR-AUC : 0.6642 · ROC-AUC : 0.9071

### Sensibilité au seuil (jeu de test)

| Seuil | Précision | Rappel | F1 | Alertes | Faux positifs | Faux négatifs |
|---:|---:|---:|---:|---:|---:|---:|
| 0.0041 | 0.0333 | 1.0000 | 0.0645 | 900 | 870 | 0 |
| 0.0254 | 0.0376 | 0.9667 | 0.0724 | 771 | 742 | 1 |
| 0.0431 | 0.0451 | 0.9667 | 0.0862 | 643 | 614 | 1 |
| 0.0611 | 0.0564 | 0.9667 | 0.1066 | 514 | 485 | 1 |
| 0.0891 | 0.0751 | 0.9667 | 0.1394 | 386 | 357 | 1 |
| 0.1322 | 0.0973 | 0.8333 | 0.1742 | 257 | 232 | 5 |
| 0.2170 | 0.1860 | 0.8000 | 0.3019 | 129 | 105 | 6 |
| 0.5000 | 0.4200 | 0.7000 | 0.5250 | 50 | 29 | 9 |
| 0.9801 | 1.0000 | 0.0333 | 0.0645 | 1 | 0 | 29 |

Le seuil est choisi sur la validation en maximisant le F1, puis appliqué tel quel au test. Le seuil 0,5 est reporté à titre de comparaison dans `metrics.json`.

## 4. Features et prévention de la fuite de cible

- Label `is_fraud` : utilisé uniquement comme cible d'entraînement/évaluation, jamais dans `FEATURE_COLUMNS`.
- Découpage strictement chronologique, sans mélange aléatoire entre passé et futur.
- Fenêtres glissantes calculées uniquement sur les transactions strictement antérieures.

Features numériques : `amount`, `amount_mean_10m`, `amount_std_10m`, `txn_count_10m`, `merchant_count_10m`, `device_count_10m`, `amount_log1p`, `amount_deviation`, `amount_ratio_to_mean`, `txn_time_since_prev_log1p`, `hour_of_day`, `is_night`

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
