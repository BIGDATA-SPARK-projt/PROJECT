# Tâche 3 — Machine Learning et scoring de fraude en direct

**Responsable :** Membre 3 · **Branche :** `taha`  
**Périmètre :** entraînement batch d'un classifieur de fraude, évaluation adaptée au déséquilibre, versionnement du modèle, scoring en ligne et intégration Spark Structured Streaming.

---

## 1. Objectifs couverts

| Exigence du cahier des charges | Implémentation |
|---|---|
| Jeu d'entraînement sans fuite de cible | `features.py` ne lit jamais `is_fraud` en inférence ; découpage chronologique strict |
| Comparer une baseline et un modèle plus performant | `logistic_regression` (baseline équilibrée) vs `random_forest` |
| Gérer le déséquilibre | `class_weight="balanced"` / `"balanced_subsample"`, métrique principale PR-AUC, rappel et faux positifs |
| Évaluer sur test indépendant | Split temporel 70 % train / 15 % validation / 15 % test |
| Sélectionner et justifier un seuil | Seuil maximisant le F1 sur validation, appliqué tel quel au test, comparaison avec 0,5 |
| Versionner le modèle | Artifact joblib + `metadata.json` avec `model_version` et `feature_version` |
| Intégrer l'inférence au streaming | `streaming.py` : Kafka → Spark Structured Streaming (`foreachBatch`) → `transactions-scored` / `fraud-alerts` |
| Chaque score porte la version du modèle | Champs `model_version` et `feature_version` dans chaque résultat |
| Expliquer les alertes | `reasons` : contribution locale pour la régression logistique, importance globale pour la forêt aléatoire |
| Tests de parité batch/online | `tests/test_parity.py` compare les transformations vectorisées et unitaires |
| Surveiller dérive et qualité du score | `monitor.py` : PSI / variation totale des features et performance différée quand les labels arrivent |

---

## 2. Architecture du lot 3

```text
Transactions + features de fenêtre (Membre 2, topic transactions-features)
        │
        ├──► Entraînement batch hors ligne
        │       données historiques → split temporel → préprocesseur → modèles
        │       → validation (PR-AUC, seuil F1) → test → artifact joblib + rapports
        │
        └──► Scoring en direct
                Kafka (transactions-features)
                    → Spark Structured Streaming (foreachBatch)
                    → FraudScorer (artifact rechargé)
                    → Kafka transactions-scored
                    → Kafka fraud-alerts (si score ≥ seuil)
```

**Choix d'implémentation :** modèle scikit-learn portable sérialisé (joblib), chargé par un UDF Python dans Spark Structured Streaming. Ce choix est simple, testable localement sans cluster et compatible avec le job streaming du Membre 2. La variante distribuée `mapInPandas` est fournie dans `streaming.py`.

---

## 3. Contrat de features

### Champs d'entrée du scorer

Champs bruts : `transaction_id`, `event_time`, `customer_id`, `merchant_id`, `device_id`, `amount`, `currency`, `country`, `channel`.

Features de fenêtre produites par le Membre 2 (`HAITAM`), avec **noms exacts**, fenêtre `(t − 10 min, t]` incluant la transaction courante, sans données futures, départage déterministe par `(event_time, transaction_id)` :

- `tx_amount_mean_10m`, `tx_amount_std_10m`
- `tx_count_10m`
- `distinct_merchants_10m`, `distinct_devices_10m`
- `seconds_since_prev_tx` (null à la première transaction du client, imputé par une sentinelle de 7 jours côté ML)

Le flux `transactions-features` de HAITAM publie 60 features ML ; le lot 3 en consomme ce sous-ensemble de 6 plus les champs bruts. Les colonnes supplémentaires du message HAITAM sont ignorées sans erreur. `channel` est normalisé en majuscules par HAITAM (`CARD`, `ONLINE`, `POS`, `ATM`, `MOBILE`, `WIRE`, `TRANSFER`, `OTHER`). `feature_version` vaut `1.0.0` et `schema_version` vaut `1.0`.

### Features dérivées par le lot 3 (identiques batch et online)

- `amount_log1p`, `amount_deviation`, `amount_ratio_to_mean`
- `txn_time_since_prev_log1p`
- `hour_of_day`, `is_night`

Champs catégoriels : `channel`, `country`.  
**Le label `is_fraud` n'apparaît jamais dans `FEATURE_COLUMNS`.**

### Valeurs par défaut en ligne

Si un champ de fenêtre manque, le scorer applique une valeur neutre : `tx_amount_mean_10m=0`, `tx_amount_std_10m=0`, compteurs=0, `seconds_since_prev_tx` = sentinelle de 7 jours, catégorie `unknown`, `amount_deviation=0`. Cela correspond à un client sans historique dans les 10 dernières minutes.

---

## 4. Démarche d'expérimentation

1. **Données locales** : générateur synthétique `data.py` (6 000 transactions, 4 % de fraudes injectées : montant inhabituel, rafales, appareil partagé, contexte inhabituel) avec calcul des fenêtres 10 min. Il est remplaçable par le générateur officiel de l'équipe via `--data`.
2. **Découpage temporel** : les 70 % les plus anciens servent au train, les 15 % suivants à la validation (choix du modèle et du seuil), les 15 % les plus récents au test final.
3. **Préprocesseur** : imputation médiane + `StandardScaler` pour les numériques ; imputation mode + `OneHotEncoder(handle_unknown="ignore")` pour les catégorielles.
4. **Candidats** :
   - `logistic_regression` : baseline linéaire interprétable, `class_weight="balanced"` ;
   - `random_forest` : 200 arbres, profondeur max 10, `class_weight="balanced_subsample"`.
5. **Sélection** : meilleur **PR-AUC** (average precision) sur validation, plus adapté que l'accuracy en cas de déséquilibre.
6. **Seuil** : maximisation du F1 sur la courbe précision-rappel de validation. Niveaux de risque : `high` si score ≥ seuil, `medium` si score ≥ 0,60 × seuil, `low` sinon.

---

## 5. Résultats obtenus (jeu synthétique local, seed 42)

Commande : `python -m task3.train`

- **Modèle retenu :** `logistic_regression`
- **Seuil d'alerte :** 0,8634
- **Version :** `fraud_v1.1.0` · features `1.0.0`

### Validation

| Modèle | Seuil | PR-AUC | ROC-AUC | Précision | Rappel | F1 | FP | FN |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **logistic_regression (retenu)** | **0.8634** | **0.5249** | 0.8777 | 0.6552 | 0.5000 | 0.5672 | 10 | 19 |
| random_forest | 0.9256 | 0.5173 | 0.8704 | 0.9286 | 0.3421 | 0.5000 | 1 | 25 |

### Test indépendant (seuil propre à chaque modèle)

| Modèle | Seuil | PR-AUC | ROC-AUC | Précision | Rappel | F1 | FP | FN |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **logistic_regression (retenu)** | **0.8634** | **0.6915** | 0.9411 | 0.5714 | 0.6667 | 0.6154 | 15 | 10 |
| random_forest | 0.9256 | 0.6831 | 0.9140 | 1.0000 | 0.4000 | 0.5714 | 0 | 18 |

- Taux de faux positifs (LR retenu) : **1,72 %** ; 20 fraudes détectées sur 30 ; 15 alertes à tort sur 870 normales.
- La régression logistique est retenue sur la validation (meilleur PR-AUC, F1 plus élevé), et confirme sur le test avec un meilleur F1 et un meilleur rappel que la forêt aléatoire. Les métriques devront être recalculées sur le générateur officiel.
- Rapport complet, matrice de confusion et sensibilité au seuil : [`artifacts/report.md`](artifacts/report.md).

---

## 6. Utilisation

### Entraîner

```bash
python -m task3.train
# avec le générateur officiel (CSV/Parquet contenant is_fraud) :
python -m task3.train --data chemin/transactions.parquet
```

Si le fichier ne contient pas les features de fenêtre, elles sont recalculées localement (`data.add_window_features`). Pour le vrai pipeline, le Membre 2 fournit ces features.

### Lancer les tests

```bash
python -m pytest task3/tests -q
```

24 tests couvrent : contrat de features HAITAM, absence de fuite de cible, parité batch/online, métriques et seuil, entraînement de bout en bout, artifact, scoring unitaire, surcharge du seuil, scoring par lot, writer `foreachBatch`, dérive de features et performance différée.

### Scorer des transactions

```bash
# démonstration : une transaction normale et une transaction suspecte
python -m task3.score_cli --demo

# scoring batch d'un CSV/Parquet
python -m task3.score_cli --input transactions.parquet --output scored.parquet
```

Le seuil est lu dans l'artifact mais reste surchargeable sans réentraîner :

```python
from task3.score import load_scorer
scorer = load_scorer("task3/artifacts/fraud_model.joblib", threshold=0.45)
```

Exemple de sortie de score :

```json
{
  "transaction_id": "DEMO-SUSPICIOUS",
  "fraud_score": 1.0,
  "threshold": 0.863432,
  "is_alert": true,
  "risk_level": "high",
  "model_name": "logistic_regression",
  "model_version": "fraud_v1.1.0",
  "feature_version": "1.0.0",
  "reasons": [{"feature": "amount_ratio_to_mean", "contribution": 308708.4, "value": 399927.27, "scope": "local"}]
}
```

### Lancer le scoring Spark Structured Streaming

Prérequis : Java 17, Kafka, un topic d'entrée `transactions-features` (transactions + features du Membre 2) et le paquet Spark-Kafka :

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  task3/streaming.py
```

Adapter le suffixe Scala (`_2.12`/`_2.13`) et la version à la distribution Spark du cluster.

Paramètres par défaut dans `streaming.run_streaming()` :

| Paramètre | Défaut |
|---|---|
| `bootstrap_servers` | `localhost:9092` |
| `input_topic` | `transactions-features` |
| `output_topic` | `transactions-scored` |
| `alerts_topic` | `fraud-alerts` |
| `checkpoint_dir` | `/tmp/fraud-scoring-checkpoint` |
| `output_mode` | `kafka` (`console` pour une démo locale) |
| `trigger_seconds` | `5` |

Pour une démo sans Kafka, appeler `run_streaming(output_mode="console", ...)` après avoir branché une source de test.

> **Note d'exécution locale :** le poste de développement a Java 8 alors que PySpark 4.2 exige Java 17. Le pipeline ML, les tests, le scoring batch et la logique `foreachBatch` ont donc été validés localement ; le démarrage effectif du job Spark/Kafka nécessite un environnement Java 17 + Kafka (Docker Compose de l'équipe).

---

### Surveillance de la dérive et performance différée

```bash
# Dérive des features entre un jeu de référence et un flux courant
python -m task3.monitor --reference reference.parquet --current current.parquet

# Performance réelle une fois les labels disponibles après coup
python -m task3.monitor --scored scored_with_labels.parquet --threshold 0.8634
```

- **PSI** pour les features numériques, **distance de variation totale** pour les catégorielles ; statut `stable` (< 0,10), `moderate` (< 0,25) ou `significant`.
- `compute_delayed_performance` recalcule précision, rappel, F1, PR-AUC, faux positifs et taux d'alerte lorsque `is_fraud` arrive après la décision.

---

## 7. Artifacts

| Fichier | Contenu |
|---|---|
| `artifacts/fraud_model.joblib` | Pipeline préprocesseur + classifieur, seuil, listes de features, métriques, split |
| `artifacts/metadata.json` | Métadonnées lisibles sans charger le modèle (version, seuil, métriques, comparaison) |
| `artifacts/metrics.json` | Validation, test retenu, test à 0,5 et tous les candidats |
| `artifacts/report.md` | Rapport d'expérimentation complet |
| `artifacts/test_predictions_sample.csv` | 200 prédictions de test pour inspection |

Régénérer les artifacts : `python -m task3.train`.

---

## 8. Coordination avec les autres membres

| Membre | Interface |
|---|---|
| **Membre 1 (Kafka)** | Topics `transactions-features` (entrée), `transactions-scored` et `fraud-alerts` (sorties) ; schéma JSON du flux `INPUT_COLUMNS` dans `streaming.py` |
| **Membre 2 (Spark fenêtres)** | Fournit les champs de fenêtre listés dans `config.UPSTREAM_WINDOW_FEATURES` avec la sémantique `(t − 10 min, t]` (transaction courante incluse), `feature_version=1.0.0` et `schema_version=1.0` ; le catalogue de features est dans `config.py` |
| **Membre 4 (stockage)** | Persiste les sorties scorées et alertes ; le champ `model_version` permet de tracer le modèle utilisé |
| **Membre 5 (graphe)** | Peut enrichir le résultat avec `graph_risk` ; le score final ou la priorisation d'alertes est à décider ensemble |

---

## 9. Limites et évolutions

- **Données synthétiques locales** : les métriques ne sont pas celles du générateur officiel ; relancer l'entraînement avec `--data` et recalculer le rapport.
- **Sous-ensemble de features** : le lot 3 consomme 6 des 60 features ML publiées par HAITAM (`config.UPSTREAM_WINDOW_FEATURES`) plus les champs bruts ; les autres colonnes du message `transactions-features` sont ignorées.
- **Explications** : locales pour la régression logistique, globales (importances) pour la forêt aléatoire. Ajouter SHAP si une explication locale exacte est exigée.
- **Seuil** : choisi par F1, sans matrice de coût métier. Le rendre configurable par coût `FN/FP` ou par un budget d'alertes est une évolution simple (`evaluate.select_threshold`).
- **Montée en charge** : `foreachBatch` rapatrie le microbatch sur le driver. Pour de gros volumes, activer `add_scores_spark` (`mapInPandas`) avec un artifact chargé par partition.
- **Dérive** : ajouter un calcul périodique de dérive des features et du score moyen à partir des données HDFS/Hive du Membre 4.
- **Spark** : exécuter l'intégration sur Java 17 avec le cluster Docker de l'équipe.
