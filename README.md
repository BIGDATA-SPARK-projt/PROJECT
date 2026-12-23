# Détection de fraude bancaire en temps réel — Haitham (`HAITAM`)

> **Lot technique** : **Haitham — Traitement distribué et features temps réel avec Spark**
> **Responsabilité centrale** : concevoir le calcul distribué, tolérant aux pannes, sans fuite de données futures ni fuite de label (`is_fraud`), des variables temporelles temps réel et garantir leur parité avec le batch.

---

## Architecture & livrables

| Livrable (Cahier des charges v1.0) | Emplacement |
| --- | --- |
| Job Spark Structured Streaming (Kafka / `file_json`, non-bloquant, stateful, watermark) | [`src/fraud_streaming/jobs/streaming_job.py`](src/fraud_streaming/jobs/streaming_job.py) |
| Job batch de parité 100 % (pour l'entraînement ML Membre 3) | [`src/fraud_streaming/jobs/batch_features_job.py`](src/fraud_streaming/jobs/batch_features_job.py) |
| Job companion fenêtres natives JVM `F.window("10m", "1m")` | [`src/fraud_streaming/jobs/window_monitor_job.py`](src/fraud_streaming/jobs/window_monitor_job.py) |
| Moteur causal de features (partagé batch/online, Welford, diversité exacte, dédup bornée) | [`src/fraud_streaming/feature_engine.py`](src/fraud_streaming/feature_engine.py) |
| Validateur de contrat non-bloquant + suppression anti-fuite `is_fraud` + DLQ | [`src/fraud_streaming/validator.py`](src/fraud_streaming/validator.py) |
| Écritures Parquet idempotentes (`file://` et `hdfs://`) + producteur Kafka | [`src/fraud_streaming/sinks.py`](src/fraud_streaming/sinks.py) |
| Télémétrie `StreamingQueryListener` JSONL & percentiles `p50/p95/p99` | [`src/fraud_streaming/metrics.py`](src/fraud_streaming/metrics.py) |
| Utilitaire de compaction / déduplication Parquet (handoff Membre 4 / Hive) | [`src/fraud_streaming/compaction.py`](src/fraud_streaming/compaction.py) |
| Catalogue de features (83 colonnes, 60 features ML, v`1.0.0`) | [`docs/feature_catalog.md`](docs/feature_catalog.md) · [`docs/feature_catalog.json`](docs/feature_catalog.json) |
| Contrats JSON Schema & topics Kafka | [`configs/schemas/`](configs/schemas/) · [`configs/kafka_topics.yaml`](configs/kafka_topics.yaml) · [`docs/data_contract.md`](docs/data_contract.md) |
| Configurations & checkpoints (local, docker, cluster HDFS/RocksDB) | [`configs/`](configs/) · [`.env.example`](.env.example) · [`docker-compose.haitham.yml`](docker-compose.haitham.yml) |
| Architecture détaillée | [`docs/architecture_haitham.md`](docs/architecture_haitham.md) |
| Politique événements tardifs & watermark | [`docs/late_events_policy.md`](docs/late_events_policy.md) |
| Procédure de reprise & runbook | [`docs/recovery_procedure.md`](docs/recovery_procedure.md) |
| Rapport de benchmark (mesures réelles Spark 4.2.0) | [`docs/benchmark_report.md`](docs/benchmark_report.md) · [`benchmarks/results/`](benchmarks/results/) |
| Suite de tests unitaires, streaming, parité, anti-fuite & reprise | [`tests/`](tests/) (`43 passed, 1 skipped` sans broker Kafka) |

---

## Résultats clés vérifiés sur Apache Spark 4.2.0

- **Tests automatisés** : **`43 passed, 1 skipped`** (`pytest`, `1` test Kafka live ignoré automatiquement si aucun broker n'est démarré).
  - Exactitude mathématique des fenêtres `10 min / 1 h / 24 h` (vérifiée à la main + oracle natif `F.window`).
  - **Zéro fuite de données futures** (test adversarial) et **zéro `is_fraud`** dans `curated/`, `features/` et `transactions-features`.
  - **Parité exacte batch ↔ streaming** (`1e-9` tolérance flottante sur toutes les colonnes `online_and_batch`).
  - **Reprise depuis checkpoint** : `0` perte, `0` doublon sur `300 + 300` tx avec `50` doublons rejoués en **`2.226 s`**.
- **Performances mesurées (`local[2]`, régime établi)** :
  - `5 000` tx → **`441.75` features/s** (`382.39` tx/s E2E), latence proc **`p50 = 856 ms`, `p95 = 1 386 ms`, `p99 = 1 459 ms`**, mémoire d'état **`856.36 Ko`** (`50` clients), RSS driver **`116.98 Mo`**.
- **Effet du watermark (`4` retards injectés : `15s`, `90s`, `5m`, `15m`)** :
  - `30s` → `1/4` accepté · `2m` → `2/4` · `10m` → `3/4` · `30m` → `4/4`.

Voir [`docs/benchmark_report.md`](docs/benchmark_report.md) pour tous les tableaux et limites identifiées.

---

## Démarrage rapide (WSL / Linux, Spark 4.2.0 + Java 17)

### 1. Environnement
```bash
# Les scripts sélectionnent automatiquement Java 17 et Spark 4.2.0 (voir scripts/env.sh)
python3 -m venv ~/.venvs/fraud-m2
~/.venvs/fraud-m2/bin/pip install -r requirements.txt
```

### 2. Exécuter tous les tests
```bash
bash scripts/run_tests.sh
```

### 3. Lancer la suite de benchmarks reproductible
```bash
source scripts/env.sh
"$PYSPARK_PYTHON" scripts/run_benchmark.py
```

### 4. Régénérer le catalogue de features & JSON Schema
```bash
python3 scripts/export_feature_catalog.py
```

### 5. Lancer le pipeline en profil réduit local (`file_json` → Parquet)
```bash
bash scripts/run_streaming.sh configs/streaming.local.yaml --trigger available_now
python3 scripts/inspect_outputs.py --config configs/streaming.local.yaml --zone features
```

### 6. Démonstration bout-en-bout avec Kafka (KRaft, profil réduit Docker)
```bash
# Démarrer Kafka single-node + créer automatiquement les 5 topics canoniques
docker compose -f docker-compose.haitham.yml up -d

# Terminal 1 : lancer le streaming Spark branché sur Kafka
bash scripts/run_streaming.sh configs/streaming.docker.yaml

# Terminal 2 : injecter des transactions synthétiques (avec invalides, doublons, retards & is_fraud)
python3 scripts/send_sample_kafka.py --count 200 --invalid-rate 0.05 --late-rate 0.08 --duplicate-rate 0.05

# Terminal 3 (optionnel) : exécuter le test Kafka live
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 bash scripts/run_tests.sh -m kafka
```

### 7. Générer les features batch (parité 100 % pour Membre 3)
```bash
bash scripts/run_batch_features.sh \
  --config configs/streaming.local.yaml \
  --input-path data/lake/curated \
  --input-format parquet \
  --output-path data/lake/features_batch
```

### 8. Job companion fenêtres glissantes natives JVM (10 min / 1 min slide)
```bash
bash scripts/run_window_monitor.sh --config configs/streaming.local.yaml --trigger available_now
```

---

## Intégration avec les autres membres
Voir [`docs/data_contract.md`](docs/data_contract.md) pour le détail exact des schémas, clés Kafka, headers, zones Parquet (`curated/`, `features/`, `invalid/`, `window_metrics_10m/`) et garantie *exactly-once* (Parquet) / *at-least-once* (Kafka).
