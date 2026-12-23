# Architecture — Haitham : Traitement distribué et features temps réel avec Spark

## 1. Position dans l'architecture globale

```mermaid
flowchart LR
    GEN["Générateur / Producteur<br/>(Membre 1)"] --> KR["Kafka<br/>transactions-raw<br/>(clé: customer_id)"]
    KR --> Q1["Query 1: m2_curated_dlq<br/>(stateless, non-bloquant)"]
    KR --> Q2["Query 2: m2_features<br/>(stateful, watermark + causal)"]
    KR -. optionnel .-> Q3["Query 3: m2_window_monitor_10m<br/>(JVM F.window 10m / 1m)"]

    Q1 --> CUR["HDFS/Local Parquet<br/>curated/ (event_date=...)<br/>SANS is_fraud"]
    Q1 --> INVP["HDFS/Local Parquet<br/>invalid/ (DLQ audit)"]
    Q1 --> INVK["Kafka DLQ<br/>transactions-invalid"]

    Q2 --> FEATP["HDFS/Local Parquet<br/>features/ (event_date=...)<br/>SANS is_fraud"]
    Q2 --> FEATK["Kafka<br/>transactions-features<br/>(clé: customer_id, SANS is_fraud)"]
    Q2 --> MET["Télémétrie JSONL<br/>metrics/streaming_metrics.jsonl<br/>validation_metrics.jsonl"]

    Q3 --> WINP["HDFS/Local Parquet<br/>window_metrics_10m/"]

    CUR --> BF["batch_features_job.py<br/>(même moteur feature_engine.py)"]
    BF --> M3B["Entraînement ML batch<br/>(Membre 3)"]
    FEATK --> M3S["Scoring online<br/>(Membre 3)"]
    FEATP --> M4["Tables Hive / HDFS / HBase<br/>(Membre 4)"]
    CUR --> M5["Graphe client-commerçant-appareil<br/>(Membre 5)"]
```

## 2. Décisions d'architecture clés

### 2.1 Pourquoi deux requêtes Structured Streaming découplées ?
- **`m2_curated_dlq` (stateless)** : valide chaque message JSON entrant, supprime immédiatement `is_fraud` (anti-fuite), archive les transactions valides dans `curated/` et route les messages invalides vers `invalid/` + Kafka `transactions-invalid`. Un message corrompu ne bloque jamais ni ne ralentit la chaîne stateful.
- **`m2_features` (stateful)** : consomme les événements valides, applique un watermark UTC (`withWatermark("event_time", delay)`), maintient l'état borné par client via `applyInPandasWithState` avec `EventTimeTimeout`, calcule les fenêtres glissantes exactes et émet **une ligne de features par transaction valide** (latence faible, zéro duplication de ligne, zéro donnée future).
- **`m2_window_monitor_10m` (optionnel, pure JVM SQL)** : implémente l'agrégation native Spark `F.window("event_time", "10 minutes", "1 minute")` avec watermark pour le monitoring de flotte et comme **oracle indépendant** vérifiant nos agrégats 10 min.

### 2.2 Pourquoi `applyInPandasWithState` plutôt que `F.window` seul pour le scoring ?
| Critère | `F.window("10 minutes", "1 minute")` (append) | `applyInPandasWithState` causal (`feature_engine.py`) |
| --- | --- | --- |
| Lignes émises par transaction | ~10 fenêtres chevauchantes | Exactement 1 ligne par transaction valide |
| Latence d'émission | Attend `window_end + watermark` (≥ 10 min) | Immédiate (déclencheur micro-batch 1–2 s) |
| Fuite de données futures | Fenêtre `[t, t+10m)` inclut le futur | Strictement causal `(t-W, t]` et baseline `< t` |
| Diversité exacte (`distinct_merchants_10m`) | Approximative (`approx_count_distinct`) | Exacte |
| Écart à la baseline individuelle (Welford) | Non disponible nativement | Exact, O(1) incrémental, hors tx courante |
| Changement / nouveauté commerçant-appareil | Non disponible nativement | Exact |
| Parité batch / online | Différente selon découpage | **100 % identique** (même fonction pure Python) |
| Exécution | JVM pure (très rapide) | Python + PyArrow (sérialisation à mesurer) |

### 2.3 Gestion mémoire et tolérance aux pannes
- **État compact par client** : sérialisé en JSON UTF-8 compact (pas de `pickle` pour la sécurité et la maintenabilité).
- **Repliage incrémental (Welford)** : tout événement antérieur à `watermark - max_window_24h` (ou au-delà de `max_retained_events_per_customer = 2000`) est replié dans un snapshot statistique O(1) `(base_count, base_mean, base_m2, base_first_ts_ms, base_last_event)` + ensembles bornés (`max_known_entities_per_customer = 5000`).
- **Déduplication bornée** : `seen_tx_ids` est élagué à `watermark - dedup_ttl_seconds` (24 h par défaut). Option `use_global_dedup=true` disponible pour activer `dropDuplicatesWithinWatermark(["transaction_id"])` (coût mémoire supérieur, détecte aussi les doublons inter-clients).
- **Expiration d'état** : `GroupStateTimeout.EventTimeTimeout` supprime automatiquement l'état des clients inactifs au-delà de `max_window + watermark + timeout_grace_seconds`.
- **State Store configurable** :
  - `hdfs` (`HDFSBackedStateStoreProvider`) — profil local/WSL léger.
  - `rocksdb` (`RocksDBStateStoreProvider` + changelog checkpointing) — profil cluster HDFS à grande cardinalité client.

### 2.4 Partitionnement et parallélisme
- **Clé Kafka** : `customer_id` sur `transactions-raw` et `transactions-features` (6 partitions par défaut), garantissant l'ordre par client et la répartition parallèle entre exécuteurs Spark.
- **Partitionnement Parquet** : `event_date=YYYY-MM-DD/` uniquement (pas de sur-partitionnement par `hour` ou `batch_id`). Les fichiers produits par micro-batch sont préfixés `b{batch_id:010d}-part-*.parquet` et un utilitaire `compaction.py` permet à Membre 4 de compacter les petits fichiers pour Hive.

### 2.5 Profils d'exécution
- `configs/streaming.local.yaml` : profil réduit local/WSL (`local[2]`, `file://`, pas besoin de HDFS/Kafka pour tests et benchmarks).
- `configs/streaming.docker.yaml` : profil Docker Compose (`docker-compose.haitham.yml` avec Kafka KRaft seul).
- `configs/streaming.default.yaml` : profil cluster (`yarn`, `hdfs://namenode:9000/fraud`, `rocksdb`, Kafka `kafka:29092`).
