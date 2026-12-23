# Contrats de données & intégration inter-membres (Haitham)

## 1. Contrat d'entrée : `transactions-raw` (Membre 1 → Haitham)
- **Schéma JSON** : [`configs/schemas/transaction_raw_v1.schema.json`](../configs/schemas/transaction_raw_v1.schema.json) (`schema_version = "1.0"`).
- **Clé Kafka** : `customer_id` (UTF-8).
- **Champs obligatoires** :
  - `transaction_id` (string non vide, ≤ 128)
  - `event_time` (ISO-8601 UTC avec composante horaire, année ≥ 2000, tolérance futur ≤ 300 s)
  - `customer_id`, `merchant_id`, `device_id` (string non vide, ≤ 128)
  - `amount` (nombre fini, strictement positif : `0.01 <= amount <= 1_000_000.0`; booléens et chaînes rejetés)
  - `currency` (ISO-4217 : `^[A-Z]{3}$`, normalisé en majuscules)
  - `country` **ou** alias canonique `location` (normalisé vers `country`)
  - `channel` ∈ `{CARD, ONLINE, POS, ATM, MOBILE, WIRE, TRANSFER, OTHER}` (normalisé en majuscules)
- **Règle anti-fuite stricte** : si `is_fraud` (ou `fraud_label`, `label`) est présent dans le message brut, il est **supprimé dès la validation**, le booléen d'audit `label_field_stripped = true` est positionné, et aucun label n'apparaît dans `curated/`, `features/` ou `transactions-features`.

## 2. Contrat DLQ : `transactions-invalid` & zone Parquet `invalid/`
- **Schéma JSON** : [`configs/schemas/transaction_invalid_v1.schema.json`](../configs/schemas/transaction_invalid_v1.schema.json).
- **Clé Kafka** : `coalesce(transaction_id, raw_key, error_id)`.
- **Codes d'erreur structurés** :
  `JSON_PARSE_ERROR`, `MISSING_REQUIRED_FIELD`, `INVALID_EVENT_TIME`, `IMPOSSIBLE_DATE`, `INVALID_AMOUNT`, `INVALID_CURRENCY`, `INVALID_CHANNEL`, `INVALID_COUNTRY`, `UNSUPPORTED_SCHEMA_VERSION`, `MULTIPLE_VALIDATION_ERRORS`.
- **Idempotence** : `error_id` déterministe SHA-256 dérivé de `(source_topic, source_partition, source_offset, raw_payload)`.
- **Headers Kafka** : `schema_version`, `error_code`, `batch_id`.

## 3. Contrat de sortie : `transactions-features` & zone Parquet `features/` (Haitham → Membres 3 & 4)
- **Schéma JSON** : [`configs/schemas/transaction_features_v1.schema.json`](../configs/schemas/transaction_features_v1.schema.json) (généré automatiquement depuis `feature_catalog.py`).
- **Catalogue complet** : [`docs/feature_catalog.md`](feature_catalog.md) / [`docs/feature_catalog.json`](feature_catalog.json) (`feature_version = "1.0.0"`).
- **Clé Kafka** : `customer_id`.
- **Headers Kafka** : `schema_version`, `feature_version`, `transaction_id`, `batch_id`.
- **Garantie de livraison** :
  - **Parquet (`curated/`, `features/`, `invalid/`, `window_metrics_10m/`)** : écriture **exact-once idempotente** par `batch_id` via staging + renommage atomique + registre `_committed_batches/batch_NNNNNNNNNN.json`.
  - **Kafka (`transactions-features`, `transactions-invalid`)** : livraison **at-least-once** (standard Spark Kafka sink). Les consommateurs aval (Membre 3/4) doivent dédupliquer par `transaction_id` en cas de rejeu post-crash.

## 4. Points d'intégration avec les 4 autres lots
| Membre | Interface fournie / attendue | Détail |
| --- | --- | --- |
| **Membre 1 (Kafka)** | Entrée `transactions-raw` | Fournit JSON conforme v1.0, clé `customer_id`. Utiliser `configs/kafka_topics.yaml`. |
| **Membre 3 (ML)** | Flux `transactions-features` + `features/` Parquet + `batch_features_job.py` | Filtrer les colonnes `ml_feature=true` depuis `docs/feature_catalog.json`. Aucun `is_fraud` en inférence. Pour l'entraînement, joindre les labels offline par `transaction_id` hors du pipeline streaming. |
| **Membre 4 (HDFS/HBase/Hive)** | Zones Parquet partitionnées `event_date=YYYY-MM-DD/` | `curated/`, `features/`, `invalid/`, `window_metrics_10m/`. Utilitaire `compaction.py` fourni pour fusionner les petits fichiers avant chargement Hive. |
| **Membre 5 (Graphe)** | Zone `curated/` (arêtes horodatées `customer_id`–`merchant_id`–`device_id`) | Données typées UTC, dédupliquées, sans label `is_fraud`, prêtes pour GraphFrames/Neo4j. |
