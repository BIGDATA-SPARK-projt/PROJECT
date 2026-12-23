# Procédure d'exploitation et de reprise sur incident (Runbook — Haitham)

## 1. Emplacements de checkpoint
Chaque requête possède un répertoire de checkpoint **indépendant** sous `CHECKPOINT_BASE_URI` :
- `<CHECKPOINT_BASE_URI>/m2_curated_dlq` (stateless : offsets Kafka/fichiers uniquement)
- `<CHECKPOINT_BASE_URI>/m2_features` (stateful : offsets + état clients `CustomerState` + watermarks)
- `<CHECKPOINT_BASE_URI>/m2_window_monitor_10m` (optionnel : fenêtres natives JVM)

> **Règle d'or** : ne jamais utiliser `/tmp` en production/démonstration prolongée et ne jamais partager un même `checkpointLocation` entre deux requêtes différentes.

## 2. Arrêt propre et redémarrage
1. Envoyer `SIGINT` / `SIGTERM` au processus Spark (`spark.sql.streaming.stopGracefullyOnShutdown=true` termine le micro-batch courant avant l'arrêt).
2. Relancer exactement la même commande avec le **même** `CHECKPOINT_BASE_URI` et la **même** configuration :
   ```bash
   bash scripts/run_streaming.sh configs/streaming.docker.yaml
   ```
3. Vérifier dans `metrics/streaming_metrics.jsonl` que `batch_id` reprend exactement à `dernier_batch_commit + 1` sans réinitialisation à `0`.
4. Vérifier que `_committed_batches/batch_*.json` est continu dans `features/` et `curated/`.

## 3. Crash brutal en plein micro-batch
- **Parquet (`curated/`, `features/`, `invalid/`)** :
  - Si le crash intervient **pendant** l'écriture dans `.staging_batch_<id>`, le redémarrage supprime le staging partiel et rejoue proprement le batch.
  - Si le crash intervient **après** le déplacement de quelques fichiers mais **avant** l'écriture de `_committed_batches/batch_<id>.json`, le redémarrage supprime les fichiers préfixés `b<id:010d>-*` puis recommit atomiquement.
  - Si le crash intervient **après** le marker `_committed_batches/batch_<id>.json` mais **avant** le commit du checkpoint Spark, le rejeu détecte le marker et **saute** l'écriture (`skipped_duplicate_batch`) → **zéro doublon Parquet**.
- **Kafka (`transactions-features`, `transactions-invalid`)** :
  - La ré-émission de ce micro-batch produit un second enregistrement portant le même `transaction_id` (sémantique *at-least-once*). Les consommateurs Membre 3/4 dédupliquent par `transaction_id`.

## 4. Scénarios de reprise spécifiques

### 4.1 Broker Kafka indisponible temporairement
- Les requêtes échouent proprement sans corrompre les checkpoints.
- Après retour du broker, relancer `run_streaming.sh`. Spark reprend exactement au dernier offset commité.
- Si des offsets Kafka ont expiré par rétention, vérifier `failOnDataLoss=true` en production pour être alerté explicitement (par défaut `false` en profil local/test).

### 4.2 Évolution du schéma ou des features (`feature_version`)
- **Changement compatible** (ajout d'un champ optionnel en entrée) : redémarrage direct depuis le checkpoint existant.
- **Changement incompatible** (modification du format `CustomerState`, des colonnes de `FEATURES_SCHEMA`, de la logique de fenêtre ou de `spark.sql.shuffle.partitions`) :
  1. Arrêter proprement les requêtes.
  2. Versionner un nouveau chemin de checkpoint (ex. `checkpoints/m2_v2/`).
  3. Lancer un replay depuis Kafka (`starting_offsets=earliest` ou timestamp précis) ou recalculer l'historique via `batch_features_job.py`.
  4. **Ne jamais** écraser un checkpoint actif sans archivage préalable.

### 4.3 Checkpoint corrompu / replay complet
1. Renommer le répertoire corrompu (`mv m2_features m2_features.corrupt.<timestamp>`).
2. Exécuter `compaction.py` si nécessaire pour inspecter/dédupliquer la zone Parquet existante.
3. Redémarrer sur un nouveau `checkpointLocation` avec `starting_offsets=earliest` (Kafka conserve 7 jours sur `transactions-raw`).

### 4.4 Pression mémoire / forte cardinalité client
1. Basculer `spark.state_store_provider` de `"hdfs"` à `"rocksdb"` (et `rocksdb_changelog_checkpointing: true`).
2. Vérifier `watermark_delay` (éviter une valeur excessive si les retards réels sont faibles).
3. Abaisser `max_retained_events_per_customer` (défaut `2000`) et surveiller le booléen `state_overflow_folded`.
4. Augmenter `spark.shuffle_partitions` proportionnellement au nombre de cœurs et de partitions Kafka.

## 5. Checklist de vérification post-reprise
- [ ] `metrics/streaming_metrics.jsonl` montre `query_started` puis `query_progress` avec `num_input_rows` > 0 et `exception: null`.
- [ ] Aucun fichier `*.parquet` orphelin dans `.staging_batch_*`.
- [ ] `python3 scripts/inspect_outputs.py --zone features` retourne `has is_fraud: False`.
- [ ] Vérifier l'absence de doublons de `transaction_id` (ou exécuter `compaction.py`).
- [ ] Vérifier la continuité de `hist_tx_count` pour un client témoin avant/après redémarrage.
