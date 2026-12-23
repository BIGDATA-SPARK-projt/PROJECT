# Politique de gestion du temps événementiel, du watermark et des événements tardifs

## 1. Référentiel temporel
- **Fuseau horaire unique** : `UTC` (`spark.sql.session.timeZone=UTC`). Tout timestamp ISO-8601 avec offset (ex. `+02:00`) est converti en UTC dès la validation.
- **Horloge de calcul** : le temps événementiel `event_time` (et non l'heure de réception) gouverne les fenêtres glissantes, la baseline et le watermark.
- **Départage déterministe** : deux transactions ayant exactement le même `event_time_ms` sont ordonnées par `(event_time_ms, transaction_id)`.

## 2. Classification et traitement des événements

Soit `W` le délai de watermark configuré (`streaming.watermark_delay`, défaut **`2 minutes`**) et `wm = max_global_event_time - W` le watermark actif calculé par Spark :

| Catégorie | Condition | Action appliquée | Trace & métriques |
| --- | --- | --- | --- |
| **À l'heure** | `event_time >= prev_customer_max_ts` et `event_time >= wm` | Traité normalement dans les fenêtres `(t-W, t]` et la baseline `< t`. | `is_out_of_order=false`, `is_late_event=false`, `lateness_seconds=0.0` |
| **Désordonné / tardif toléré** | `wm <= event_time < prev_customer_max_ts` | **Accepté**, évalué de manière **strictement causale** (exclut les transactions futures déjà reçues en mémoire !). Politique **append-only non rétractante** : les scores déjà émis en aval ne sont pas réécrits. | `is_out_of_order=true`, `is_late_event=true` (si `lateness_seconds > grace`), `lateness_seconds > 0`, `watermark_utc` |
| **Trop tardif (hors watermark)** | `event_time < wm` (pour `wm > 0`) | **Rejeté / ignoré** par le watermark Spark (et garde défensive dans `feature_engine.py`) afin de borner strictement la mémoire d'état. | Comptabilisé dans `stateOperators[].numRowsDroppedByWatermark` (JSONL) |
| **Doublon** | `transaction_id` déjà présent dans `seen_tx_ids` (TTL 24 h au-delà du watermark) | **Ignoré** de façon idempotente sans modifier les agrégats ni la baseline. | Comptabilisé en interne (`duplicates_dropped`); option `use_global_dedup=true` pour dédup inter-clients |
| **Date impossible / futur excessif** | Année `< 2000` ou `event_time > max(now, kafka_ts) + 300s` | **Routé en DLQ** (`transactions-invalid` + Parquet `invalid/`), ne bloque pas le flux. | `error_code = IMPOSSIBLE_DATE` |

## 3. Compromis assumés (limites documentées)
1. **Non-rétractation** : si une transaction tardive `L` (à `10:01`) arrive après une transaction `T` (à `10:02`) déjà scorée et envoyée à Kafka, `L` obtient des features exactes (ne voit pas `T`), mais l'événement `T` déjà publié n'est **pas** recalculé rétroactivement en streaming. L'entraînement batch (`batch_features_job.py`) sur l'historique complet recalcule `T` avec `L` présent — d'où la recommandation de calibrer `watermark_delay` selon la distribution réelle des retards réseau mesurés.
2. **Mémoire vs couverture des retards** : un watermark plus grand accepte davantage d'événements tardifs mais retient l'état des clients plus longtemps en mémoire (cf. résultats chiffrés dans [`docs/benchmark_report.md`](benchmark_report.md)).
3. **Déduplication par client vs globale** : par défaut (`use_global_dedup=false`), la déduplication est exacte par `(customer_id, transaction_id)` avec un seul opérateur stateful. Activer `use_global_dedup=true` couvre aussi un `transaction_id` réutilisé sous un autre `customer_id`, au prix d'un second opérateur stateful en mémoire.
