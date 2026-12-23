# Catalogue de Features — Haitham (v1.0.0)

- **Version des features** : `1.0.0`
- **Version du schéma d'entrée** : `1.0`
- **Nombre total de colonnes publiées** : `83`
- **Nombre de features ML (`ml_feature=true`)** : `60`
- **Champ interdit (anti-fuite)** : `is_fraud` (supprimé dès la validation, jamais publié ni dans `curated`, ni dans `features`, ni sur `transactions-features`).
- **Convention de bornes temporelles** :
  - Fenêtres glissantes & diversité : semi-ouvertes à gauche `(t - W, t]` (inclut la transaction courante, aucune donnée future).
  - Baseline historique, écarts, `prev_tx`, changements & nouveautés : strictement antérieures (`< (t, transaction_id)`) pour éviter qu'une fraude massive ne masque son propre écart.
  - Départage déterministe des timestamps égaux : `(event_time_ms, transaction_id)`.
- **Parité batch/online** : les jobs streaming et batch appellent exactement le même moteur pur Python (`src/fraud_streaming/feature_engine.py`).
- **Source unique de vérité** : généré automatiquement par `scripts/export_feature_catalog.py` depuis `src/fraud_streaming/feature_catalog.py`.

| Colonne | Type Spark | Groupe | Fenêtre | ML | Disponibilité | Fraîcheur | Formule | Politique null / cold-start | Description |
| --- | --- | --- | --- | :---: | --- | --- | --- | --- | --- |
| `transaction_id` | `string` | `identifier` | `event` | non | `online_and_batch` | real-time | `canonical field` | not null | Unique transaction identifier. |
| `event_time` | `timestamp` | `identifier` | `event` | non | `online_and_batch` | real-time | `ISO-8601 UTC` | not null | UTC event timestamp from source system. |
| `event_date` | `date` | `identifier` | `event` | non | `online_and_batch` | real-time | `to_date(event_time)` | not null | UTC calendar date derived from event_time (Parquet partition key). |
| `customer_id` | `string` | `identifier` | `event` | non | `online_and_batch` | real-time | `canonical field` | not null | Customer account identifier (Kafka partition key & state key). |
| `merchant_id` | `string` | `identifier` | `event` | non | `online_and_batch` | real-time | `canonical field` | not null | Merchant identifier. |
| `device_id` | `string` | `identifier` | `event` | non | `online_and_batch` | real-time | `canonical field` | not null | Device/terminal identifier. |
| `amount` | `double` | `identifier` | `event` | oui | `online_and_batch` | real-time | `canonical field` | not null | Transaction amount in explicit currency (> 0). |
| `currency` | `string` | `identifier` | `event` | non | `online_and_batch` | real-time | `upper(trim(currency))` | not null | ISO-4217 currency code (e.g. EUR, USD, MAD). |
| `country` | `string` | `identifier` | `event` | non | `online_and_batch` | real-time | `coalesce(country, location)` | not null | Transaction country or normalized location alias. |
| `channel` | `string` | `identifier` | `event` | non | `online_and_batch` | real-time | `upper(trim(channel))` | not null | Payment channel (CARD, ONLINE, POS, ATM, MOBILE, WIRE, TRANSFER, OTHER). |
| `schema_version` | `string` | `provenance` | `n/a` | non | `online_and_batch` | real-time | `'1.0'` | not null | Canonical raw input event schema version. |
| `feature_version` | `string` | `provenance` | `n/a` | non | `online_and_batch` | real-time | `'1.0.0'` | not null | Feature catalog/definition version for parity tracking. |
| `source_topic` | `string` | `provenance` | `n/a` | non | `online_and_batch` | real-time | `Kafka metadata.topic` | not null | Source Kafka topic or file_json tag. |
| `source_partition` | `int` | `provenance` | `n/a` | non | `online_and_batch` | real-time | `Kafka metadata.partition` | null for file_json | Source Kafka partition. |
| `source_offset` | `long` | `provenance` | `n/a` | non | `online_and_batch` | real-time | `Kafka metadata.offset` | null for file_json | Source Kafka offset. |
| `ingested_at_utc` | `timestamp` | `provenance` | `n/a` | non | `online_only_meta` | real-time | `coalesce(ingested_at, kafka_ts, now_utc)` | not null | UTC timestamp when event was ingested/received by streaming validator. |
| `processed_at_utc` | `timestamp` | `provenance` | `n/a` | non | `online_only_meta` | real-time | `processing clock UTC` | not null | UTC timestamp when features were emitted. |
| `batch_id` | `long` | `provenance` | `n/a` | non | `online_only_meta` | real-time | `foreachBatch batch_id` | null in batch mode | Spark micro-batch identifier for idempotency & lineage (null in batch job). |
| `event_hour_utc` | `int` | `temporal_context` | `event` | oui | `online_and_batch` | real-time | `hour(event_time_utc)` | not null | Hour of day in UTC [0..23]. |
| `event_day_of_week_utc` | `int` | `temporal_context` | `event` | oui | `online_and_batch` | real-time | `isoweekday(event_time_utc)` | not null | ISO day of week in UTC (1=Monday .. 7=Sunday). |
| `is_weekend_utc` | `int` | `temporal_context` | `event` | oui | `online_and_batch` | real-time | `int(dow in (6, 7))` | not null | 1 if Saturday or Sunday in UTC else 0. |
| `is_night_tx_utc` | `int` | `temporal_context` | `event` | oui | `online_and_batch` | real-time | `int(hour in night_hours_utc)` | not null | 1 if event_hour_utc is in configured night hours [0..5] else 0. |
| `tx_count_10m` | `int` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `count(e: t-600s < e.t <= t)` | min 1 | Number of customer transactions in trailing 10 minutes including current tx. |
| `tx_amount_sum_10m` | `double` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `sum(e.amount)` | not null (>0) | Cumulative amount spent by customer in trailing 10 minutes. |
| `tx_amount_mean_10m` | `double` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `sum_10m / count_10m` | not null | Mean transaction amount in trailing 10 minutes. |
| `tx_amount_max_10m` | `double` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `max(e.amount)` | not null | Maximum transaction amount in trailing 10 minutes. |
| `tx_amount_min_10m` | `double` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `min(e.amount)` | not null | Minimum transaction amount in trailing 10 minutes. |
| `tx_amount_range_10m` | `double` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `max_10m - min_10m` | 0.0 when count==1 | Amount dispersion range in trailing 10 minutes. |
| `tx_amount_std_10m` | `double` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `sqrt(mean((x - mean_10m)^2))` | 0.0 when count==1 | Population standard deviation of amounts in trailing 10 minutes. |
| `tx_amount_cv_10m` | `double` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `std_10m / mean_10m` | 0.0 when count==1 or mean<=0 | Coefficient of variation (relative dispersion) in trailing 10 minutes. |
| `tx_velocity_per_min_10m` | `double` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `tx_count_10m / 10.0` | not null | Transaction frequency velocity over trailing 10 minutes. |
| `amount_velocity_per_min_10m` | `double` | `window_10m` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `tx_amount_sum_10m / 10.0` | not null | Spend velocity (amount per minute) over trailing 10 minutes. |
| `seconds_since_prev_tx` | `double` | `window_10m` | `strict < t` | oui | `online_and_batch` | per-transaction | `(t - prev_t) / 1000.0` | null on first transaction (impute with median/sentinel in ML) | Elapsed seconds since the customer's immediately preceding transaction. |
| `tx_count_1h` | `int` | `window_1h` | `(t-1h, t]` | oui | `online_and_batch` | per-transaction | `count(e: t-3600s < e.t <= t)` | min 1 | Number of customer transactions in trailing 1 hour including current tx. |
| `tx_amount_sum_1h` | `double` | `window_1h` | `(t-1h, t]` | oui | `online_and_batch` | per-transaction | `sum(e.amount)` | not null | Cumulative amount in trailing 1 hour. |
| `tx_amount_mean_1h` | `double` | `window_1h` | `(t-1h, t]` | oui | `online_and_batch` | per-transaction | `sum_1h / count_1h` | not null | Mean transaction amount in trailing 1 hour. |
| `tx_amount_max_1h` | `double` | `window_1h` | `(t-1h, t]` | oui | `online_and_batch` | per-transaction | `max(e.amount)` | not null | Maximum transaction amount in trailing 1 hour. |
| `tx_amount_std_1h` | `double` | `window_1h` | `(t-1h, t]` | oui | `online_and_batch` | per-transaction | `sqrt(mean((x - mean_1h)^2))` | 0.0 when count==1 | Population standard deviation of amounts in trailing 1 hour. |
| `tx_count_24h` | `int` | `window_24h` | `(t-24h, t]` | oui | `online_and_batch` | per-transaction | `count(e: t-86400s < e.t <= t)` | min 1 | Number of customer transactions in trailing 24 hours including current tx. |
| `tx_amount_sum_24h` | `double` | `window_24h` | `(t-24h, t]` | oui | `online_and_batch` | per-transaction | `sum(e.amount)` | not null | Cumulative amount in trailing 24 hours. |
| `tx_amount_mean_24h` | `double` | `window_24h` | `(t-24h, t]` | oui | `online_and_batch` | per-transaction | `sum_24h / count_24h` | not null | Mean transaction amount in trailing 24 hours. |
| `tx_amount_max_24h` | `double` | `window_24h` | `(t-24h, t]` | oui | `online_and_batch` | per-transaction | `max(e.amount)` | not null | Maximum transaction amount in trailing 24 hours. |
| `tx_amount_std_24h` | `double` | `window_24h` | `(t-24h, t]` | oui | `online_and_batch` | per-transaction | `sqrt(mean((x - mean_24h)^2))` | 0.0 when count==1 | Population standard deviation of amounts in trailing 24 hours. |
| `hist_tx_count` | `long` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `Welford prior count` | 0 on first transaction | Total prior transactions seen for this customer before current tx. |
| `has_baseline` | `boolean` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `hist_tx_count >= 1` | not null | True if customer has at least 1 prior transaction. |
| `is_cold_start` | `boolean` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `hist_tx_count < min_baseline_tx` | not null | True if hist_tx_count < min_baseline_tx (configured default 3). |
| `hist_amount_mean` | `double` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `Welford mean(< t)` | null when hist_tx_count==0 | Historical mean amount across prior transactions (Welford online). |
| `hist_amount_std` | `double` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `sqrt(m2 / hist_tx_count)` | null when hist_tx_count < 2 | Historical population std across prior transactions (Welford online). |
| `amount_diff_baseline` | `double` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `amount - hist_amount_mean` | 0.0 when hist_tx_count==0 | Current amount minus historical baseline mean. |
| `amount_ratio_baseline` | `double` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `amount / hist_amount_mean` | 1.0 when hist_tx_count==0 | Current amount divided by historical baseline mean. |
| `amount_zscore_baseline` | `double` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `(amount - hist_amount_mean) / hist_amount_std` | 0.0 when hist_tx_count < 2 or std <= 1e-9 | Standardized deviation of current amount from customer's historical baseline. |
| `amount_ratio_10m_prev` | `double` | `baseline` | `(t-10m, t)` | oui | `online_and_batch` | per-transaction | `amount / mean(prev 10m)` | null when no prior tx in 10m | Current amount divided by mean of strictly prior transactions in trailing 10 minutes. |
| `baseline_tx_rate_per_10m` | `double` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `hist_tx_count / max(elapsed_s / 600, 1.0)` | 0.0 when hist_tx_count==0 | Historical average transaction frequency per 10-minute bucket (min 1 bucket elapsed). |
| `freq_diff_10m_vs_baseline` | `double` | `baseline` | `(t-10m, t] vs < t` | oui | `online_and_batch` | per-transaction | `tx_count_10m - baseline_tx_rate_per_10m` | not null | Difference between current 10m count and historical 10m rate. |
| `freq_change_ratio_10m` | `double` | `baseline` | `(t-10m, t] vs < t` | oui | `online_and_batch` | per-transaction | `tx_count_10m / max(baseline_tx_rate_per_10m, floor)` | 1.0 when hist_tx_count==0 | Ratio of current 10m count to historical 10m rate (floored denominator 0.1). |
| `prev_tx_gap_ratio` | `double` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `seconds_since_prev_tx / (elapsed_s / hist_tx_count)` | null on first tx or zero elapsed | Gap since previous tx relative to historical mean inter-tx gap (<1 = faster than usual). |
| `merchant_changed` | `int` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `int(prev exists and merchant_id != prev.merchant_id)` | 0 on first transaction | 1 if merchant_id differs from immediately preceding transaction else 0. |
| `device_changed` | `int` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `int(prev exists and device_id != prev.device_id)` | 0 on first transaction | 1 if device_id differs from immediately preceding transaction else 0. |
| `country_changed` | `int` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `int(prev exists and country != prev.country)` | 0 on first transaction | 1 if country differs from immediately preceding transaction else 0. |
| `channel_changed` | `int` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `int(prev exists and channel != prev.channel)` | 0 on first transaction | 1 if channel differs from immediately preceding transaction else 0. |
| `is_new_merchant` | `int` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `int(merchant_id not in prior_merchants)` | 1 on first transaction | 1 if merchant_id was never seen before in customer's retained/base history else 0. |
| `is_new_device` | `int` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `int(device_id not in prior_devices)` | 1 on first transaction | 1 if device_id was never seen before in customer's retained/base history else 0. |
| `is_new_country` | `int` | `baseline` | `strict < t` | oui | `online_and_batch` | per-transaction | `int(country not in prior_countries)` | 1 on first transaction | 1 if country was never seen before in customer's retained/base history else 0. |
| `merchant_switches_10m` | `int` | `baseline` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `sum(m[i] != m[i-1] in 10m)` | 0 when count <= 1 | Number of consecutive merchant changes within trailing 10-minute window. |
| `device_switches_10m` | `int` | `baseline` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `sum(d[i] != d[i-1] in 10m)` | 0 when count <= 1 | Number of consecutive device changes within trailing 10-minute window. |
| `distinct_merchants_10m` | `int` | `diversity` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `nunique(merchant_id in 10m)` | min 1 | Exact distinct merchants used by customer in trailing 10 minutes. |
| `distinct_devices_10m` | `int` | `diversity` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `nunique(device_id in 10m)` | min 1 | Exact distinct devices used by customer in trailing 10 minutes. |
| `distinct_countries_10m` | `int` | `diversity` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `nunique(country in 10m)` | min 1 | Exact distinct countries used by customer in trailing 10 minutes. |
| `distinct_channels_10m` | `int` | `diversity` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `nunique(channel in 10m)` | min 1 | Exact distinct channels used by customer in trailing 10 minutes. |
| `distinct_merchants_1h` | `int` | `diversity` | `(t-1h, t]` | oui | `online_and_batch` | per-transaction | `nunique(merchant_id in 1h)` | min 1 | Exact distinct merchants in trailing 1 hour. |
| `distinct_devices_1h` | `int` | `diversity` | `(t-1h, t]` | oui | `online_and_batch` | per-transaction | `nunique(device_id in 1h)` | min 1 | Exact distinct devices in trailing 1 hour. |
| `distinct_countries_1h` | `int` | `diversity` | `(t-1h, t]` | oui | `online_and_batch` | per-transaction | `nunique(country in 1h)` | min 1 | Exact distinct countries in trailing 1 hour. |
| `distinct_merchants_24h` | `int` | `diversity` | `(t-24h, t]` | oui | `online_and_batch` | per-transaction | `nunique(merchant_id in 24h)` | min 1 | Exact distinct merchants in trailing 24 hours. |
| `distinct_devices_24h` | `int` | `diversity` | `(t-24h, t]` | oui | `online_and_batch` | per-transaction | `nunique(device_id in 24h)` | min 1 | Exact distinct devices in trailing 24 hours. |
| `distinct_countries_24h` | `int` | `diversity` | `(t-24h, t]` | oui | `online_and_batch` | per-transaction | `nunique(country in 24h)` | min 1 | Exact distinct countries in trailing 24 hours. |
| `merchant_diversity_ratio_10m` | `double` | `diversity` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `distinct_merchants_10m / tx_count_10m` | 1.0 when count==1 | Fraction of trailing 10m transactions at distinct merchants. |
| `device_diversity_ratio_10m` | `double` | `diversity` | `(t-10m, t]` | oui | `online_and_batch` | per-transaction | `distinct_devices_10m / tx_count_10m` | 1.0 when count==1 | Fraction of trailing 10m transactions on distinct devices. |
| `is_out_of_order` | `boolean` | `streaming_meta` | `arrival` | non | `online_only_meta` | per-transaction | `event_time_ms < prev_max_ts_ms` | False in batch mode | True if event_time < previously observed max event_time for this customer. |
| `is_late_event` | `boolean` | `streaming_meta` | `arrival` | non | `online_only_meta` | per-transaction | `lateness_seconds > grace` | False in batch mode | True if out-of-order past configured late_event_grace_seconds. |
| `lateness_seconds` | `double` | `streaming_meta` | `arrival` | non | `online_only_meta` | per-transaction | `max(0, (prev_max_ts_ms - event_time_ms) / 1000)` | 0.0 for on-time / batch | Seconds behind customer's previously observed max event_time (>= 0). |
| `watermark_utc` | `timestamp` | `streaming_meta` | `arrival` | non | `online_only_meta` | micro-batch | `state.getCurrentWatermarkMs()` | null on batch 0 or batch mode | Active Spark global watermark UTC at processing time. |
| `label_field_stripped` | `boolean` | `streaming_meta` | `n/a` | non | `online_and_batch` | real-time | `validator flag` | not null | True if raw input carried is_fraud and validator stripped it (anti-leakage audit). |
| `state_overflow_folded` | `boolean` | `streaming_meta` | `n/a` | non | `online_and_batch` | per-transaction | `state buffer overflow guard` | not null | True if customer history exceeded max_retained_events_per_customer and oldest events were folded into base stats. |
