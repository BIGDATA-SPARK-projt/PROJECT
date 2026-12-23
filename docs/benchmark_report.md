# Rapport de benchmark — Haitham (Apache Spark 4.2.0)

Toutes les mesures ci-dessous proviennent de l'exécution réelle et reproductible de [`scripts/run_benchmark.py`](../scripts/run_benchmark.py).
Données brutes archivées dans :
- [`benchmarks/results/benchmark_summary.json`](../benchmarks/results/benchmark_summary.json)
- [`benchmarks/results/benchmark_throughput.csv`](../benchmarks/results/benchmark_throughput.csv)
- [`benchmarks/results/benchmark_watermark.csv`](../benchmarks/results/benchmark_watermark.csv)

## 1. Environnement de mesure
- **Moteur** : Apache Spark `4.2.0` (`local[2]`, Scala `2.13.18`, OpenJDK `17.0.21.1`)
- **Python** : `3.12.3` (`pandas 2.3.3`, `pyarrow 27.0.0`)
- **OS** : `Linux-6.6.87.2-microsoft-standard-WSL2-x86_64`
- **Ressources** : `4` vCPU, `15.62 Go` RAM
- **Configuration** : `state_store_provider = hdfs`, `shuffle_partitions = 4`, `trigger = available_now`, `5` micro-batches JSONL, `50` clients (pour la montée en charge), `2 %` invalides, `2 %` doublons, `3 %` tardifs.

## 2. Montée en charge — débit, latence p50/p95/p99 et mémoire d'état

| Volume d'entrée | Features émises | Batchs | Temps total (s) | Débit E2E (rows/s) | Débit calcul (rows/s) | Batch p50 / p95 (ms) | Latence proc p50 / p95 / p99 / max (ms) | État max (lignes / Ko) | RSS driver max (Mo) |
| ---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | ---: |
| 500 *(démarrage à froid JVM/Python)* | 483 | 5 | 27.79 | 17.99 | 20.53 | 2797 / 10962.8 | 999 / 9079.7 / 9387.0 / 9437 | 50 / 110.48 Ko | 110.61 |
| 2 000 *(régime établi)* | 1 918 | 5 | 10.37 | 192.91 | 204.56 | 1761 / 2150.2 | 589 / 1002.8 / 1136.0 / 1176 | 50 / 363.59 Ko | 112.86 |
| 5 000 *(régime établi)* | 4 816 | 5 | 13.08 | **382.39** | **441.75** | 2126 / 2458.6 | **856 / 1386.0 / 1459.0 / 1501** | 50 / 856.36 Ko | 116.98 |

### Observations clés
1. **Effet de démarrage à froid** : le run `500` subit l'initialisation des workers Python/PyArrow (~9 s sur le premier micro-batch). À chaud (`2 000` et `5 000` tx), la latence médiane de traitement descend sous la seconde (`589 ms` à `856 ms`) et le débit grimpe à **`441.75` features émises/s** sur seulement 2 threads locaux (`local[2]`).
2. **Empreinte mémoire bornée** : le nombre de clés d'état reste exactement égal au nombre de clients actifs (`50`). L'état passe de `110 Ko` (`~2.2 Ko/client`) à `856 Ko` (`~17.1 Ko/client`) pour 5 000 événements — soit une croissance linéaire maîtrisée grâce à la sérialisation JSON compacte et au repliage Welford au-delà des fenêtres.
3. **RSS driver quasi stable** : `110.6 Mo → 117.0 Mo` entre 500 et 5 000 événements.

## 3. Effet du watermark sur les événements tardifs et la mémoire

Jeu contrôlé : `56` transactions valides réparties sur 3 micro-batches (`part_000`, `part_001` avançant la frontière à `10:25:00Z`, `part_002` injectant **4 événements tardifs** à `15 s`, `90 s`, `5 min` et `15 min` de retard sur `C-1..C-4`).

| Watermark | Émises / 56 | Tardifs acceptés | Tardifs rejetés | IDs acceptés | IDs rejetés | Métrique Spark `droppedByWm` | État max (Ko) | Temps (s) |
| --- | :---: | :---: | :---: | --- | --- | :---: | ---: | ---: |
| `30 seconds` | 53 | **1 / 4** | 3 / 4 | `LATE-15S` | `LATE-90S`, `LATE-5M`, `LATE-15M` | 1 | 12.66 | 4.77 |
| `2 minutes` | 54 | **2 / 4** | 2 / 4 | `LATE-15S`, `LATE-90S` | `LATE-5M`, `LATE-15M` | 1 | 12.66 | 4.45 |
| `10 minutes` | 55 | **3 / 4** | 1 / 4 | `LATE-15S`, `LATE-90S`, `LATE-5M` | `LATE-15M` | 1 | 12.66 | 4.56 |
| `30 minutes` | 56 | **4 / 4** | 0 / 4 | tous | aucun | 0 | 13.80 | 5.02 |

### Analyse
- La politique de watermark suit exactement le seuil théorique attendu (`30s`→1/4, `2m`→2/4, `10m`→3/4, `30m`→4/4).
- **Point technique observé sur Spark 4.2.0** : avec `applyInPandasWithState`, une partie des événements hors watermark peut atteindre la fonction Python avant d'être filtrée par notre garde défensive (`if watermark_ms > 0 and evt.ts_ms < watermark_ms`), ce qui explique pourquoi la métrique native `numRowsDroppedByWatermark` vaut `1` alors que 2 ou 3 événements sont effectivement écartés. La garde applicative garantit un comportement déterministe identique dans tous les cas.
- Sur ce faible volume (5 clients), le surcoût mémoire à `30 minutes` reste modéré (`+9 %` : `12.66 Ko → 13.80 Ko`). À grande échelle, un watermark de **`2 minutes`** offre un compromis équilibré entre tolérance réseau et mémoire.

## 4. Test de reprise depuis checkpoint

- Phase 1 : `300` événements → `300` lignes émises dans `features/`.
- Arrêt complet de la requête.
- Phase 2 : ajout de `300` nouveaux événements **+ `50` doublons rejoués** de la phase 1.
- Redémarrage depuis le **même checkpoint** :
  - **Temps de reprise** : **`2.226 s`**
  - **Total émis après reprise** : **`600`** (`600` `transaction_id` distincts)
  - **Événements perdus** : **`0`**
  - **Doublons en sortie** : **`0`**

## 5. Comparaison avec les fenêtres natives Spark JVM (`F.window("10 minutes", "1 minute")`)

| Pipeline (`2 000` tx) | Lignes en sortie | Temps (s) | Débit entrée (rows/s) | Commentaire |
| --- | ---: | ---: | ---: | --- |
| **Stateful causal `applyInPandasWithState`** (`60` features ML) | **1 918** *(1 par tx valide unique)* | 10.37 | 192.91 | Zéro donnée future, émission immédiate, baseline Welford, diversité exacte, parité batch/online |
| **Natif JVM `F.window("10m", "1m")`** (`append`) | 3 033 *(fenêtres chevauchantes)* | **5.96** | **335.86** | ~1.7× plus rapide mais ~1.6× plus de lignes produites, sans baseline ni diversité exacte, attente `window_end + watermark` |

## 6. Limites identifiées & pistes d'optimisation
1. **Exécution mono-nœud** : benchmarks exécutés sur `local[2]` avec source `file_json` (hors latence réseau broker Kafka). Un benchmark cluster Kafka 6 partitions + HDFS + `rocksdb` devra être mesuré lors de l'intégration S6.
2. **Sérialisation Python/PyArrow** : un `FutureWarning` pandas est émis en interne par `pyspark/sql/pandas/serializers.py` (Spark 4.2.0 + pandas 2.3.3). Migrer vers `transformWithStateInPandas` ou Scala `flatMapGroupsWithState` réduirait encore l'overhead d'un facteur ~1.5–2× si les volumes dépassent 5 000 tx/s.
3. **Cold start** : prévoir un warm-up de micro-batch avant toute démonstration chronométrée de latence p95.
