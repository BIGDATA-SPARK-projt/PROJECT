"""Intégration Spark Structured Streaming du scorer (Membre 3).

Le job lit les transactions enrichies des features de fenêtre produites par le
Membre 2 (topic `transactions-features` par défaut), applique le scorer et
écrit :
- toutes les transactions scorées vers `transactions-scored` ;
- les alertes (`is_alert == True`) vers `fraud-alerts`.

Choix d'implémentation : `foreachBatch` + scoring pandas via l'artifact
joblib. C'est simple, testable localement et suffisant pour le prototype.
Limite connue : `toPandas()` rapatrie le microbatch sur le driver ; pour un
volume de production, remplacer par `mapInPandas` distribué (fonction fournie)
et un chargement de l'artifact par partition.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

import pandas as pd

from . import config as C
from .model import explain_row
from .score import FraudScorer, load_scorer

# Colonnes du flux d'entrée attendu (transactions brutes + features Membre 2).
INPUT_COLUMNS = [
    C.TRANSACTION_ID,
    C.EVENT_TIME,
    C.CUSTOMER_ID,
    C.MERCHANT_ID,
    C.DEVICE_ID,
    C.AMOUNT,
    C.CURRENCY,
    C.COUNTRY,
    C.CHANNEL,
    *C.UPSTREAM_WINDOW_FEATURES,
]

OUTPUT_COLUMNS = [
    C.TRANSACTION_ID,
    C.EVENT_TIME,
    C.CUSTOMER_ID,
    C.MERCHANT_ID,
    C.DEVICE_ID,
    "fraud_score",
    "threshold",
    "is_alert",
    "risk_level",
    "model_version",
    "feature_version",
]


def build_spark_schema():
    """Schéma Spark du JSON d'entrée (import paresseux de pyspark)."""
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    fields = [
        StructField(C.TRANSACTION_ID, StringType(), True),
        StructField(C.EVENT_TIME, StringType(), True),
        StructField(C.CUSTOMER_ID, StringType(), True),
        StructField(C.MERCHANT_ID, StringType(), True),
        StructField(C.DEVICE_ID, StringType(), True),
        StructField(C.AMOUNT, DoubleType(), True),
        StructField(C.CURRENCY, StringType(), True),
        StructField(C.COUNTRY, StringType(), True),
        StructField(C.CHANNEL, StringType(), True),
        StructField("tx_amount_mean_10m", DoubleType(), True),
        StructField("tx_amount_std_10m", DoubleType(), True),
        StructField("tx_count_10m", IntegerType(), True),
        StructField("distinct_merchants_10m", IntegerType(), True),
        StructField("distinct_devices_10m", IntegerType(), True),
        StructField("seconds_since_prev_tx", DoubleType(), True),
    ]
    return StructType(fields)


def _with_reasons(scored: pd.DataFrame, scorer: FraudScorer, prepared: pd.DataFrame) -> pd.DataFrame:
    """Ajoute les raisons explicables pour les alertes (JSON sérialisé)."""
    reasons: list[str] = []
    for position, is_alert in enumerate(scored["is_alert"].tolist()):
        if not is_alert:
            reasons.append("[]")
            continue
        row = prepared.iloc[position][scorer.feature_columns]
        reasons.append(json.dumps(explain_row(scorer.model, row), ensure_ascii=False))
    result = scored.copy()
    result["reasons"] = reasons
    return result


def score_pandas_batch(pdf: pd.DataFrame, scorer: FraudScorer, include_reasons: bool = True) -> pd.DataFrame:
    """Score un lot pandas ; fonction réutilisable hors Spark (tests, demo)."""
    from .features import prepare_features

    if pdf.empty:
        return pd.DataFrame(columns=OUTPUT_COLUMNS + ["reasons"])
    prepared = prepare_features(pdf)
    scored = scorer.score_dataframe(pdf)
    if include_reasons:
        scored = _with_reasons(scored, scorer, prepared)
    return scored


# ---------------------------------------------------------------------------
# Intégration Spark : mapInPandas (scoring distribué par partition)
# ---------------------------------------------------------------------------
def make_map_in_pandas(scorer: FraudScorer) -> Callable[[Iterable[Iterator[pd.DataFrame]]], Iterator[pd.DataFrame]]:
    """Fonction à passer à `DataFrame.mapInPandas` pour scorer un flux/batch."""

    def _score_partition(iterator: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        for pdf in iterator:
            yield score_pandas_batch(pdf, scorer)

    return _score_partition


def add_scores_spark(df, scorer: FraudScorer):
    """Retourne un DataFrame Spark contenant les colonnes scorées."""
    from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField(C.TRANSACTION_ID, StringType(), True),
            StructField(C.EVENT_TIME, StringType(), True),
            StructField(C.CUSTOMER_ID, StringType(), True),
            StructField(C.MERCHANT_ID, StringType(), True),
            StructField(C.DEVICE_ID, StringType(), True),
            StructField("fraud_score", DoubleType(), True),
            StructField("threshold", DoubleType(), True),
            StructField("is_alert", BooleanType(), True),
            StructField("risk_level", StringType(), True),
            StructField("model_version", StringType(), True),
            StructField("feature_version", StringType(), True),
            StructField("reasons", StringType(), True),
        ]
    )
    return df.mapInPandas(make_map_in_pandas(scorer), schema=schema)


# ---------------------------------------------------------------------------
# Écriture des sorties
# ---------------------------------------------------------------------------
def _write_kafka(spark, pdf: pd.DataFrame, bootstrap_servers: str, topic: str) -> None:
    if pdf.empty:
        return
    rows = pdf[OUTPUT_COLUMNS + (["reasons"] if "reasons" in pdf.columns else [])].copy()
    rows["value"] = rows.apply(lambda row: json.dumps(row.to_dict(), default=str, ensure_ascii=False), axis=1)
    kafka_df = spark.createDataFrame(rows[["value"]].astype({"value": str}))
    (
        kafka_df.write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", topic)
        .save()
    )


def make_foreach_batch_writer(
    scorer: FraudScorer,
    *,
    output_mode: str = "kafka",
    bootstrap_servers: str = "localhost:9092",
    output_topic: str = "transactions-scored",
    alerts_topic: str = "fraud-alerts",
) -> Callable[[Any, int], None]:
    """Fabrique le writer `foreachBatch` (Kafka ou console)."""

    def _writer(batch_df, batch_id: int) -> None:  # pragma: no cover - dépend de Spark/Kafka
        pdf = batch_df.toPandas()
        if pdf.empty:
            return
        scored = score_pandas_batch(pdf, scorer)
        if output_mode == "console":
            print(f"--- batch {batch_id} ---")
            print(scored[OUTPUT_COLUMNS + ["reasons"]].to_string(index=False))
            return
        spark = batch_df.sparkSession
        _write_kafka(spark, scored, bootstrap_servers, output_topic)
        alerts = scored[scored["is_alert"]]
        _write_kafka(spark, alerts, bootstrap_servers, alerts_topic)

    return _writer


def run_streaming(
    *,
    artifact_path: str | Path | None = None,
    threshold: float | None = None,
    bootstrap_servers: str = "localhost:9092",
    input_topic: str = "transactions-features",
    output_topic: str = "transactions-scored",
    alerts_topic: str = "fraud-alerts",
    checkpoint_dir: str = "/tmp/fraud-scoring-checkpoint",
    output_mode: str = "kafka",
    trigger_seconds: int | None = 5,
    await_termination: bool = True,
):  # pragma: no cover - nécessite un cluster Spark/Kafka
    """Lance le job Spark Structured Streaming de scoring (mode démonstration)."""
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, from_json

    spark = SparkSession.builder.appName("Task3-FraudScoringStreaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    scorer = load_scorer(artifact_path, threshold=threshold)
    schema = build_spark_schema()

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", input_topic)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw.select(from_json(col("value").cast("string"), schema).alias("event"))
        .select("event.*")
        .withColumn("amount", col("amount").cast("double"))
    )

    writer = make_foreach_batch_writer(
        scorer,
        output_mode=output_mode,
        bootstrap_servers=bootstrap_servers,
        output_topic=output_topic,
        alerts_topic=alerts_topic,
    )
    query = (
        parsed.writeStream.foreachBatch(writer)
        .option("checkpointLocation", checkpoint_dir)
        .outputMode("append")
    )
    if trigger_seconds:
        query = query.trigger(processingTime=f"{trigger_seconds} seconds")
    query = query.start()
    if await_termination:
        query.awaitTermination()
    return query


if __name__ == "__main__":  # pragma: no cover
    run_streaming()
