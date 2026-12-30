"""Tests du scoring par lot utilisé par l'intégration Spark Streaming."""

import json

from task3 import config as C
from task3.data import make_dataset
from task3.score import load_scorer
from task3.streaming import (
    INPUT_COLUMNS,
    OUTPUT_COLUMNS,
    build_spark_schema,
    make_foreach_batch_writer,
    score_pandas_batch,
)


def test_spark_schema_covers_input_contract():
    schema = build_spark_schema()
    names = set(schema.fieldNames())
    assert set(INPUT_COLUMNS) <= names
    # Le label ne fait pas partie du flux d'inférence.
    assert C.LABEL_COLUMN not in names


def test_score_pandas_batch_outputs_contract(trained_artifact_dir):
    scorer = load_scorer(trained_artifact_dir / C.MODEL_ARTIFACT_FILENAME)
    dataset = make_dataset(n_rows=40, fraud_rate=0.2, seed=9)
    scored = score_pandas_batch(dataset, scorer)
    assert len(scored) == len(dataset)
    assert set(OUTPUT_COLUMNS + ["reasons"]) <= set(scored.columns)
    assert scored["fraud_score"].between(0.0, 1.0).all()
    for _, row in scored.iterrows():
        reasons = json.loads(row["reasons"])
        assert isinstance(reasons, list)
        if not row["is_alert"]:
            assert reasons == []


def test_foreach_batch_writer_console(trained_artifact_dir, capsys):
    scorer = load_scorer(trained_artifact_dir / C.MODEL_ARTIFACT_FILENAME)
    dataset = make_dataset(n_rows=10, fraud_rate=0.2, seed=9)

    class FakeBatch:
        def toPandas(self):
            return dataset

    writer = make_foreach_batch_writer(scorer, output_mode="console")
    writer(FakeBatch(), batch_id=7)
    output = capsys.readouterr().out
    assert "batch 7" in output
    assert "fraud_score" in output
    assert "model_version" in output
