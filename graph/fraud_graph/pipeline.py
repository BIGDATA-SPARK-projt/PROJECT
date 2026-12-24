"""Batch boundary between the curated zone, ML scores, Neo4j and alerts."""

import json
import os
from dataclasses import asdict
from pathlib import Path
from time import perf_counter

from .contracts import prepare
from .dashboard import render_dashboard
from .graph import analyze, connect
from .rules import Rules, enrich


def read_rows(path: str):
    """A JSONL file or Spark Parquet file/tree, including event_date partitions."""
    if path.lower().endswith((".jsonl", ".ndjson")):
        with Path(path).open(encoding="utf-8-sig") as file:
            for line in file:
                if line.strip():
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError:
                        yield None  # prepare() records the failed row without its payload
    else:
        import pyarrow.dataset as ds

        dataset = ds.dataset(path, format="parquet", ignore_prefixes=[".", "_"])
        for batch in dataset.to_batches():
            yield from batch.to_pylist()


def write_rows(path, rows):
    with path.open("w", encoding="utf-8", newline="\n") as file:
        for row in rows:
            file.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")


def write_json(path, value):
    text = json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2)
    path.write_text(text + "\n", encoding="utf-8", newline="\n")


def run(transactions, scores, out: Path, rules: Rules, kafka=None):
    out.mkdir(parents=True, exist_ok=True)
    # A previous success must never be mistaken for the result of an interrupted replay.
    manifest = out / "summary.json"
    write_json(manifest, {"status": "incomplete"})
    start = perf_counter()
    payments, models, duplicates, errors = prepare(transactions, scores)
    write_rows(out / "invalid.jsonl", errors)
    if errors:
        raise ValueError(f"Lot refusé avant écriture du graphe. Voir {out / 'invalid.jsonl'}")
    with connect() as driver, driver.session(database=os.getenv("NEO4J_DATABASE", "neo4j")) as session:
        snapshot, counts = analyze(session, payments, rules.lookback_minutes)

    rows = [enrich(tx, models[tx["transaction_id"]], counts[tx["transaction_id"]], rules)
            for tx in payments]
    elapsed = perf_counter() - start
    alerts = [r for r in rows if r["alert"]]
    write_rows(out / "enriched.jsonl", rows)
    write_rows(out / "alerts.jsonl", alerts)
    (out / "dashboard.html").write_text(render_dashboard(rows), encoding="utf-8", newline="\n")
    summary = {
        "status": "complete", "snapshot": snapshot, "rules": asdict(rules), "transactions": len(rows),
        "duplicates": duplicates, "alerts": len(alerts),
        "groups": len({r["group_id"] for r in rows if r["group_id"]}),
        "seconds_to_score": round(elapsed, 4), "transactions_per_second": round(len(rows) / elapsed, 2),
    }
    if kafka:
        from .kafka_sink import publish

        summary["sent"] = publish(alerts, kafka)
    write_json(manifest, summary)
    return rows, summary


def report(rows, labels, out: Path):
    from .evaluation import evaluate, render_report

    metrics = evaluate(rows, labels)
    out.mkdir(parents=True, exist_ok=True)
    write_json(out / "metrics.json", metrics)
    (out / "report.md").write_text(render_report(metrics), encoding="utf-8", newline="\n")
    return metrics
