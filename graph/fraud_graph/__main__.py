"""Run with python -m fraud_graph from graph/."""

import argparse
import json
from pathlib import Path

from .pipeline import read_rows, report, run, write_rows
from .rules import Rules


def main():
    parser = argparse.ArgumentParser(description="Membre 5 · Graphe des paiements")
    commands = parser.add_subparsers(dest="command", required=True)
    demo = commands.add_parser("demo", help="Générer, scorer et évaluer les motifs contrôlés")
    batch = commands.add_parser("run", help="Joindre les paiements préparés aux scores du modèle")
    batch.add_argument("--transactions", required=True, help="Parquet ou JSONL")
    batch.add_argument("--scores", required=True, help="Parquet ou JSONL")
    batch.add_argument("--kafka", help="Serveurs bootstrap pour publier dans fraud-alerts")
    for cmd in (batch, demo):
        cmd.add_argument("--minutes", default=60, type=int)
        cmd.add_argument("--device-min", default=3, type=int)
        cmd.add_argument("--merchant-min", default=5, type=int)
        cmd.add_argument("--threshold", default=0.65, type=float)
    offline = commands.add_parser("evaluate", help="Évaluer les décisions déjà calculées")
    offline.add_argument("--enriched", required=True)
    offline.add_argument("--labels", required=True)
    for cmd in (demo, batch, offline):
        cmd.add_argument("--out", type=Path)
    args = parser.parse_args()
    out = args.out or Path("run") / args.command
    if args.command == "evaluate":
        report(list(read_rows(args.enriched)), list(read_rows(args.labels)), out)
        print(out / "report.md")
        return
    rules = Rules(args.minutes, args.device_min, args.merchant_min, args.threshold)
    if args.command == "demo":
        from .scenario import generate

        payments, scores, labels = generate()
        out.mkdir(parents=True, exist_ok=True)
        write_rows(out / "curated.jsonl", payments)
        write_rows(out / "scores.jsonl", scores)
        write_rows(out / "labels.jsonl", labels)
        rows, summary = run(payments, scores, out, rules)
        report(rows, labels, out)
    else:
        _, summary = run(read_rows(args.transactions), read_rows(args.scores), out, rules, args.kafka)
    print(json.dumps(summary, indent=2))
    print(out / "dashboard.html")


if __name__ == "__main__":
    main()
