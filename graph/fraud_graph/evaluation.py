"""Offline evaluation only. Join ground truth to decisions after scoring."""

from collections import defaultdict
from datetime import datetime, timezone
from itertools import groupby


def _ratio(numerator, denominator):
    return numerator / denominator if denominator else None


def _by_id(records, source):
    result = {}
    for row in records:
        if not isinstance(row, dict):
            raise ValueError(f"{source}: enregistrement invalide")
        key = row.get("transaction_id")
        if not isinstance(key, str) or not key.strip() or key in result:
            raise ValueError(f"{source}: transaction_id absent, invalide ou en double ({key!r})")
        result[key] = row
    return result


def _validate(row, label):
    key = row["transaction_id"]
    for field in ("customer_id", "model_version"):
        value = row.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{key}: {field} invalide")
    try:
        timestamp = datetime.fromisoformat(row.get("event_time"))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{key}: event_time invalide") from exc
    if timestamp.tzinfo is None:
        raise ValueError(f"{key}: fuseau de event_time absent")
    truth = label.get("is_fraud")
    if not isinstance(truth, int) or truth not in (0, 1):
        raise ValueError(f"{key}: is_fraud doit être un booléen ou un entier 0/1")
    for record, field in ((label, "injected_group"), (row, "group_id")):
        value = record.get(field)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise ValueError(f"{key}: {field} invalide")
    if label.get("injected_group") and not truth:
        raise ValueError(f"{key}: motif de fraude associé à un paiement légitime")
    for field in ("fraud_score", "graph_risk", "combined_score", "threshold"):
        value = row.get(field)
        if type(value) not in (float, int) or not 0 <= value <= 1:
            raise ValueError(f"{key}: {field} invalide")
    if row.get("alert") is not (row["combined_score"] >= row["threshold"]):
        raise ValueError(f"{key}: alerte incohérente avec le score et le seuil")
    return timestamp.astimezone(timezone.utc)


def _classification(pairs, field):
    # A threshold includes the entire tie block. Input order must not affect AP.
    tp = fp = seen = hits = 0
    area = 0.0
    ranked = sorted(pairs, key=lambda p: p[0][field], reverse=True)
    for score, block in groupby(ranked, key=lambda p: p[0][field]):
        block_hits = 0
        for row, label in block:
            truth = label["is_fraud"]
            seen += 1
            block_hits += truth
            if score >= row["threshold"]:
                tp += truth
                fp += 1 - truth
        hits += block_hits
        area += block_hits * hits / seen
    fn = hits - tp
    tn = seen - hits - fp
    return {
        "tp": tp, "fp": fp, "tn": tn, "fn": fn,
        "precision": _ratio(tp, tp + fp),
        "recall": _ratio(tp, hits),
        "f1": _ratio(2 * tp, 2 * tp + fp + fn),
        "fpr": _ratio(fp, fp + tn),
        "average_precision": _ratio(area, hits),
    }


def _groups(pairs, positives):
    # Count only rows flagged at the time of scoring, never backfill early rows.
    annotated = any("injected_group" in label for _, label in pairs)
    injected = defaultdict(list)
    flagged = defaultdict(list)
    for row, label in pairs:
        if label.get("injected_group"):
            injected[label["injected_group"]].append(row)
        if row.get("group_id") is not None:
            flagged[row["group_id"]].append((row, label))
    recovered = set()
    details = []
    for group_id, members in sorted(flagged.items()):
        frauds = sum(label["is_fraud"] for _, label in members)
        matches = {label["injected_group"] for _, label in members if label.get("injected_group")}
        recovered.update(matches)
        details.append({
            "group_id": group_id,
            "customers": len({row["customer_id"] for row, _ in members}),
            "transactions": len(members),
            "frauds": frauds,
            "purity": frauds / len(members),
            "confirmed": bool(matches) if annotated else bool(frauds),
            "matches": sorted(matches),
        })
    confirmed = sum(d["confirmed"] for d in details)
    injected_count = sum(len(members) for members in injected.values())
    flagged_count = sum(bool(row.get("group_id")) for members in injected.values() for row in members)
    return {
        "detected": len(details),
        "confirmed": confirmed,
        "false_positives": len(details) - confirmed,
        "precision": _ratio(confirmed, len(details)),
        "injected": len(injected) if annotated else None,
        "recovered": len(recovered) if annotated else None,
        "coverage": _ratio(len(recovered), len(injected)),
        "injected_transactions": injected_count if annotated else None,
        "flagged_injected": flagged_count if annotated else None,
        "injected_transaction_coverage": _ratio(flagged_count, injected_count),
        "fraud_coverage": _ratio(sum(d["frauds"] for d in details), positives),
        "motifs": [
            {
                "injected_group": motif,
                "transactions": len(members),
                "flagged": sum(bool(r.get("group_id")) for r in members),
                "model_alerts": sum(r["fraud_score"] >= r["threshold"] for r in members),
                "enriched_alerts": sum(r["alert"] for r in members),
            }
            for motif, members in sorted(injected.items())
        ],
        "details": details,
    }


def evaluate(rows: list[dict], labels: list[dict]) -> dict:
    """Compare model and enriched scores on the exact same labeled transactions."""
    scores, truth = _by_id(rows, "scores"), _by_id(labels, "labels")
    if not scores or scores.keys() != truth.keys():
        raise ValueError(
            "Lots vides ou non alignés. "
            f"{len(scores.keys() - truth.keys())} sans label, "
            f"{len(truth.keys() - scores.keys())} sans score"
        )
    times = {key: _validate(row, truth[key]) for key, row in scores.items()}
    # Reports must be reproducible even if Parquet partitions are read in a different order.
    pairs = [(scores[k], truth[k]) for k in sorted(scores, key=lambda k: (times[k], k))]
    examples = {"rescued": [], "added_false_positives": [], "missed": []}
    for row, label in pairs:
        old_alert = row["fraud_score"] >= row["threshold"]
        if not old_alert and row["alert"]:
            kind = "rescued" if label["is_fraud"] else "added_false_positives"
        elif label["is_fraud"] and not row["alert"]:
            kind = "missed"
        else:
            continue
        if len(examples[kind]) < 3:
            examples[kind].append({key: row.get(key) for key in (
                "transaction_id", "group_id", "fraud_score", "graph_risk", "combined_score",
            )})
    thresholds = {row["threshold"] for row in rows}
    positives = sum(label["is_fraud"] for label in labels)
    return {
        "n": len(rows), "positives": positives,
        "start": min(times.values()).isoformat(), "end": max(times.values()).isoformat(),
        "threshold": thresholds.pop() if len(thresholds) == 1 else None,
        "model_versions": sorted({row["model_version"] for row in rows}),
        "model": _classification(pairs, "fraud_score"),
        "enriched": _classification(pairs, "combined_score"),
        "groups": _groups(pairs, positives),
        "examples": examples,
    }


def _pct(value):
    return "n.d." if value is None else f"{value:.2%}".replace(".", ",").replace("%", " %")


def _code(value):
    text = " ".join(str(value).split()).replace("|", "&#124;").replace("`", "ʼ")
    return f"`{text}`"


def render_report(metrics: dict) -> str:
    """Return the reproducible French Markdown report."""
    m, e, g = metrics["model"], metrics["enriched"], metrics["groups"]
    threshold = metrics["threshold"]
    rule = f"≥ {_pct(threshold)}" if threshold is not None else "≥ seuil de chaque opération"
    lines = [
        "# Fraude collective · Rapport comparatif", "",
        f"Du {metrics['start']} au {metrics['end']}, **{metrics['n']} paiements** "
        f"dont **{metrics['positives']} fraudes**. Les deux méthodes déclenchent une alerte "
        f"pour tout score {rule}.",
        "Version du modèle " + ", ".join(map(_code, metrics["model_versions"])) + ".", "",
    ]
    if any(v.startswith("demo-") for v in metrics["model_versions"]):
        lines += [
            "Cette expérience contrôlée utilise un modèle de démonstration sur données synthétiques. "
            "Il faudra répéter la comparaison sur les scores du membre 3.", "",
        ]
    lines += [
        "## Alertes par transaction", "",
        f"Le graphe fait passer le rappel de **{_pct(m['recall'])}** à **{_pct(e['recall'])}**. "
        f"Le nombre de faux positifs passe de **{m['fp']}** à **{e['fp']}**.", "",
        "| Méthode | VP | FP | VN | FN | Précision | Rappel | F1 | Taux de FP | AP |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for title, result in (("Modèle seul", m), ("Modèle + graphe", e)):
        counts = [str(result[k]) for k in ("tp", "fp", "tn", "fn")]
        rates = [_pct(result[k]) for k in ("precision", "recall", "f1", "fpr", "average_precision")]
        lines.append("| " + " | ".join([title, *counts, *rates]) + " |")
    lines += [
        "", "AP mesure la précision moyenne sur la courbe précision-rappel, en regroupant les scores "
        "ex æquo. La mention « n.d. » indique un dénominateur nul.", "",
        "## Groupes signalés", "",
        f"**{g['confirmed']} sur {g['detected']}** groupes confirmés "
        f"(précision {_pct(g['precision'])}, {g['false_positives']} faux positifs). "
        f"Ces signalements couvrent **{_pct(g['fraud_coverage'])}** des paiements frauduleux.", "",
    ]
    if g["injected"] is not None:
        lines += [
            f"**{g['recovered']} sur {g['injected']}** motifs injectés retrouvés "
            f"(couverture {_pct(g['coverage'])}). Un paiement commun suffit à confirmer un "
            "groupe et à retrouver un motif. Cette mesure autorise une détection partielle. "
            "Une fraude isolée ne confirme aucun motif collectif.", "",
        ]
        if g["injected_transactions"]:
            lines += [
                f"Le graphe signale **{g['flagged_injected']} des {g['injected_transactions']} "
                f"paiements** de ces motifs ({_pct(g['injected_transaction_coverage'])}).", "",
            ]
    else:
        lines += ["Aucun identifiant de motif fourni. Une fraude suffit à confirmer un groupe. "
                  "La couverture des motifs reste inconnue.", ""]
    lines += [
        "Les groupes incluent les signalements sous le seuil d’alerte. Chaque ligne compte "
        "uniquement les paiements déjà signalés lors de leur traitement. Les premiers paiements "
        "d’une étoile peuvent ainsi échapper à la détection.", "",
    ]
    if g["details"]:
        lines += [
            "| Groupe | Clients signalés | Paiements | Fraudes | Part de fraude | Motifs |",
            "|---|---:|---:|---:|---:|---|",
        ]
        for d in g["details"]:
            matches = ", ".join(map(_code, d["matches"])) or "—"
            lines.append(f"| {_code(d['group_id'])} | {d['customers']} | {d['transactions']} "
                         f"| {d['frauds']} | {_pct(d['purity'])} | {matches} |")
        lines.append("")
    if g["motifs"]:
        lines += [
            "## Détail des injections", "",
            "| Motif | Fraudes | Signalées par le graphe | Alertes du modèle | Alertes après enrichissement |",
            "|---|---:|---:|---:|---:|",
        ]
        for d in g["motifs"]:
            lines.append(f"| {_code(d['injected_group'])} | {d['transactions']} | {d['flagged']} "
                         f"| {d['model_alerts']} | {d['enriched_alerts']} |")
        lines.append("")
    if any(metrics["examples"].values()):
        lines += [
            "## Exemples à examiner", "",
            "| Cas | Transaction | Groupe | Modèle | Graphe | Score combiné |",
            "|---|---|---|---:|---:|---:|",
        ]
        for kind, title in (("rescued", "Fraude récupérée"), ("added_false_positives", "Fausse alerte ajoutée"),
                            ("missed", "Fraude manquée")):
            for row in metrics["examples"][kind]:
                group = _code(row["group_id"]) if row["group_id"] else "—"
                lines.append(f"| {title} | {_code(row['transaction_id'])} | {group} "
                             f"| {_pct(row['fraud_score'])} | {_pct(row['graph_risk'])} "
                             f"| {_pct(row['combined_score'])} |")
    return "\n".join(lines).rstrip() + "\n"
