"""Cree profilage.md a partir de transactions.jsonl."""
import json
from collections import Counter
from statistics import median

with open("transactions.jsonl", encoding="utf-8") as f:
    tx = [json.loads(l) for l in f]

r = ["# Rapport de profilage (generateur provisoire)", "",
     f"- Transactions : {len(tx)}",
     f"- Periode : {min(t['event_time'] for t in tx)} a {max(t['event_time'] for t in tx)}",
     f"- Clients : {len({t['customer_id'] for t in tx})}",
     f"- Commercants : {len({t['merchant_id'] for t in tx})}",
     f"- Appareils : {len({t['device_id'] for t in tx})}",
     f"- Identifiants en double : {len(tx) - len({t['transaction_id'] for t in tx})}",
     f"- Valeurs vides : {sum(v in (None, '') for t in tx for v in t.values())}",
     "", "## Montants (MAD)", "", "| Groupe | Nombre | Min | Mediane | Max |", "|---|---|---|---|---|"]
for nom, label in (("Normales", 0), ("Frauduleuses", 1)):
    m = [t["amount"] for t in tx if t["is_fraud"] == label]
    r.append(f"| {nom} | {len(m)} | {min(m)} | {median(m):.2f} | {max(m)} |")
r += ["", "## Canaux", ""] + [f"- {c} : {n}" for c, n in Counter(t["channel"] for t in tx).items()]
with open("profilage.md", "w", encoding="utf-8") as f:
    f.write("\n".join(r) + "\n")
print("\n".join(r))
