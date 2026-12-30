"""Rejoue transactions.jsonl dans Kafka, au debit choisi (messages par seconde)."""
import json
import sys
import time

from kafka import KafkaProducer

from producteur_qualite import verifier

debit = float(sys.argv[1]) if len(sys.argv) > 1 else 500
producteur = KafkaProducer(bootstrap_servers="kafka:19092", acks="all",
                           value_serializer=lambda v: json.dumps(v).encode("utf-8"))
deja_vus, envois, debut = set(), [], time.time()
with open("transactions.jsonl", encoding="utf-8") as f:
    for ligne in f:
        tx = json.loads(ligne)
        tx.pop("is_fraud", None)
        tx["schema_version"] = "1.0"
        if verifier(tx, deja_vus) is None:
            deja_vus.add(tx["transaction_id"])
            envois.append(producteur.send("transactions-raw", key=tx["customer_id"].encode(), value=tx))
            time.sleep(max(0, debut + len(envois) / debit - time.time()))
producteur.flush()
for envoi in envois:
    envoi.get(timeout=30)
print(f"{len(envois)} transactions rejouees en {time.time() - debut:.1f} s")
