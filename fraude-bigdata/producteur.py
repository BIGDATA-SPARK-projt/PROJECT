"""Envoie les transactions de transactions.jsonl vers Kafka."""
import json

from kafka import KafkaProducer

producteur = KafkaProducer(
    bootstrap_servers="kafka:19092",
    acks="all",
    key_serializer=str.encode,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

envois = []
with open("transactions.jsonl", encoding="utf-8") as f:
    for ligne in f:
        tx = json.loads(ligne)
        tx.pop("is_fraud", None)  # le label ne doit pas arriver au scoring
        tx["schema_version"] = "1.0"
        envois.append(producteur.send("transactions-raw", key=tx["customer_id"], value=tx))

producteur.flush()
for envoi in envois:
    envoi.get(timeout=30)  # signale une erreur si un message n'est pas arrive
print(f"{len(envois)} transactions envoyees dans transactions-raw")
