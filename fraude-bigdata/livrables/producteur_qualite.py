"""Controle les transactions : valides -> transactions-raw, invalides -> transactions-invalid."""
import json
from datetime import datetime, timezone

TEXTES = ["transaction_id", "event_time", "customer_id", "merchant_id",
          "device_id", "currency", "country", "channel"]


def verifier(tx, deja_vus):
    """Retourne la raison du rejet, ou None si la transaction est valide."""
    for champ in TEXTES:
        if not isinstance(tx.get(champ), str) or not tx[champ].strip():
            return f"champ manquant ou incorrect : {champ}"
    montant = tx.get("amount")
    if type(montant) not in (int, float) or not 0 < montant <= 1_000_000:
        return "montant impossible"
    try:
        date = datetime.strptime(tx["event_time"], "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return "date impossible"
    if date.replace(tzinfo=timezone.utc) > datetime.now(timezone.utc):
        return "date dans le futur"
    if tx["transaction_id"] in deja_vus:
        return "doublon"
    return None


def main():
    from kafka import KafkaProducer

    with open("transactions.jsonl", encoding="utf-8") as f:
        transactions = [json.loads(ligne) for ligne in f]

    # 5 erreurs ajoutees expres pour tester le controle
    modele = transactions[0]
    transactions += [
        {**modele, "transaction_id": "TEST1", "amount": -50},
        {**modele, "transaction_id": "TEST2", "customer_id": ""},
        {**modele, "transaction_id": "TEST3", "event_time": "2026-02-30T10:00:00Z"},
        {**modele, "transaction_id": "TEST4", "amount": "abc"},
        modele,  # doublon
    ]

    producteur = KafkaProducer(
        bootstrap_servers="kafka:19092",
        acks="all",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    deja_vus, envois, valides, invalides = set(), [], 0, 0
    for tx in transactions:
        tx.pop("is_fraud", None)
        tx["schema_version"] = "1.0"
        raison = verifier(tx, deja_vus)
        if raison is None:
            deja_vus.add(tx["transaction_id"])
            envois.append(producteur.send("transactions-raw", key=tx["customer_id"].encode(), value=tx))
            valides += 1
        else:
            envois.append(producteur.send("transactions-invalid", value={"raison": raison, "transaction": tx}))
            invalides += 1
            print(f"REJET {tx['transaction_id']} : {raison}")

    producteur.flush()
    for envoi in envois:
        envoi.get(timeout=30)
    print(f"Valides : {valides} | Invalides : {invalides}")


if __name__ == "__main__":
    main()
