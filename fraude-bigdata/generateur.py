"""Generateur PROVISOIRE de transactions (a remplacer par le generateur officiel)."""
import json
import random
from datetime import datetime, timedelta, timezone

random.seed(42)  # memes donnees a chaque lancement
DEBUT = datetime(2026, 12, 1, tzinfo=timezone.utc)
transactions = []


def ajouter(date, client, montant, appareil, marchand=None, fraude=0):
    transactions.append({
        "event_time": date.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "customer_id": f"C{client:04d}",
        "merchant_id": marchand or f"M{random.randint(1, 100):03d}",
        "device_id": appareil,
        "amount": round(montant, 2),
        "currency": "MAD",
        "country": "MA",
        "channel": random.choice(["web", "mobile", "pos"]),
        "is_fraud": fraude,
    })


def date_au_hasard():
    return DEBUT + timedelta(seconds=random.randint(0, 7 * 24 * 3600))


# 1) Transactions normales
for _ in range(5000):
    c = random.randint(1, 500)
    ajouter(date_au_hasard(), c, random.uniform(20, 800), f"D{c:04d}")

# 2) Fraude : beaucoup de paiements en quelques minutes
for _ in range(10):
    c, t = random.randint(1, 500), date_au_hasard()
    for i in range(8):
        ajouter(t + timedelta(seconds=30 * i), c, random.uniform(100, 900), f"D{c:04d}", fraude=1)

# 3) Fraude : montant anormalement eleve
for _ in range(40):
    c = random.randint(1, 500)
    ajouter(date_au_hasard(), c, random.uniform(8000, 30000), f"D{c:04d}", fraude=1)

# 4) Fraude : un meme appareil utilise par plusieurs clients
for g in range(5):
    t = date_au_hasard()
    for i, c in enumerate(random.sample(range(1, 501), 6)):
        ajouter(t + timedelta(minutes=i), c, random.uniform(500, 2000),
                f"DX{g}", marchand="M999", fraude=1)

transactions.sort(key=lambda x: x["event_time"])
with open("transactions.jsonl", "w", encoding="utf-8") as f:
    for n, tx in enumerate(transactions, 1):
        f.write(json.dumps({"transaction_id": f"T{n:06d}", **tx}) + "\n")

fraudes = sum(x["is_fraud"] for x in transactions)
print(f"{len(transactions)} transactions, dont {fraudes} fraudes")
