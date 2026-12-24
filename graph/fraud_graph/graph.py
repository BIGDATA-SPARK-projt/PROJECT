"""One immutable, replayable graph per normalized transaction snapshot."""

import hashlib
import json
import os

from neo4j import GraphDatabase


LOAD = """
UNWIND $rows AS r
MERGE (c:FGCustomer {snapshot: $snapshot, id: r.customer_id})
MERGE (d:FGDevice {snapshot: $snapshot, id: r.device_id})
MERGE (m:FGMerchant {snapshot: $snapshot, id: r.merchant_id})
MERGE (p:FGPayment {snapshot: $snapshot, id: r.transaction_id})
ON CREATE SET p.at = datetime(r.event_time), p.amount = r.amount,
              p.currency = r.currency, p.channel = r.channel, p.country = r.country,
              p.source = r.source_topic, p.partition = r.source_partition, p.offset = r.source_offset
MERGE (c)-[a:PAID]->(p)
ON CREATE SET a.at = p.at, a.amount = p.amount, a.currency = p.currency
MERGE (p)-[b:USING]->(d)
ON CREATE SET b.at = p.at
MERGE (p)-[e:AT_MERCHANT]->(m)
ON CREATE SET e.at = p.at
"""

# Separate subqueries avoid multiplying device histories by merchant histories.
# Distinct other customers + the current customer gives the degree at score time.
DEGREES = """
UNWIND $ids AS tid
MATCH (c:FGCustomer)-[:PAID]->(p:FGPayment {snapshot: $snapshot, id: tid})
MATCH (d:FGDevice)<-[:USING]-(p)-[:AT_MERCHANT]->(m:FGMerchant)
WITH c, p, d, m, p.at - duration({minutes: $minutes}) AS startTime
CALL (c, p, d, m, startTime) {
    MATCH (other:FGCustomer)-[:PAID]->(prev:FGPayment)-[u:USING]->(d)
    WHERE startTime <= u.at AND u.at < p.at AND other <> c
    RETURN 1 + count(DISTINCT other) AS device_customers,
           1 + count(DISTINCT CASE WHEN (prev)-[:AT_MERCHANT]->(m)
                                   THEN other END) AS pair_customers
}
CALL (c, p, m, startTime) {
    MATCH (other:FGCustomer)-[:PAID]->(:FGPayment)-[v:AT_MERCHANT]->(m)
    WHERE startTime <= v.at AND v.at < p.at AND other <> c
    RETURN 1 + count(DISTINCT other) AS merchant_customers
}
RETURN p.id AS transaction_id, device_customers, pair_customers, merchant_customers
"""


def connect():
    if not os.getenv("NEO4J_PASSWORD"):
        raise ValueError("Définir NEO4J_PASSWORD avant de lancer le pipeline")
    return GraphDatabase.driver(
        os.getenv("NEO4J_URI", "bolt://127.0.0.1:7687"),
        auth=(os.getenv("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"]),
    )


def _snapshot(rows):
    digest = hashlib.sha256()
    for row in rows:
        digest.update(json.dumps(row, sort_keys=True, allow_nan=False).encode() + b"\n")
    return digest.hexdigest()


def analyze(session, payments: list[dict], minutes: int, batch_size: int = 500):
    """Compute degrees in Neo4j. Only validated payment fields reach the database."""
    rows = sorted(payments, key=lambda r: (r["event_time"], r["transaction_id"]))
    snapshot = _snapshot(rows)
    for kind in ("Customer", "Merchant", "Device", "Payment"):
        session.run(
            f"CREATE CONSTRAINT fg_{kind} IF NOT EXISTS FOR (n:FG{kind}) "
            "REQUIRE (n.snapshot, n.id) IS UNIQUE"
        ).consume()
    for i in range(0, len(rows), batch_size):
        session.run(LOAD, rows=rows[i:i + batch_size], snapshot=snapshot).consume()

    counts = {}
    for i in range(0, len(rows), batch_size):
        ids = [r["transaction_id"] for r in rows[i:i + batch_size]]
        for record in session.run(DEGREES, ids=ids, snapshot=snapshot, minutes=minutes):
            row = record.data()
            tid = row.pop("transaction_id")
            if tid in counts:
                raise RuntimeError(f"Plusieurs chemins de paiement pour {tid}")
            counts[tid] = row
    if len(counts) != len(rows):
        raise RuntimeError("Certains paiements sont absents du graphe")
    return snapshot, counts
