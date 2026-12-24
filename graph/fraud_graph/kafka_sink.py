"""Publish the graph alert outbox, keyed by customer, to the team Kafka topic."""

import json


def publish(alerts: list[dict], bootstrap_servers: str, topic: str = "fraud-alerts") -> int:
    """Wait for all acknowledgements. Consumers deduplicate replays by alert_id."""
    if not alerts:
        return 0

    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        enable_idempotence=True,
        allow_auto_create_topics=False,
    )
    pending = []
    try:
        for alert in alerts:
            headers = [(name, alert[name].encode("utf-8"))
                       for name in ("schema_version", "alert_id", "transaction_id")]
            pending.append(producer.send(
                topic,
                key=alert["customer_id"].encode("utf-8"),
                value=json.dumps(alert, ensure_ascii=False, allow_nan=False).encode("utf-8"),
                headers=headers,
            ))
        for receipt in pending:
            receipt.get(timeout=125)
        return len(pending)
    finally:
        producer.close(timeout=10)
