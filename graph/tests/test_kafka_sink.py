import json
import os
import sys
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from fraud_graph.kafka_sink import publish


class KafkaSinkTest(unittest.TestCase):
    def setUp(self):
        kafka = Mock()
        self.enterContext(patch.dict(sys.modules, kafka=kafka))
        self.factory = kafka.KafkaProducer
        self.producer = self.factory.return_value
        self.alert = {
            "schema_version": "1.0", "alert_id": "a1", "transaction_id": "t1",
            "customer_id": "c1", "reasons": ["Appareil partagé"],
        }

    def test_all_acknowledged_with_team_key_and_headers(self):
        receipts = [Mock(), Mock()]
        self.producer.send.side_effect = receipts
        alerts = [self.alert, dict(self.alert, alert_id="a2", transaction_id="t2")]
        self.assertEqual(publish(alerts, "localhost:9092"), 2)
        self.assertEqual(self.factory.call_args.kwargs["acks"], "all")
        self.assertTrue(self.factory.call_args.kwargs["enable_idempotence"])
        for receipt, call, alert in zip(receipts, self.producer.send.call_args_list, alerts, strict=True):
            receipt.get.assert_called_once()
            self.assertEqual(call.args, ("fraud-alerts",))
            self.assertEqual(call.kwargs["key"], b"c1")
            self.assertEqual(json.loads(call.kwargs["value"]), alert)
            self.assertIn("partagé".encode(), call.kwargs["value"])
            self.assertEqual(dict(call.kwargs["headers"]), {
                k: alert[k].encode() for k in ("schema_version", "alert_id", "transaction_id")
            })
        self.producer.close.assert_called_once()

    def test_failed_delivery_is_not_counted(self):
        self.producer.send.return_value.get.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            publish([self.alert], "localhost:9092", "test-alerts")
        self.assertEqual(self.producer.send.call_args.args, ("test-alerts",))
        self.producer.close.assert_called_once()

    def test_empty_does_not_connect(self):
        self.assertEqual(publish([], "localhost:9092"), 0)
        self.factory.assert_not_called()


@unittest.skipUnless(os.getenv("KAFKA_TEST_BOOTSTRAP_SERVERS"), "Dedicated test broker required")
class KafkaIntegrationTest(unittest.TestCase):
    def test_round_trip(self):
        from kafka import KafkaConsumer, TopicPartition

        servers = os.environ["KAFKA_TEST_BOOTSTRAP_SERVERS"]
        topic = "fraud-alerts-test"
        key = uuid4().hex
        alerts = [
            {"schema_version": "1.0", "customer_id": key, "alert_id": f"a-{key}-{i}",
             "transaction_id": f"t-{key}-{i}", "reasons": ["Appareil partagé"]}
            for i in range(3)
        ]
        consumer = KafkaConsumer(
            bootstrap_servers=servers, enable_auto_commit=False,
            allow_auto_create_topics=False, consumer_timeout_ms=5000,
        )
        try:
            partitions = consumer.partitions_for_topic(topic)
            self.assertTrue(partitions, f"Create {topic} before running the integration test")
            assigned = [TopicPartition(topic, n) for n in partitions]
            consumer.assign(assigned)
            for partition, offset in consumer.end_offsets(assigned).items():
                consumer.seek(partition, offset)
            self.assertEqual(publish(alerts, servers, topic), 3)
            messages = [record for record in consumer if record.key == key.encode()]
        finally:
            consumer.close()
        self.assertEqual([json.loads(record.value) for record in messages], alerts)
        for record, alert in zip(messages, alerts, strict=True):
            self.assertEqual(dict(record.headers), {
                k: alert[k].encode() for k in ("schema_version", "alert_id", "transaction_id")
            })
