"""Публикация заказов для стенда с включённой Kafka."""

import atexit
import json
from datetime import datetime, timezone
from os import environ
from time import monotonic

from confluent_kafka import KafkaException, Producer
from prometheus_client import Counter, Gauge

from telemetry import registry


class PublishError(RuntimeError):
    pass


class OrderPublisher:
    def __init__(self):
        self.topic = environ.get("KAFKA_TOPIC", "orders")
        self.client = Producer({
            "bootstrap.servers": environ["KAFKA_BOOTSTRAP_SERVERS"],
            "client.id": environ.get("KAFKA_CLIENT_ID", "techshop-api"),
            "acks": "all",
            "enable.idempotence": True,
            "message.send.max.retries": 3,
            "request.timeout.ms": 3000,
            "message.timeout.ms": 5000,
            "topic.metadata.refresh.interval.ms": 5000,
            "partitioner": "murmur2_random",
        })
        atexit.register(self.client.flush, 2)

        attempts = Counter(
            "techshop_kafka_publish", "Результаты публикации заказов в Kafka.", ("result",), registry=registry,
        )
        self.successes = attempts.labels("success")
        self.errors = attempts.labels("error")
        availability = Gauge("techshop_kafka_reachable", "API получило метаданные от Kafka.", registry=registry)
        availability.set_function(self._broker_reachable)

    def _broker_reachable(self):
        try:
            return int(bool(self.client.list_topics(timeout=1.5).brokers))
        except KafkaException:
            return 0

    def publish(self, order):
        event = {
            "event_type": "order.created",
            "order_id": order["order_id"],
            "product_id": order["product_id"],
            "quantity": order["quantity"],
            "created_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        }
        delivery = []

        def delivered(error, message):
            delivery.append((error, message))

        try:
            self.client.produce(
                self.topic, key=event["order_id"].encode(), value=json.dumps(event).encode(), on_delivery=delivered,
            )
        except (BufferError, KafkaException) as error:
            self.errors.inc()
            raise PublishError(str(error)) from error

        deadline = monotonic() + 6
        while not delivery and monotonic() < deadline:
            self.client.poll(0.1)

        if not delivery:
            self.errors.inc()
            raise PublishError("Истекло время ожидания подтверждения Kafka")

        error, message = delivery[0]
        if error is not None:
            self.errors.inc()
            raise PublishError(str(error))

        self.successes.inc()
        return {"topic": message.topic(), "partition": message.partition(), "offset": message.offset()}
