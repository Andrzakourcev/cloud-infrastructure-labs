"""Читает заказы из Kafka и показывает результат сборки."""

import json
import logging
import signal
from collections import deque
from datetime import datetime, timezone
from os import environ
from threading import Event, Lock, Thread

from confluent_kafka import Consumer, KafkaException
from flask import Flask, Response, jsonify, render_template
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from werkzeug.serving import make_server


NAME = environ.get("WORKER_NAME", "picker-1")
TOPIC = environ.get("KAFKA_TOPIC", "orders")
GROUP = environ.get("KAFKA_CONSUMER_GROUP", "order-pickers")
DELAY = float(environ.get("WORKER_DELAY_SECONDS", "0.5"))

processed = Counter("techshop_kafka_process", "Результаты обработки сообщений сборщиком.", ["result"])
for result in ("success", "rejected", "error"):
    processed.labels(result)

events = deque(maxlen=50)
state_lock = Lock()
state = {"worker": NAME, "group": GROUP, "topic": TOPIC, "partitions": [], "processed": 0}
app = Flask(__name__)
logging.getLogger("werkzeug").setLevel(logging.WARNING)


def log(event, **details):
    record = {"time": datetime.now(timezone.utc).isoformat(timespec="seconds"), "worker": NAME, "event": event, **details}
    print(json.dumps(record, ensure_ascii=False))
    return record


def snapshot():
    with state_lock:
        return {**state, "events": list(events)}


@app.get("/")
def index():
    return render_template("index.html", **snapshot())


@app.get("/status.json")
def status():
    return jsonify(snapshot())


@app.get("/healthz")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), content_type=CONTENT_TYPE_LATEST)


def assigned(_, partitions):
    numbers = sorted(partition.partition for partition in partitions)
    with state_lock:
        state["partitions"] = numbers
    log("partitions_assigned", partitions=numbers)


def revoked(_, partitions):
    with state_lock:
        state["partitions"] = []
    log("partitions_revoked", partitions=sorted(partition.partition for partition in partitions))


def read_order(message):
    data = json.loads(message.value())
    if not isinstance(data, dict) or data.get("event_type") != "order.created":
        raise ValueError("Ожидалось событие order.created")
    if not all(isinstance(data.get(key), str) and data[key] for key in ("order_id", "product_id", "created_at")):
        raise ValueError("Не заполнены поля заказа")
    if type(data.get("quantity")) is not int or not 1 <= data["quantity"] <= 9:
        raise ValueError("Некорректное количество товара")
    return data["order_id"]


def process(consumer, message, stopped):
    details = {"topic": message.topic(), "partition": message.partition(), "offset": message.offset()}
    try:
        details["order_id"] = read_order(message)
    except (ValueError, TypeError) as error:
        outcome = "rejected"
        details["error"] = str(error)
    else:
        if stopped.wait(DELAY):
            return
        outcome = "success"

    try:
        positions = consumer.commit(message=message, asynchronous=False)
        for position in positions:
            if position.error:
                raise KafkaException(position.error)
    except KafkaException as error:
        processed.labels("error").inc()
        log("order_commit_error", error=str(error), **details)
        # Повторный запуск группы начнёт чтение с последнего подтверждённого offset.
        raise

    processed.labels(outcome).inc()
    record = log("order_processed" if outcome == "success" else "order_rejected", result=outcome, **details)
    with state_lock:
        state["processed"] += outcome == "success"
        events.appendleft(record)


def main():
    if not 0 <= DELAY <= 30:
        raise ValueError("WORKER_DELAY_SECONDS должен быть от 0 до 30")
    stopped = Event()

    def stop(*_):
        stopped.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer = Consumer({
        "bootstrap.servers": environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": GROUP,
        "client.id": NAME,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
        "session.timeout.ms": 10000,
        "socket.timeout.ms": 6000,
        "topic.metadata.refresh.interval.ms": 5000,
    })
    server = make_server("0.0.0.0", 8081, app, threaded=True)
    Thread(target=server.serve_forever, daemon=True).start()
    try:
        consumer.subscribe([TOPIC], on_assign=assigned, on_revoke=revoked, on_lost=revoked)
        while not stopped.is_set():
            message = consumer.poll(0.5)
            if message is None or stopped.is_set():
                continue
            if message.error():
                log("consumer_poll_error", error=str(message.error()))
                continue
            process(consumer, message, stopped)
    finally:
        consumer.close()
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
