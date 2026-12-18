"""Подключает проверки готовности ЛР11 к существующему приложению."""
from os import environ
from pathlib import Path

from confluent_kafka import KafkaException
from flask import request

from app import app, database, order_publisher


STATE = Path("/state/writer")
NODE = environ["NODE"]
REGION = environ["REGION"]
ZONE = environ["ZONE"]
PRIMARY = {"db-a", "db-b"}

database.write_connection.update(target_session_attrs="read-write", options="-c lock_timeout=1500")
database.read_connection.update(target_session_attrs="any", options="-c statement_timeout=2500")


def can_write():
    try:
        owner = STATE.read_text().strip()
    except OSError:
        return False
    return owner == "db-dr" if REGION == "dr" else owner in PRIMARY


def postgres_accepts_writes():
    with database.connection(database.write_connection) as connection:
        return connection.execute("SELECT public.techshop_write_ready() AS ready").fetchone()["ready"]


@app.before_request
def check_write_region():
    # Даже со старым результатом health check HAProxy запись пройдёт только в выбранном регионе.
    if request.method == "POST" and (request.path == "/orders" or request.path.startswith("/orders/")):
        if not can_write() or not postgres_accepts_writes():
            return {"error": "Регион пока не готов к записи."}, 503


def readiness():
    if request.path == "/healthz":
        return {"status": "ok"}
    if request.args.get("role") != "frontend":
        if not can_write() or not postgres_accepts_writes():
            return {"status": "unavailable"}, 503
        try:
            topic = order_publisher.client.list_topics(timeout=0.8).topics.get(order_publisher.topic)
        except KafkaException:
            return {"status": "unavailable"}, 503
        if not topic or topic.error or not topic.partitions or any(p.leader < 0 for p in topic.partitions.values()):
            return {"status": "unavailable"}, 503
    database.products()
    return {"status": "ok"}


@app.after_request
def response_source(response):
    response.headers["X-Instance"] = NODE
    response.headers["X-Region"] = REGION
    response.headers["X-AZ"] = ZONE
    return response


# У базового Flask /readyz проверяет только HTTP. Здесь расширяем его только для ЛР11.
app.view_functions["ready"] = readiness
