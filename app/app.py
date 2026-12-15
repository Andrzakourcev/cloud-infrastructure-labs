"""Демонстрационное API TechShop."""

from collections import deque
from os import environ
from threading import Lock
from time import sleep
from uuid import uuid4

from flask import Flask, g, jsonify, render_template, request
from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode

import experiments
import telemetry

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 64 * 1024

PRODUCTS = (
    {
        "id": "pulse-75", "category": "Клавиатура", "name": "Pulse 75",
        "detail": "Механическая · Компактная раскладка", "price": 69,
        "illustration": "keyboard",
    },
    {
        "id": "glide-pro", "category": "Мышь", "name": "Glide Pro",
        "detail": "Беспроводная · Лёгкий корпус", "price": 39,
        "illustration": "mouse",
    },
    {
        "id": "orbit-h7", "category": "Гарнитура", "name": "Orbit H7",
        "detail": "Накладная · Съёмный микрофон", "price": 59,
        "illustration": "headset",
    },
)
products_by_id = {item["id"]: item for item in PRODUCTS}
orders = deque(maxlen=100)
orders_lock = Lock()
order_publisher = None
if environ.get("KAFKA_BOOTSTRAP_SERVERS"):
    from order_events import OrderPublisher, PublishError

    order_publisher = OrderPublisher()


@app.get("/")
@app.get("/catalog")
def storefront():
    return render_template("catalog.html", products=PRODUCTS)


@app.get("/api/v1/products")
def list_products():
    query = request.args.get("q", "").strip().casefold()
    return jsonify([item for item in PRODUCTS if query in (item["name"] + " " + item["category"]).casefold()])


@app.get("/orders")
def list_orders():
    with orders_lock:
        return jsonify(list(orders))


@app.post("/orders")
def create_order():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return {"error": "Передайте заказ в формате JSON."}, 400

    product_id = data.get("product_id")
    quantity = data.get("quantity", 1)
    if not isinstance(product_id, str) or product_id not in products_by_id:
        return {"error": "Товар не найден."}, 400
    if type(quantity) is not int or not 1 <= quantity <= 9:
        return {"error": "Количество должно быть от 1 до 9."}, 400

    product = products_by_id[product_id]
    order = {
        "order_id": uuid4().hex[:12],
        "product_id": product_id,
        "product_name": product["name"],
        "quantity": quantity,
        "amount_eur": product["price"] * quantity,
        "status": "created",
    }
    if order_publisher is not None:
        try:
            order["kafka"] = order_publisher.publish(order)
        except PublishError as error:
            telemetry.log_record(
                level="ERROR", message="order_publish_failed", endpoint="/orders", status_code=503,
                trace_id=telemetry.active_trace_id(), order_id=order["order_id"], error=str(error),
            )
            return {"error": "Kafka не подтвердила приём заказа."}, 503
        telemetry.log_record(
            level="INFO", message="order_published", endpoint="/orders", status_code=201,
            trace_id=telemetry.active_trace_id(), order_id=order["order_id"], **order["kafka"],
        )
    with orders_lock:
        orders.appendleft(order)
    g.log_message = "order_created"
    return order, 201


@app.get("/orders/<order_id>")
def get_order(order_id):
    with orders_lock:
        order = next((order for order in orders if order["order_id"] == order_id), None)
    if order is None:
        return {"error": "Заказ не найден."}, 404
    return order


@app.post("/orders/error")
def simulated_error():
    trace.get_current_span().set_status(Status(StatusCode.ERROR, "Учебная ошибка заказа"))
    g.log_message = "simulated_order_failure"
    return {"error": "Учебная ошибка заказа."}, 500


@app.get("/orders/slow")
def simulated_delay():
    with telemetry.tracer.start_as_current_span("slow-dependency"):
        sleep(1.65)
    g.log_message = "slow_dependency_completed"
    return {"status": "ok", "delay_seconds": 1.65}


@app.post("/orders/load")
def run_experiment():
    data = request.get_json(silent=True) if request.is_json else {}
    if not isinstance(data, dict):
        return {"error": "Передайте параметры в формате JSON."}, 400
    scenario = data.get("scenario", "load")
    if not isinstance(scenario, str) or scenario not in (*experiments.SCENARIOS, "all"):
        return {"error": "Допустимые сценарии: load, errors, latency, all."}, 400
    if not experiments.start(scenario):
        return {"error": "Дождитесь завершения активного эксперимента."}, 409
    return {"scenario": scenario, "duration_seconds": experiments.DURATION}, 202


@app.post("/internal/alerts")
def receive_alerts():
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or not isinstance(data.get("alerts"), list):
        return {"error": "Ожидается уведомление Alertmanager."}, 400
    received = 0
    for alert in data["alerts"]:
        if not isinstance(alert, dict) or not isinstance(alert.get("labels"), dict):
            continue
        name = alert["labels"].get("alertname")
        status = alert.get("status", data.get("status"))
        if not isinstance(name, str) or status not in ("firing", "resolved"):
            continue
        telemetry.log_record(
            level="INFO", message="alert_notification", endpoint="/internal/alerts",
            status_code=200, alert_name=name, alert_status=status,
        )
        received += 1
    return {"received": received}


@app.get("/healthz")
@app.get("/readyz")
def ready():
    return {"status": "ok"}


app.add_url_rule("/metrics", view_func=telemetry.metrics)
telemetry.configure(app)
