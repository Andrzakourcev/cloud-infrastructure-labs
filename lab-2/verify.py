#!/usr/bin/env python3
"""Exercise the local TechShop lab stack and print observed results as JSON."""

import argparse
import base64
from datetime import datetime, timezone
import json
from pathlib import Path
import math
import re
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


LAB_DIR = Path(__file__).resolve().parent
PORTS = {"api": 8080, "grafana": 3000, "prometheus": 9090, "alertmanager": 9093, "jaeger": 16686}
ALERTS = {"HighRequestRate", "HighErrorRate", "HighLatency"}
METRICS = {
    "rps": "techshop:request_rate:rps",
    "error_ratio": "techshop:error_rate:ratio",
    "p95_seconds": "techshop:request_duration:p95_seconds",
}

class VerificationError(Exception):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


HTTP = build_opener(ProxyHandler({}), NoRedirect())


def require(condition, message):
    if not condition:
        raise VerificationError(message)


def request(service, route, *, method="GET", data=None, expected=200, headers=None, query=None, expect_json=True):
    url = f"http://127.0.0.1:{PORTS[service]}{route}"
    if query:
        url += "?" + urlencode(query)
    req = Request(
        url, json.dumps(data).encode() if data is not None else None,
        method=method, headers={"Content-Type": "application/json", **(headers or {})},
    )
    try:
        response = HTTP.open(req, timeout=6)
    except HTTPError as exc:
        response = exc
    with response:
        require(response.code == expected, f"{service} {method} {route}: HTTP {response.code}, ожидали {expected}")
        body = response.read().decode()
        return (json.loads(body) if expect_json else body), response.headers


def api(route, **kwargs):
    return request("api", route, **kwargs)


def wait_for(action, description, timeout=45, interval=2):
    deadline = time.monotonic() + timeout
    detail = ""
    while time.monotonic() < deadline:
        try:
            result = action()
            if result:
                return result
        except (URLError, TimeoutError, VerificationError) as exc:
            detail = f" ({exc})"
        time.sleep(interval)
    raise VerificationError(f"Истекло время ожидания: {description}{detail}")


def compose(docker, *args):
    try:
        result = subprocess.run(
            [*docker, "compose", *args], cwd=LAB_DIR, capture_output=True, text=True, timeout=12, check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise VerificationError(f"Истекло время запроса к Docker Compose ({args[0]})") from exc
    require(result.returncode == 0, f"Docker Compose не выполнил {args[0]}; проверьте доступ к Docker")
    return result.stdout


def loki(headers, logql, since_ns):
    body, _ = request(
        "grafana", "/api/datasources/proxy/uid/loki/loki/api/v1/query_range",
        headers=headers, query={"query": logql, "start": since_ns, "limit": 100},
    )
    require(body["status"] == "success", "Grafana не получила результат от Loki")
    return [json.loads(line) for stream in body["data"]["result"] for _, line in stream["values"]]


def prometheus(route, **query):
    body, _ = request("prometheus", f"/api/v1/{route}", query=query)
    require(body["status"] == "success", f"Ошибка Prometheus {route}")
    return body["data"]


def active_alerts():
    data = prometheus("alerts")
    return {a["labels"]["alertname"] for a in data["alerts"] if a["state"] in {"pending", "firing"}} & ALERTS


def grafana_check(docker):
    # Compose supplies the local Grafana credentials. Keep them in memory only.
    env = json.loads(compose(docker, "config", "--format", "json"))["services"]["grafana"]["environment"]
    auth = base64.b64encode(f"{env.get('GF_SECURITY_ADMIN_USER', 'admin')}:{env['GF_SECURITY_ADMIN_PASSWORD']}".encode()).decode()
    headers = {"Authorization": f"Basic {auth}"}
    dashboard, _ = request("grafana", "/api/dashboards/uid/techshop-red", headers=headers)
    panels = dashboard["dashboard"]["panels"]
    panel_json = json.dumps(panels)
    require(len(panels) == 3 and all(metric in panel_json for metric in METRICS.values()), "Дашборд Grafana не содержит три панели RED")
    data, _ = request("grafana", "/api/datasources", headers=headers)
    sources = {d["uid"]: d for d in data}
    require({"prometheus", "loki", "jaeger"} <= sources.keys(), "Не найдены источники Grafana")
    links = sources["loki"]["jsonData"].get("derivedFields", [])
    require(any(link["name"] == "trace_id" and link.get("datasourceUid") == "jaeger" for link in links), "Не настроена ссылка Grafana на трейс Jaeger")
    return {"uid": "techshop-red", "panel_count": len(panels), "sources": sorted(sources)}, headers


def trace(trace_id, route, outcome="normal"):
    data, _ = request("jaeger", f"/api/traces/{trace_id}")
    if not data.get("data"):
        return None
    trace_data = data["data"][0]
    spans = trace_data["spans"]
    server = [
        s for s in spans
        if route in s["operationName"]
        and trace_data["processes"][s["processID"]]["serviceName"] == "techshop-api"
        and any(t["key"] == "span.kind" and t["value"] == "server" for t in s["tags"])
    ]
    if not server:
        return None
    root = server[0]
    evidence = {"trace_id": trace_id, "server_span": root["operationName"]}
    if outcome == "slow":
        children = [
            span for span in spans
            if span["operationName"] == "slow-dependency"
            and any(ref["spanID"] == root["spanID"] for ref in span.get("references", []))
        ]
        if not children:
            return None
        child = children[0]
        require(child["duration"] >= 1_000_000, "Спан slow-dependency короче 1 секунды")
        return evidence | {"child_span": child["operationName"], "child_duration_ms": child["duration"] / 1000}
    tags = {tag["key"]: tag["value"] for tag in root["tags"]}
    is_error = tags.get("error") is True or str(tags.get("otel.status_code", "")).lower() == "error"
    require(is_error == (outcome == "error"), "Неожиданный статус HTTP-спана")
    return evidence | {"error": is_error}


def metric_maxima(start, end):
    maxima = {}
    for key, expression in METRICS.items():
        data = prometheus("query_range", query=expression, start=start, end=end, step=1)
        samples = [float(value) for series in data["result"] for _, value in series["values"]]
        values = [value for value in samples if math.isfinite(value)]
        require(values, f"Ряд {expression} пуст")
        maxima[key] = round(max(values), 4)
    require(maxima["rps"] > 10, "Дашборд: RPS не превысил 10")
    require(maxima["error_ratio"] > 0.05, "Дашборд: доля ошибок не превысила 5%")
    require(maxima["p95_seconds"] > 1, "Дашборд: p95 не превысил 1 секунду")
    return maxima


def verify(docker):
    wait_for(lambda: api("/readyz", expect_json=False), "готовность приложения")
    api("/healthz", expect_json=False)
    wait_for(lambda: request("alertmanager", "/-/ready", expect_json=False), "готовность Alertmanager")
    wait_for(lambda: request("grafana", "/api/health"), "готовность Grafana")
    dashboard, grafana_auth = grafana_check(docker)
    page, _ = api("/", expect_json=False)
    require(all(label in page for label in ("Создать ошибку", "Создать задержку", "Нагрузка")), "На витрине нет всех демонстрационных кнопок")
    api("/catalog", expect_json=False)
    products, normal_header = api("/api/v1/products")
    require("pulse-75" in json.dumps(products), "Каталог не содержит ожидаемый товар")
    created, _ = api("/orders", method="POST", data={"product_id": "pulse-75"}, expected=201)
    order_id = str(created["order_id"])
    orders, _ = api("/orders")
    require(any(str(order.get("order_id")) == order_id for order in orders), "Созданный заказ отсутствует в списке")
    details, _ = api(f"/orders/{order_id}")
    require(str(details.get("order_id")) == order_id, "Детали заказа: неверный идентификатор")

    def healthy_target():
        return next((
            t["scrapeUrl"] for t in prometheus("targets", state="active")["activeTargets"]
            if t["scrapeUrl"] == "http://api:8080/metrics" and t["health"] == "up"
        ), None)

    target = wait_for(healthy_target, "сбор метрик по api:8080")
    metrics, _ = api("/metrics", expect_json=False)
    require(all(name in metrics for name in (
        "techshop_http_requests_total", "techshop_http_errors_total", "techshop_http_request_duration_seconds_bucket",
    )), "Не найдены три метрики приложения")
    require(not any(f'endpoint="{path}"' in metrics for path in ("/metrics", "/healthz", "/readyz", "/internal/alerts", "/orders/load")), "Служебные запросы попали в RED-метрики")
    require("order_id=" not in metrics and "trace_id=" not in metrics and f'endpoint="/orders/{order_id}"' not in metrics, "В RED появились динамические метки")
    require('endpoint="/orders/<order_id>"' in metrics, "В RED не найден шаблон маршрута заказа")

    since = time.time_ns() - 1_000_000_000
    _, error_header = api("/orders/error", method="POST", expected=500)
    _, slow_header = api("/orders/slow")
    normal_id, error_id, slow_id = (
        header.get("X-Trace-Id", "") for header in (normal_header, error_header, slow_header)
    )
    require(all(re.fullmatch(r"[a-f0-9]{32}", trace_id) for trace_id in (normal_id, error_id, slow_id)), "Приложение не вернуло корректные trace_id")
    print("Проверили API и Prometheus. Ищем логи и трейсы.", file=sys.stderr)
    normal_trace = wait_for(lambda: trace(normal_id, "/api/v1/products"), "обычный HTTP-трейс")
    error_trace = wait_for(lambda: trace(error_id, "/orders/error", "error"), "ошибочный трейс")
    slow_trace = wait_for(lambda: trace(slow_id, "/orders/slow", "slow"), "вложенный спан задержки")
    error_query = f'{{service="techshop-api"}} | json | status_code = 500 | trace_id = "{error_id}"'

    def grafana_error_log():
        for entry in loki(grafana_auth, error_query, since):
            if entry.get("trace_id") == error_id and entry.get("status_code") == 500:
                return {key: entry[key] for key in ("timestamp", "endpoint", "level", "status_code", "trace_id")}
        return None

    error_log = wait_for(grafana_error_log, "лог 500 из источника Loki в Grafana")
    print(f"Трейсы Jaeger: ошибка {error_id}, задержка {slow_id}.", file=sys.stderr)
    wait_for(lambda: not active_alerts(), "сброс алертов от предыдущих опытов", timeout=70)
    run_started = time.time_ns()
    api("/orders/load", method="POST", data={"scenario": "all"}, expected=202)
    print("Запустили ограниченный совместный сценарий. Ждём firing и доставку webhook.", file=sys.stderr)

    def firing():
        from_prom = {x["labels"]["alertname"] for x in prometheus("alerts")["alerts"] if x["state"] == "firing"}
        response, _ = request("alertmanager", "/api/v2/alerts", query={"active": "true", "silenced": "false", "inhibited": "false"})
        from_manager = {
            x["labels"]["alertname"]: x["startsAt"]
            for x in response if x["status"]["state"] == "active" and x["labels"]["alertname"] in ALERTS
        }
        if ALERTS <= from_prom and ALERTS <= from_manager.keys():
            return from_manager
        return None

    events = wait_for(firing, "одновременный firing трёх алертов", timeout=65)
    observed_at = time.time()
    print("Все три алерта в firing. Окно для снимка Alertmanager открыто.", file=sys.stderr)

    def delivered():
        rows = loki(grafana_auth, '{service="techshop-api"} | json | message = "alert_notification" | alert_status = "firing"', run_started)
        received = {x["alert_name"]: x["timestamp"] for x in rows if x.get("alert_status") == "firing"}
        if ALERTS <= received.keys():
            return {name: received[name] for name in sorted(ALERTS)}
        return None

    notifications = wait_for(delivered, "доставка всех трёх webhook в журнал", timeout=55)
    return {
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "load_started_utc": datetime.fromtimestamp(run_started / 1e9, timezone.utc).isoformat(),
        "all_firing_at_utc": datetime.fromtimestamp(observed_at, timezone.utc).isoformat(),
        "prometheus_target": target,
        "grafana": dashboard,
        "red_peaks": metric_maxima(run_started / 1e9, time.time()),
        "error_log": error_log,
        "normal_trace": normal_trace,
        "error_trace": error_trace,
        "slow_trace": slow_trace,
        "alerts_firing": events,
        "webhook_delivered": notifications,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sudo-docker", action="store_true", help="use sudo -n for Docker Compose")
    args = parser.parse_args()
    docker = ["sudo", "-n", "docker"] if args.sudo_docker else ["docker"]
    try:
        result = verify(docker)
    except (VerificationError, URLError, TimeoutError, OSError, ValueError, KeyError) as exc:
        print(f"Проверка не пройдена: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
