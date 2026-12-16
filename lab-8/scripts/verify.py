"""Проверяет ЛР8 на хосте Docker, при необходимости перезапускает только её сервисы."""
import argparse
import json
import subprocess
from datetime import datetime, timedelta, timezone
from time import monotonic, sleep
from urllib.error import URLError
from urllib.parse import urlencode
from uuid import uuid4

from configure import ALIAS, LAB, VIEW, VISUALIZATION, file_json, request


ORIGIN = "http://127.0.0.1"
ES = f"{ORIGIN}:9208"
SHOP = f"{ORIGIN}:8088"
PROM = f"{ORIGIN}:9098"
KIBANA = f"{ORIGIN}:5608"
GRAFANA = f"{ORIGIN}:3008"
RULE_NAMES = {"ElasticsearchDown", "ElasticsearchDiskUsedHigh", "ElasticsearchHeapUsedHigh"}
METRICS = (
    "techshop:elasticsearch:available",
    "techshop:elasticsearch:disk_used_percent",
    "techshop:elasticsearch:heap_used_percent",
)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def wait_for(check, description, timeout=100):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (URLError, TimeoutError, ConnectionError):
            pass
        sleep(1)
    raise RuntimeError(f"Не дождались: {description}")


def now():
    return datetime.now(timezone.utc)


def timestamp(value):
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def term(key, value):
    return {"term": {key: value}}


def compose(sudo, *args):
    prefix = ["sudo", "-n"] if sudo else []
    result = subprocess.run([*prefix, "docker", "compose", *args], cwd=LAB, check=True, capture_output=True, text=True)
    return result.stdout


class Lab:
    def __init__(self):
        settings = dict(line.split("=", 1) for line in (LAB / ".env").read_text().splitlines() if "=" in line)
        self.auth = {"user": "elastic", "password": settings["ELASTIC_PASSWORD"]}
        self.grafana_auth = {"user": "admin", "password": settings["GRAFANA_ADMIN_PASSWORD"]}

    def es(self, path, **kwargs):
        return request(ES, path, **self.auth, **kwargs)[1]

    def search(self, query, **body):
        return self.es(
            f"/{ALIAS}/_search", method="POST",
            body={"query": query, "size": 30, "track_total_hits": True, **body},
        )

    def docs(self, query):
        return self.search(query)["hits"]["hits"]

    def prom(self, path, **params):
        query = f"?{urlencode(params)}" if params else ""
        return request(PROM, f"/api/v1/{path}{query}")[1]["data"]

    def bulk(self, documents):
        lines = []
        for doc_id, document in documents:
            lines.extend((json.dumps({"create": {"_id": doc_id}}), json.dumps(document)))
        if not lines:
            return

        data = "\n".join(lines) + "\n"
        result = self.es(f"/{ALIAS}/_bulk?refresh=wait_for&require_alias=true", method="POST", raw=data.encode(),
                         headers={"Content-Type": "application/x-ndjson"})
        require(not result["errors"], "В bulk есть отклонённые записи")

    def fixtures(self, started):
        fixture = file_json("fixtures/demo-logs.json")
        current = {hit["_id"] for hit in self.docs(term("source", "fixture"))}
        pending = []
        for number, item in enumerate(fixture, 1):
            doc_id = f"fixture-{number:02}"
            if doc_id not in current:
                event_time = timestamp(started - timedelta(seconds=len(fixture) - number + 12))
                pending.append((doc_id, {**item, "timestamp": event_time, "@timestamp": event_time, "source": "fixture"}))
        self.bulk(pending)
        require(len(self.docs(term("source", "fixture"))) == len(fixture), "Загружены не все учебные записи")
        return len(fixture)

    def simulate(self, path, method="GET", expected=(200,)):
        trace_id = uuid4().hex
        status, _ = request(SHOP, path, method=method, expected=expected,
                            headers={"traceparent": f"00-{trace_id}-{uuid4().hex[:16]}-01"})
        return status, trace_id

    def write_index(self):
        return next(key for key, meta in self.es(f"/_alias/{ALIAS}").items()
                    if meta["aliases"][ALIAS]["is_write_index"])

    def alerts(self):
        return {entry["labels"]["alertname"]: entry["state"] for entry in self.prom("alerts")["alerts"]}


def lookup(lab, trace_id, message):
    hits = lab.docs({"bool": {"filter": [term("trace_id", trace_id)], "must": [{"match_phrase": {"message": message}}]}})
    return hits[0]["_source"] if hits else None


def verify_logs(lab, started):
    fixtures_count = lab.fixtures(started)
    request(SHOP, "/api/v1/products")
    status, error_id = lab.simulate("/orders/error", "POST", (500,))
    _, slow_id = lab.simulate("/orders/slow")
    order_trace = uuid4().hex
    _, order = request(SHOP, "/orders", method="POST", body={"product_id": "pulse-75"}, expected=(201,),
                       headers={"traceparent": f"00-{order_trace}-{uuid4().hex[:16]}-01"})
    order_id = order["order_id"]
    request(SHOP, f"/orders/{order_id}")

    error = wait_for(lambda: lookup(lab, error_id, "simulated_order_failure"), "запись HTTP 500 дошла до Elastic")
    slow = wait_for(lambda: lookup(lab, slow_id, "slow_dependency_completed"), "запись о задержке")
    api_order = wait_for(lambda: lookup(lab, order_trace, "order_created"), "лог API о заказе")
    require(error["level"] == "ERROR" and error["status_code"] == status and error["timestamp"] == error["@timestamp"],
            "Не совпали поля события HTTP 500")
    require(slow["duration_ms"] >= 1000, "Искусственная задержка меньше 1 с")

    def order_pair():
        events = {hit["_source"]["message"]: hit["_source"] for hit in lab.docs(term("order_id", order_id))}
        return events if {"order_published", "order_processed"} <= events.keys() else None

    events = wait_for(order_pair, "Producer и Worker записали один order_id")
    producer, worker = events["order_published"], events["order_processed"]
    require(producer["trace_id"] == api_order["trace_id"] == order_trace, "Не совпал trace_id заказа API и Producer")
    require(all(producer[key] == worker[key] == order["kafka"][key] for key in ("topic", "partition", "offset")),
            "Не совпали координаты события Kafka")
    require(worker["service"] == "order-worker" and worker["result"] == "success", "Worker не подтвердил обработку")

    full_text = lab.search({"match": {"message": "FAILED"}})["hits"]["total"]["value"]
    require(full_text > 0, "Полнотекстовый запрос ничего не нашёл")
    time_and_level = lab.search({"bool": {"filter": [
        term("level", "ERROR"), {"range": {"timestamp": {"gte": "now-1d", "lte": "now"}}}
    ]}})["hits"]["total"]["value"]
    require(time_and_level >= 1, "Фильтр по уровню и дате не вернул ошибок")
    test_trace = f"{3:032x}"
    hits = lab.search(term("trace_id", test_trace))["hits"]["total"]["value"]
    require(hits == 3, "Тестовый trace_id должен найти три события")
    buckets = lab.search(term("source", "fixture"), size=0,
                         aggs={"by_level": {"terms": {"field": "level"}}})["aggregations"]["by_level"]["buckets"]
    aggregate = {bucket["key"]: bucket["doc_count"] for bucket in buckets}
    require(sum(aggregate.values()) == fixtures_count and set(aggregate) == {"INFO", "WARN", "ERROR"},
            "Агрегация по уровню не совпала с учебной выборкой")

    return {
        "fixtures": fixtures_count, "match_failed": full_text, "errors_in_last_day": time_and_level,
        "sample_trace_id": test_trace, "sample_trace_hits": hits, "levels": aggregate,
        "error": error, "slow": slow, "order": {"api": api_order, "producer": producer, "worker": worker},
    }


def verify_rollover(lab):
    index_before = lab.write_index()
    count = lab.es(f"/{index_before}/_count")["count"]
    threshold = max(12, count + 2)
    policy = file_json("elasticsearch/ilm.json")
    demo_policy = file_json("elasticsearch/ilm.json")
    demo_policy["policy"]["phases"]["hot"]["actions"]["rollover"] = {"max_docs": threshold}
    run = uuid4().hex
    started = now()
    try:
        lab.es(f"/_ilm/policy/{ALIAS}", method="PUT", body=demo_policy)
        event_time = timestamp(started)
        lab.bulk((
            f"rollover-{run}-{i}", {
                "message": "ILM threshold demonstration", "service": "order-worker", "level": "INFO",
                "timestamp": event_time, "@timestamp": event_time, "source": "rollover",
            }
        ) for i in range(threshold - count + 1))

        def next_index():
            current = lab.write_index()
            return current if current != index_before else None

        index_after = wait_for(next_index, "ILM автоматически сменит индекс записи", timeout=115)
    finally:
        lab.es(f"/_ilm/policy/{ALIAS}", method="PUT", body=policy)

    _, trace_id = lab.simulate("/api/v1/products")
    doc = wait_for(lambda: lab.docs(term("trace_id", trace_id)), "новый лог после rollover")[0]
    require(doc["_index"] == index_after, "Сборщик не пишет в новый индекс через алиас")
    indices = lab.es(f"/_cat/indices/{ALIAS}-*?format=json&h=health,index,pri,rep,docs.count,pri.store.size&s=index")
    return {"before": index_before, "after": index_after, "demo_max_docs": threshold, "policy_restored": True,
            "elapsed_seconds": round((now() - started).total_seconds(), 2), "new_log_index": doc["_index"],
            "indices": indices}


def monitor_sample(lab):
    sample = {}
    for metric in METRICS:
        values = lab.prom("query", query=metric)["result"]
        require(values, f"Нет метрики {metric}")
        sample[metric] = round(float(values[0]["value"][1]), 3)
    return sample


def restart_experiment(lab, sudo, log_result):
    # Зафиксировали точные ID, чтобы проверить сохранение и отсутствие очевидного повтора.
    error_id = log_result["error"]["trace_id"]
    query = term("trace_id", error_id)
    before = {item["_id"] for item in lab.docs(query)}
    states = {}
    compose(sudo, "stop", "elasticsearch")
    stopped = now()
    try:
        states["pending_at"] = wait_for(
            lambda: timestamp(now()) if lab.alerts().get("ElasticsearchDown") == "pending" else None,
            "ElasticsearchDown pending", timeout=38,
        )
        _, buffered_id = lab.simulate("/api/v1/products")
        states["firing_at"] = wait_for(
            lambda: timestamp(now()) if lab.alerts().get("ElasticsearchDown") == "firing" else None,
            "ElasticsearchDown firing", timeout=40,
        )
    finally:
        compose(sudo, "start", "elasticsearch")

    wait_for(lambda: lab.es("/_cluster/health")["status"] in {"green", "yellow"}, "кластер восстановится", timeout=150)
    states["resolved_at"] = wait_for(
        lambda: timestamp(now()) if "ElasticsearchDown" not in lab.alerts() else None,
        "ElasticsearchDown resolved", timeout=60,
    )
    old_hits = lab.docs(query)
    require(before == {item["_id"] for item in old_hits} and old_hits, "Ранее записанный лог не сохранился")
    recovered = wait_for(lambda: lab.docs(term("trace_id", buffered_id)), "буфер Fluent Bit отправил событие")
    compose(sudo, "restart", "fluent-bit")
    _, newest_id = lab.simulate("/api/v1/products")
    wait_for(lambda: lab.docs(term("trace_id", newest_id)), "новый лог после перезапуска Fluent Bit")
    wait_for(lambda: request(KIBANA, "/api/status", expected=(200, 503))[0] == 200, "Kibana восстановится", timeout=90)
    require({item["_id"] for item in lab.docs(query)} == before, "После рестарта появился дубль контрольного лога")
    return {
        "stopped_at": timestamp(stopped), **states, "persisted_error_trace": error_id,
        "buffered_trace": recovered[0]["_source"]["trace_id"], "collector_restarted": True,
        "new_trace_after_collector_restart": newest_id,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restart", action="store_true", help="проверить сохранение и Down с коротким простоем ЛР8")
    parser.add_argument("--sudo-docker", action="store_true", help="использовать sudo для Docker при --restart")
    args = parser.parse_args()
    lab = Lab()
    started = now()
    result = {"started_utc": timestamp(started)}
    health = lab.es(f"/_cluster/health/{ALIAS}")
    result["health"] = {field: health[field] for field in ("status", "number_of_nodes", "active_primary_shards", "unassigned_shards")}
    require(health["number_of_nodes"] == 1 and health["status"] == "yellow" and health["unassigned_shards"] > 0,
            "Ожидался один узел с неназначенной репликой")
    actual_mapping = lab.es(f"/{ALIAS}/_mapping")
    require(all(index["mappings"] == file_json("elasticsearch/mappings.json") for index in actual_mapping.values()),
            "Mappings отличались от шаблона")

    result["logs"] = verify_logs(lab, started)
    result["rollover"] = verify_rollover(lab)
    _, view = request(KIBANA, f"/api/data_views/data_view/{VIEW}", **lab.auth)
    _, viz = request(KIBANA, f"/api/saved_objects/visualization/{VISUALIZATION}", **lab.auth)
    require(view["data_view"]["timeFieldName"] == "@timestamp", "Kibana Data View не использует @timestamp")
    _, dashboard = request(GRAFANA, "/api/dashboards/uid/techshop-elasticsearch", **lab.grafana_auth)
    require(len(dashboard["dashboard"]["panels"]) == 3, "В Grafana требуется ровно три графика")
    result["kibana"] = {"data_view": view["data_view"]["name"], "visualization": viz["attributes"]["title"]}
    result["metrics"] = monitor_sample(lab)
    rules = {rule["name"] for group in lab.prom("rules")["groups"] for rule in group["rules"] if rule["type"] == "alerting"}
    require(rules == RULE_NAMES, "Prometheus не загрузил ровно три правила")
    result["rules_loaded"] = sorted(rules)
    if args.restart:
        result["restart"] = restart_experiment(lab, args.sudo_docker, result["logs"])
    result["finished_utc"] = timestamp(now())
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, URLError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"Проверка ЛР8 остановилась: {error}")
