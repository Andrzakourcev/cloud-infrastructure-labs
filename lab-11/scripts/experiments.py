"""Замер восстановления только на собственном стенде techshop-lab11."""
import argparse
import csv
import json
import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from threading import Event, Thread
from time import monotonic, sleep, time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener

from control import LAB, NODES, Lab, locked, require, wait_for


SHOP = "http://127.0.0.1:8111"
EDGE_STATS = "http://127.0.0.1:8112/stats;csv"
STATUS = "http://127.0.0.1:8113/state.json"
PROMETHEUS = "http://127.0.0.1:9111"
CLIENT = build_opener(ProxyHandler({}))
INTERVAL = 0.5
PROBE_TIMEOUT = 2.0
PRIMARY_SERVICES = ("app-a", "app-b", "db-a", "db-b", "kafka", "worker")


def iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="milliseconds")


def fetch(url, body=None, timeout=PROBE_TIMEOUT):
    started = time()
    try:
        request = Request(url, data=json.dumps(body).encode() if body is not None else None,
                          headers={"Content-Type": "application/json"} if body is not None else {})
        try:
            response = CLIENT.open(request, timeout=timeout)
        except HTTPError as error:
            response = error
        with response:
            row = {
                "code": response.status,
                "instance": response.headers.get("X-Instance", ""),
                "region": response.headers.get("X-Region", ""),
                "az": response.headers.get("X-AZ", ""),
                "method": request.get_method(),
            }
            data = response.read().decode()
    except (OSError, URLError, TimeoutError):
        row = {"code": 0, "instance": "", "region": "", "az": "", "method": "POST" if body is not None else "GET"}
        data = ""
    finished = time()
    row.update(sent=started, finished=finished, duration_ms=round((finished - started) * 1000, 2))
    return row, data


def response_json(url, body=None, timeout=PROBE_TIMEOUT):
    response, data = fetch(url, body, timeout)
    try:
        return response, json.loads(data)
    except ValueError:
        return response, {}


class Probes:
    routes = {"frontend": "/", "api": "/readyz", "orders": "/orders"}

    def __init__(self):
        self.rows = []
        self.done = Event()
        self.thread = Thread(target=self.run, daemon=True)

    def poll(self, service, path, body=None):
        row, data = response_json(SHOP + path, body)
        row.update(service=service, order_id=data.get("order_id", "") if isinstance(data, dict) else "")
        self.rows.append(row)
        return row

    def run(self):
        started = monotonic()
        posts = 0
        next_post = started
        with ThreadPoolExecutor(max_workers=3) as pool:
            while not self.done.is_set() and monotonic() - started < 90:
                cycle_start = monotonic()
                reads = [(service, path) for service, path in self.routes.items() if service != "orders"]
                futures = [pool.submit(self.poll, service, path) for service, path in reads]
                if cycle_start >= next_post and posts < 30:
                    futures.append(pool.submit(self.poll, "orders", "/orders", {"product_id": "pulse-75", "quantity": 1}))
                    posts += 1
                    next_post = cycle_start + 2
                for future in futures:
                    future.result()
                self.done.wait(max(0, INTERVAL - (monotonic() - cycle_start)))

    def start(self):
        self.thread.start()

    def stop(self):
        self.done.set()
        self.thread.join(timeout=8)
        return sorted(self.rows, key=lambda row: row["sent"])


def backend(name):
    response, body = fetch(EDGE_STATS)
    if response["code"] != 200:
        return {}
    rows = csv.DictReader(body.lstrip("# ").splitlines())
    return {row["svname"]: row["status"] for row in rows
            if row["pxname"] == name and row["svname"].startswith("app-")}


def order():
    response, data = response_json(SHOP + "/orders", {"product_id": "pulse-75", "quantity": 2}, 8)
    require(response["code"] == 201 and data.get("kafka") and data.get("order_id"),
            f"Заказ не подтверждён: HTTP {response['code']}")
    return {"id": data["order_id"], "product": data["product_id"], "quantity": data["quantity"],
            "amount_eur": data["amount_eur"], "kafka": data["kafka"], "region": response["region"],
            "instance": response["instance"], "confirmed": response["finished"]}


def worker_status(lab, node):
    raw = lab.compose("exec", "-T", node, "python", "-c",
        "from urllib.request import urlopen;print(urlopen('http://127.0.0.1:8081/status.json',timeout=3).read().decode())")
    return json.loads(raw)


def processed(lab, order_id, region):
    node = "worker-dr" if region == "dr" else "worker"

    def check():
        try:
            return next((entry for entry in worker_status(lab, node)["events"]
                         if entry.get("order_id") == order_id and entry["event"] == "order_processed"), None)
        except RuntimeError:
            return None

    return wait_for(check, f"{node} обработал заказ {order_id}", timeout=20)


def verify_order(lab, entry, db):
    # ID берётся только из собственного тестового ответа.
    order_id = entry["id"]
    require(re.fullmatch(r"[a-f0-9]{12}", order_id), "Неожиданный формат order_id")
    row = lab.sql(db, f"""SELECT product_id || ',' || quantity || ',' || amount_eur
                          FROM orders WHERE order_id = '{order_id}'""")
    require(row == f"{entry['product']},{entry['quantity']},{entry['amount_eur']}", f"Содержимое заказа {db} не совпало")
    event = processed(lab, order_id, entry["region"])
    require(all(entry["kafka"][key] == event[key] for key in ("partition", "offset", "topic")),
            "Координаты Producer и Worker не совпали")
    return event


def payload_status():
    _, state = response_json(STATUS, timeout=5)
    return state


def replication_rows(lab, writer):
    return json.loads(lab.sql(writer, """SELECT coalesce(json_agg(r), '[]'::json) FROM (
       SELECT application_name, state, sync_state, sent_lsn, write_lsn, flush_lsn, replay_lsn,
              pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) AS replay_bytes,
              round(extract(epoch FROM replay_lag)::numeric, 4) AS replay_seconds
       FROM pg_stat_replication ORDER BY application_name) AS r"""))


def baseline(lab):
    lab.sole_writer("db-a")
    lab.wait_replica("db-a", "db-b", "sync")
    lab.wait_replica("db-a", "db-dr")
    wait_for(lambda: all(backend("api").get(name, "").startswith("UP") for name in ("app-a", "app-b")),
             "HAProxy видит оба основных API")
    wait_for(lambda: backend("storefront").get("app-dr", "").startswith("UP"), "витрина DR готова")
    require(not backend("api").get("app-dr", "").startswith("UP"), "Резерв пишет без promotion")
    wait_for(lambda: payload_status().get("backup"), "есть доступная резервная копия")


def synchronous_standby_failure(lab):
    started = time()
    lab.compose("stop", "-t", "2", "db-b")
    try:
        wait_for(lambda: fetch(SHOP + "/readyz")[0]["code"] == 503, "API закрыл запись без sync-реплики")
        blocked_at = time()
        denied, _ = fetch(SHOP + "/orders", {"product_id": "pulse-75", "quantity": 1})
        require(denied["code"] == 503, "API не отклонил заказ без sync-реплики")
        lab.degrade("db-b")
        entry = order_after_switch("primary")
        verify_order(lab, entry, "db-a")
        return {"started_at": iso(started), "blocked_at": iso(blocked_at), "order_blocked_http": denied["code"],
                "degraded_order": entry["id"], "verified_at": iso(time())}
    finally:
        if not lab.running("db-b"):
            lab.compose("start", "db-b")
        lab.set_sync("db-a", "db-b")
        baseline(lab)


def saved_orders(lab, entries):
    expected_orders = sorted((entry["id"], entry["product"], str(entry["quantity"]), str(entry["amount_eur"]))
                             for entry in entries)
    ids = {entry["id"] for entry in entries}
    require(ids and all(re.fullmatch(r"[a-f0-9]{12}", entry) for entry in ids), "Неожиданные ID заказов")
    in_sql = ",".join(f"'{order_id}'" for order_id in sorted(ids))
    where = f" WHERE order_id IN ({in_sql})"
    source = lab.sql("db-a", "SELECT pg_current_wal_lsn()")
    by_node = {}
    lag = {}
    for node in sorted(NODES):
        def read():
            data = lab.sql(node, f"SELECT order_id, product_id, quantity, amount_eur FROM orders{where} ORDER BY order_id")
            return [tuple(line.split("|")) for line in data.splitlines()] == expected_orders

        wait_for(read, f"{node} получил тестовые заказы")
        by_node[node] = {"orders": sorted(ids), "in_recovery": lab.sql(node, "SELECT pg_is_in_recovery()") == "t"}
        if node != "db-a":
            lag[node] = int(lab.sql(node, f"""SELECT greatest(0, pg_wal_lsn_diff(
                              '{source}'::pg_lsn, pg_last_wal_replay_lsn()))::bigint"""))
    return {"roles": by_node, "matching_order_fields": ["order_id", "product_id", "quantity", "amount_eur"],
            "replay_bytes_to_sample_lsn": lag, "primary_lsn": source,
            "streaming": replication_rows(lab, "db-a")}


def copy_and_restore(lab, entries):
    start = monotonic()
    log = lab.compose("exec", "-T", "backup", "sh", "/dr/backup.sh", "once")
    duration = round(monotonic() - start, 3)
    written = dict(token.split("=", 1) for token in log.split() if "=" in token)
    log = lab.compose("run", "--rm", "-T", "--no-deps", "restore", written["file"])
    lines = log.splitlines()
    result = json.loads(next(line for line in lines if line.startswith("{")))
    restored = dict(token.split("=", 1) for token in lines[-1].split() if "=" in token)
    require(result["products"] >= 3 and {item["id"] for item in entries} <= set(result["order_ids"]),
            "Контрольные заказы или каталог не найдены в восстановленной базе")
    return {"file": written["file"], "bytes": int(restored["bytes"]), "backup_seconds": duration,
            "restore_seconds": int(restored["elapsed_ms"]) / 1000,
            "rows": result["orders"], "products": result["products"],
            "verified_ids": [item["id"] for item in entries]}


@contextmanager
def observe():
    probes = Probes()
    probes.start()
    try:
        sleep(2)
        yield probes
    finally:
        probes.stop()


def capture_cutover(probes, start, service, expected):
    def stable():
        rows = [row for row in probes.rows if row["service"] == service and row["sent"] >= start]
        codes = 201 if service == "orders" else 200
        if len(rows) >= 3 and all(row["code"] == codes and expected(row) for row in rows[-3:]):
            return rows[-1]["finished"]
        return None

    return wait_for(stable, f"три успешных запроса {service}", timeout=22)


def unavailable_span(rows):
    runs = []
    first = None
    for row in rows:
        served = row["code"] in {200, 201}
        if not served and first is None:
            first = row["sent"]
        if first is not None and served:
            runs.append(row["finished"] - first)
            first = None
    return round(max(runs, default=0), 3) if runs else None


def summarise(rows, t0, t1, t2, t3):
    window = {}
    for name in Probes.routes:
        samples = [row for row in rows if row["sent"] >= t0 and row["service"] == name]
        success = [row for row in samples if row["code"] in {200, 201}]
        window[name] = {
            "success": len(success), "failed": len(samples) - len(success),
            "success_percent": round(100 * len(success) / len(samples), 2) if samples else None,
            "failure_span_observed_seconds": unavailable_span(samples),
            "p50_ms": round(median(row["duration_ms"] for row in success), 2) if success else None,
        }
    return {"t0": iso(t0), "t1": iso(t1), "t2": iso(t2), "t3": iso(t3), "rto_seconds": round(t3 - t0, 3),
            "window_seconds": round(max(r["finished"] for r in rows) - t0, 3), "requests": window}


def assert_data(lab, node, rows, before, earlier=()):
    confirmed = {r["order_id"]: r["finished"] for r in rows
                 if r["service"] == "orders" and r["code"] == 201 and r["region"] == "primary"
                 and r["order_id"] and r["finished"] <= before}
    confirmed.update({entry["id"]: entry["confirmed"] for entry in earlier})
    require(all(re.fullmatch(r"[a-f0-9]{12}", key) for key in confirmed), "Неожиданный ID заказа")
    listing = ",".join(f"'{key}'" for key in sorted(confirmed))
    available = set(lab.sql(node, f"SELECT order_id FROM orders WHERE order_id IN ({listing})").splitlines())
    missing = confirmed.keys() - available
    require(available, "После переключения нет контрольных записей")
    latest = max(confirmed, key=confirmed.get)
    newest = max(available, key=confirmed.get)
    return {"checked_count": len(confirmed), "lost": sorted(missing), "lost_count": len(missing),
            "last_confirmed": latest, "last_present": newest,
            "observed_loss_window_seconds": round(max(0, confirmed[latest] - confirmed[newest]), 3)}


def front_failure(lab):
    with observe() as probes:
        try:
            t0 = time()
            lab.compose("stop", "-t", "1", "app-a")
            wait_for(lambda: not backend("storefront").get("app-a", "UP").startswith("UP"), "HAProxy исключил app-a")
            t1 = time()
            chosen_b = lambda row: row["instance"] == "app-b"
            t3 = capture_cutover(probes, t0, "frontend", chosen_b)
            t2 = min(row["finished"] for row in probes.rows
                     if row["sent"] >= t0 and row["service"] == "frontend" and row["code"] == 200 and chosen_b(row))
            # T1 — момент наблюдения DOWN, t2 может быть раньше за счёт round-robin.
            rows = probes.stop()
        finally:
            lab.compose("start", "app-a")
            wait_for(lambda: backend("storefront").get("app-a", "").startswith("UP"), "app-a вернулся в ротацию")
    return summarise(rows, t0, t1, t2, t3), rows


def zone_failure(lab, initial):
    with observe() as probes:
        t0 = time()
        lab.compose("stop", "-t", "2", "app-a", "db-a")
        require(not lab.running("app-a") and not lab.running("db-a"), "Отключены не все контейнеры зоны A")
        t1 = time()
        lab.promote("db-a", "db-b")
        promoted_at = time()
        passed = order_after_switch("primary")
        event = verify_order(lab, passed, "db-b")
        chosen_b = lambda row: row["instance"] == "app-b"
        t3 = max(time(), capture_cutover(probes, promoted_at, "api", chosen_b))
        t2 = min(row["finished"] for row in probes.rows
                 if row["sent"] >= promoted_at and row["service"] == "api" and row["code"] == 200 and chosen_b(row))
        lost = assert_data(lab, "db-b", probes.rows, promoted_at, initial)
        lab.sole_writer("db-b")
    rows = probes.stop()
    result = summarise(rows, t0, t1, t2, t3)
    result.update(data=lost, promoted_at=iso(promoted_at), writer_after="db-b", continued_on="app-b", verified_order=passed["id"],
                  worker=event["worker"], stopped=["app-a", "db-a"])
    # Старый primary сохраняем для проверки, а в работу возвращаем новую копию.
    lab.rejoin("db-a")
    lab.compose("stop", "db-dr")
    lab.rejoin("db-dr")
    lab.set_sync("db-b", "db-a")
    lab.compose("start", "app-a")
    lab.planned_handoff("db-a")
    lab.compose("stop", "db-b", "db-dr")
    lab.rejoin("db-b")
    lab.rejoin("db-dr")
    lab.set_sync("db-a", "db-b")
    baseline(lab)
    return result, rows


def region_failure(lab, initial):
    with observe() as probes:
        t0 = time()
        lab.compose("stop", "-t", "2", *PRIMARY_SERVICES)
        require(not any(lab.running(node) for node in PRIMARY_SERVICES), "Основной регион остановлен не полностью")
        t1 = time()
        # Даём Prometheus захватить период, когда витрина уже в DR, а запись ещё закрыта.
        start_reading = capture_cutover(probes, t0, "frontend", lambda row: row["region"] == "dr")
        def alert_firing():
            _, report = response_json(PROMETHEUS + "/api/v1/alerts")
            return any(a["labels"]["alertname"] == "CriticalServiceUnavailable" and a["state"] == "firing"
                       for a in report.get("data", {}).get("alerts", []))

        wait_for(alert_firing, "Prometheus зафиксировал отказ API", timeout=22)
        alert_at = time()
        lab.promote("db-a", "db-dr")
        promoted_at = time()
        passed = order_after_switch("dr")
        event = verify_order(lab, passed, "db-dr")
        t3 = max(time(), capture_cutover(probes, t0, "api", lambda row: row["region"] == "dr"))
        t2 = min(r["finished"] for r in probes.rows
                 if r["sent"] >= t0 and r["service"] == "api" and r["code"] == 200 and r["region"] == "dr")
        lost = assert_data(lab, "db-dr", probes.rows, promoted_at, initial)
        lab.sole_writer("db-dr")
    rows = probes.stop()
    result = summarise(rows, t0, t1, t2, t3)
    result.update(data=lost, frontend_stable_seconds=round(start_reading - t0, 3),
                  alert_firing_at=iso(alert_at), promoted_at=iso(promoted_at), writer_after="db-dr",
                  verified_order=passed["id"], worker=event["worker"], stopped=list(PRIMARY_SERVICES))
    lab.compose("start", "kafka", "worker")
    lab.rejoin("db-a")
    lab.rejoin("db-b")
    lab.compose("start", "app-a", "app-b")
    lab.planned_handoff("db-a")
    lab.compose("stop", "db-b", "db-dr")
    lab.rejoin("db-b")
    lab.rejoin("db-dr")
    lab.set_sync("db-a", "db-b")
    baseline(lab)
    require(lab.sql("db-a", f"""SELECT EXISTS (SELECT 1 FROM orders WHERE order_id = '{passed["id"]}')""") == "t",
            "Заказ резервного региона не вернулся с базой")
    result["dr_order_present_after_failback"] = True
    return result, rows


def order_after_switch(region):
    def ready():
        response, _ = fetch(SHOP + "/readyz")
        return response["code"] == 200 and response["region"] == region

    wait_for(ready, f"HAProxy направил API в {region}")
    return order()


def write_csv(path, rows):
    fields = ("sent", "finished", "service", "method", "code", "duration_ms", "instance", "region", "az", "order_id")
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows({**row, "sent": iso(row["sent"]), "finished": iso(row["finished"])} for row in rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiment", choices=("verify", "frontend", "zone", "region", "standby", "all"))
    parser.add_argument("--sudo-docker", action="store_true")
    parser.add_argument("--output", type=Path, default=LAB / "container-data" / "results")
    args = parser.parse_args()
    lab = Lab(args.sudo_docker)
    args.output.mkdir(parents=True, exist_ok=True)
    with locked():
        wait_for(lambda: payload_status().get("writer") == "db-a", "исходный writer db-a", timeout=90)
        baseline(lab)
        entries = [order() for _ in range(3)]
        result = {"started_utc": iso(time()), "replication": saved_orders(lab, entries)}
        result["initial_worker"] = verify_order(lab, entries[-1], "db-a")
        result["backup_restore"] = copy_and_restore(lab, entries)
        for name, run in (("frontend", front_failure), ("zone", zone_failure), ("region", region_failure)):
            if args.experiment in (name, "all"):
                print(f"Эксперимент {name}", flush=True)
                payload, rows = run(lab, entries) if name != "frontend" else run(lab)
                write_csv(args.output / f"{name}.csv", rows)
                result[name] = payload
                (args.output / "verification.json").write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
        if args.experiment in ("standby", "all"):
            print("Проверка потери синхронной реплики", flush=True)
            result["sync_standby_failure"] = synchronous_standby_failure(lab)
        result["final"] = payload_status()
        result["finished_utc"] = iso(time())
        (args.output / "verification.json").write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
    print("Подтверждён возврат db-a и двух реплик. Результаты в " + str(args.output), flush=True)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError) as error:
        raise SystemExit(f"ЛР11: {error}")
