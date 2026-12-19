"""Сводка и метрики стенда ЛР11. Подключения к БД используют роль только для чтения."""
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from os import environ
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import psycopg
from psycopg.rows import dict_row


NODES = ("db-a", "db-b", "db-dr")
STATE = Path("/state/writer")
LATEST = Path("/backups/latest")


def pg_status(host):
    try:
        with psycopg.connect(host=host, user="techshop_monitor", dbname="techshop",
                             password=environ["DB_MONITOR_PASSWORD"], connect_timeout=1,
                             options="-c statement_timeout=900", row_factory=dict_row) as conn:
            data = conn.execute(
                """SELECT pg_is_in_recovery() AS recovery,
                          (CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()
                                ELSE pg_current_wal_lsn() END)::text AS wal_lsn"""
            ).fetchone()
            data["node"] = host
            data["available"] = True
            if not data["recovery"]:
                data["replication"] = conn.execute(
                    """SELECT application_name AS replica, state, sync_state,
                              sent_lsn::text, replay_lsn::text,
                              pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)::bigint AS replay_bytes,
                              extract(epoch FROM replay_lag)::double precision AS replay_seconds
                       FROM pg_stat_replication ORDER BY application_name"""
                ).fetchall()
                data["synchronous_standby_names"] = conn.execute(
                    "SELECT current_setting('synchronous_standby_names') AS value"
                ).fetchone()["value"]
            return data
    except psycopg.Error:
        return {"node": host, "available": False}


def http_status(path):
    try:
        with urlopen(f"http://edge:8111{path}", timeout=1.5) as response:
            return {"ready": response.status == 200, "instance": response.headers.get("X-Instance"),
                    "region": response.headers.get("X-Region")}
    except (URLError, TimeoutError, OSError):
        return {"ready": False}


def snapshot():
    with ThreadPoolExecutor(max_workers=5) as pool:
        postgres = [pool.submit(pg_status, host) for host in NODES]
        services = {name: pool.submit(http_status, route)
                    for name, route in (("frontend", "/"), ("api", "/readyz"))}
        result = {"checked_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                  "writer": STATE.read_text().strip(),
                  "http": {name: f.result() for name, f in services.items()},
                  "postgres": [f.result() for f in postgres]}
    try:
        timestamp, filename = LATEST.read_text().split()
        result["backup"] = {"timestamp": int(timestamp), "file": filename,
                            "bytes": (LATEST.parent / filename).stat().st_size}
    except (OSError, ValueError):
        result["backup"] = None
    return result


def prometheus(data):
    lines = []
    for name, service in data["http"].items():
        lines.append(f'techshop_dr_http_ready{{service="{name}"}} {int(service["ready"])}')
    for pg in data["postgres"]:
        lines.append(f'techshop_dr_postgres_up{{node="{pg["node"]}"}} {int(pg["available"])}')
    writer = next((node for node in data["postgres"] if node["node"] == data["writer"]), {})
    replicas = {rep["replica"]: rep for rep in writer.get("replication", [])}
    for node in NODES:
        if node == data["writer"]:
            continue
        rep = replicas.get(node, {})
        label = f'{{replica="{node}"}}'
        lines.append(f'techshop_dr_replica_streaming{label} {int(rep.get("state") == "streaming")}')
        if rep.get("replay_bytes") is not None:
            lines.append(f'techshop_dr_replication_lag_bytes{label} {rep["replay_bytes"]}')
        if rep.get("replay_bytes") == 0:
            lines.append(f'techshop_dr_replication_lag_seconds{label} 0')
        elif rep.get("replay_seconds") is not None:
            lines.append(f'techshop_dr_replication_lag_seconds{label} {rep["replay_seconds"]}')
    if data["backup"]:
        lines.append(f'techshop_dr_backup_timestamp_seconds {data["backup"]["timestamp"]}')
    return "\n".join(lines) + "\n"



def status_page(data):
    """Текущее состояние для демонстрации по SSH-туннелю."""
    from html import escape

    def row(*values):
        return "<tr>" + "".join(f"<td>{escape(str(value))}</td>" for value in values) + "</tr>"

    primary = next((node for node in data["postgres"] if node["node"] == data["writer"]), {})
    replicas = {rep["replica"]: rep for rep in primary.get("replication", [])}
    pg_rows = []
    for pg in data["postgres"]:
        name = pg["node"]
        rep = replicas.get(name, {})
        mode = rep.get("sync_state", "writer" if name == data["writer"] else "—")
        status = rep.get("state", "available" if pg["available"] else "offline")
        pg_rows.append(row(name, status, mode, rep.get("replay_lsn", pg.get("wal_lsn", "—")),
                           rep.get("replay_bytes", "—")))
    http_rows = "".join(row(name, "200" if service["ready"] else "unavailable",
                            service.get("instance", "—"), service.get("region", "—"))
                        for name, service in data["http"].items())
    backup = data["backup"]
    if backup:
        timestamp = datetime.fromtimestamp(backup["timestamp"], timezone.utc).strftime("%H:%M:%S UTC")
        backup_info = f'{backup["file"]} · {backup["bytes"]} байт · {timestamp}'
    else:
        backup_info = "Резервная копия пока отсутствует"
    return """<!doctype html>
<html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>TechShop · восстановление</title>
<style>
body{font:16px system-ui,sans-serif;background:#f4f7fb;color:#14243c;margin:0}
main{max-width:980px;margin:32px auto;padding:0 20px}
h1{font-size:29px;margin:0 0 12px} h2{font-size:18px;margin:24px 0 8px} p{margin:8px 0}
table{width:100%;border:1px solid #d5deeb;border-collapse:collapse;background:white}
td,th{text-align:left;padding:9px 12px;border-bottom:1px solid #e8edf5}
th{background:#e8eff9} a{color:#14549e}
</style>
<main><h1>TechShop · восстановление</h1>
<p>Проверено в """ + escape(data["checked_utc"]) + """ · Primary <strong>""" + escape(data["writer"]) + """</strong></p>
<h2>PostgreSQL и применение WAL</h2>
<table><tr><th>Узел</th><th>Состояние</th><th>Режим</th><th>WAL LSN</th><th>Отставание, байт</th></tr>""" + "".join(pg_rows) + """</table>
<h2>Запросы через HAProxy</h2>
<table><tr><th>Маршрут</th><th>HTTP</th><th>Экземпляр</th><th>Регион</th></tr>""" + http_rows + """</table>
<h2>Последняя резервная копия</h2><p>""" + escape(backup_info) + """</p>
<p><a href="/state.json">Состояние в JSON</a> · <a href="/metrics">Метрики</a></p></main></html>"""

class StatusHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in {"/", "/metrics", "/state.json"}:
            self.send_error(404)
            return
        data = snapshot()
        if self.path == "/metrics":
            body = prometheus(data)
            media_type = "text/plain; version=0.0.4"
        elif self.path == "/state.json":
            body = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
            media_type = "application/json; charset=utf-8"
        else:
            body = status_page(data)
            media_type = "text/html; charset=utf-8"
        encoded = body.encode()
        self.send_response(200)
        self.send_header("Content-Type", media_type)
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8082), StatusHandler).serve_forever()
