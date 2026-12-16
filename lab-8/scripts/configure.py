"""Подготавливает индекс и объекты Kibana после запуска сервисов."""
import base64
import json
import os
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4


LAB = Path(__file__).resolve().parents[1]
ALIAS = "techshop-logs"
VIEW = "techshop-logs-view"
VISUALIZATION = "techshop-log-levels"
CLIENT = build_opener(ProxyHandler({}))


def request(url, path, *, method="GET", user=None, password=None, body=None, raw=None,
            expected=(200,), headers=None):
    """Отправляет запрос в один из интерфейсов стенда."""
    outgoing = dict(headers or {})
    if user is not None:
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        outgoing["Authorization"] = f"Basic {token}"
    if body is not None:
        raw = json.dumps(body).encode()
        outgoing["Content-Type"] = "application/json"

    try:
        with CLIENT.open(Request(url + path, data=raw, headers=outgoing, method=method), timeout=12) as result:
            status = result.status
            text = result.read()
    except HTTPError as error:
        status = error.code
        text = error.read()

    if status not in expected:
        # Не выводим тело ответа, поскольку оно может содержать значения настроек.
        raise RuntimeError(f"{method} {path}: HTTP {status}, ожидали {expected}")
    try:
        return status, json.loads(text)
    except ValueError:
        return status, text.decode()


def file_json(name):
    return json.loads((LAB / name).read_text())


def elastic_config():
    password = os.environ["ELASTIC_PASSWORD"]

    def es(path, body=None, *, expected=(200,)):
        return request("http://elasticsearch:9200", path, user="elastic", password=password,
                       method="PUT" if body is not None else "GET", body=body, expected=expected)

    es("/_security/user/kibana_system/_password", {"password": os.environ["KIBANA_SYSTEM_PASSWORD"]})
    es("/_security/role/techshop_writer", {
        "indices": [{"names": [ALIAS], "privileges": ["create_doc"]}]
    })
    es("/_security/role/techshop_monitor", {"cluster": ["monitor"]})
    for user in ("writer", "monitor"):
        name = f"techshop_{user}"
        es(f"/_security/user/{name}", {
            "password": os.environ[f"ELASTIC_{user.upper()}_PASSWORD"],
            "roles": [name],
        })

    es(f"/_ilm/policy/{ALIAS}", file_json("elasticsearch/ilm.json"))
    es("/_component_template/techshop-log-fields", {
        "template": {"mappings": file_json("elasticsearch/mappings.json")}
    })
    es(f"/_index_template/{ALIAS}", file_json("elasticsearch/template.json"))

    if es(f"/_alias/{ALIAS}", expected=(200, 404))[0] == 404:
        es(f"/{ALIAS}-000001", {"aliases": {ALIAS: {"is_write_index": True}}})

    print("Elasticsearch: создан шаблон, политика ILM и алиас записи", flush=True)


def kibana_config():
    auth = {"user": "elastic", "password": os.environ["ELASTIC_PASSWORD"]}
    url = "http://kibana:5601"
    headers = {"kbn-xsrf": "lab-8"}
    request(url, "/api/data_views/data_view", **auth, method="POST", headers=headers, body={
        "override": True,
        "data_view": {"id": VIEW, "title": f"{ALIAS}-*", "name": "TechShop logs", "timeFieldName": "@timestamp"},
    })
    request(url, "/api/data_views/default", **auth, method="POST", headers=headers,
            body={"data_view_id": VIEW, "force": True})

    # Saved Objects API принимает NDJSON как multipart-файл.
    boundary = uuid4().hex
    ndjson = (LAB / "kibana/log-levels.ndjson").read_bytes()
    payload = (f"--{boundary}\r\n"
               'Content-Disposition: form-data; name="file"; filename="log-levels.ndjson"\r\n'
               "Content-Type: application/ndjson\r\n\r\n").encode() + ndjson + f"\r\n--{boundary}--\r\n".encode()
    _, result = request(url, "/api/saved_objects/_import?overwrite=true", **auth,
                        method="POST", raw=payload,
                        headers={**headers, "Content-Type": f"multipart/form-data; boundary={boundary}"})
    if not result.get("success"):
        raise RuntimeError(f"Импорт Kibana: {result.get('errors', [])}")
    print("Kibana: создан Data View и импортирована диаграмма уровней", flush=True)


if __name__ == "__main__":
    try:
        {"elastic": elastic_config, "kibana": kibana_config}[sys.argv[1]]()
    except (RuntimeError, URLError) as error:
        raise SystemExit(str(error))
