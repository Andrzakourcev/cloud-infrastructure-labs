"""Короткие серии запросов к собственному API. Адрес и пределы фиксированы."""

from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection, HTTPException
from threading import Lock, Thread
from time import monotonic, sleep

DURATION = 36
MAX_PARALLEL = 12
SCENARIOS = {
    "load": ("GET", "/api/v1/products", 18),
    "errors": ("POST", "/orders/error", 6),
    "latency": ("GET", "/orders/slow", 4),
}
_active = Lock()


def start(scenario):
    if not _active.acquire(blocking=False):
        return False

    profiles = tuple(SCENARIOS.values()) if scenario == "all" else (SCENARIOS[scenario],)
    try:
        Thread(target=_run, args=(profiles,), daemon=True).start()
    except RuntimeError:
        _active.release()
        raise
    return True


def _run(profiles):
    schedule = sorted(
        (step / rate, method, path)
        for method, path, rate in profiles
        for step in range(DURATION * rate)
    )
    started_at = monotonic()
    try:
        with ThreadPoolExecutor(max_workers=MAX_PARALLEL) as pool:
            in_flight = set()
            for offset, method, path in schedule:
                delay = started_at + offset - monotonic()
                if delay > 0:
                    sleep(delay)
                if monotonic() - started_at >= DURATION:
                    break
                in_flight = {task for task in in_flight if not task.done()}
                if len(in_flight) < MAX_PARALLEL:
                    in_flight.add(pool.submit(_send, method, path))
    finally:
        _active.release()


def _send(method, path):
    conn = HTTPConnection("127.0.0.1", 8080, timeout=4)
    try:
        conn.request(method, path)
        conn.getresponse().read()
    except (OSError, HTTPException):
        # Если сервер перегружен, следующая отправка всё равно ограничена расписанием.
        pass
    finally:
        conn.close()
