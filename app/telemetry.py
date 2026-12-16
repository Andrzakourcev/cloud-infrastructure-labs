"""Метрики, журнал запросов и OpenTelemetry для Flask."""

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

from flask import Response, g, request
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Status, StatusCode
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest

registry = CollectorRegistry()
labels = ("endpoint", "method")
requests = Counter("techshop_http_requests", "Обработанные HTTP-запросы.", labels, registry=registry)
errors = Counter("techshop_http_errors", "Ответы HTTP 5xx.", labels, registry=registry)
duration = Histogram(
    "techshop_http_request_duration_seconds",
    "Длительность HTTP-запроса в секундах.",
    labels,
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5),
    registry=registry,
)

tracer = trace.get_tracer(__name__)
logger = logging.getLogger("techshop.requests")
logger.setLevel(logging.INFO)
logger.propagate = False
excluded = {"/metrics", "/healthz", "/readyz", "/orders/load", "/internal/alerts"}
methods = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
service_name = "techshop-api"


def configure(app):
    logger.addHandler(logging.StreamHandler(sys.stdout))
    log_file = os.environ.get("TECHSHOP_LOG_FILE")
    if log_file:
        handler = RotatingFileHandler(log_file, maxBytes=5_000_000, backupCount=2, encoding="utf-8")
        logger.addHandler(handler)

    endpoint = os.environ.get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
    if endpoint or os.environ.get("TECHSHOP_LOG_TRACE_IDS") == "true":
        provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
        if endpoint:
            provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
        trace.set_tracer_provider(provider)
        FlaskInstrumentor().instrument_app(
            app,
            tracer_provider=provider,
            excluded_urls=r"/(metrics|healthz|readyz|internal/alerts|orders/load)(\?.*)?$,/static/",
        )

    for rule in app.url_map.iter_rules():
        if rule.rule in excluded or rule.endpoint == "static":
            continue
        for method in rule.methods - {"HEAD", "OPTIONS"}:
            for metric in (requests, errors, duration):
                metric.labels(rule.rule, method)

    app.before_request(start_timer)
    app.after_request(record_response)


def start_timer():
    g.started_at = time.perf_counter()


def record_response(response):
    rule = request.url_rule
    if request.path in excluded or request.path.startswith("/static/"):
        return response

    endpoint = rule.rule if rule else "unmatched"
    method = request.method if request.method in methods else "OTHER"
    elapsed = time.perf_counter() - g.started_at
    status_code = response.status_code
    requests.labels(endpoint, method).inc()
    duration.labels(endpoint, method).observe(elapsed)
    if status_code >= 500:
        errors.labels(endpoint, method).inc()
        trace.get_current_span().set_status(Status(StatusCode.ERROR))

    trace_id = active_trace_id()
    if trace_id:
        response.headers["X-Trace-Id"] = trace_id
    log_record(
        level="ERROR" if status_code >= 500 else "INFO",
        message=getattr(g, "log_message", "http_request"),
        endpoint=endpoint,
        status_code=status_code,
        trace_id=trace_id,
        method=method,
        duration_ms=round(elapsed * 1000, 2),
    )
    return response


def active_trace_id():
    context = trace.get_current_span().get_span_context()
    return f"{context.trace_id:032x}" if context.is_valid else None


def log_record(*, level, message, endpoint, status_code, trace_id=None, **extra):
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "level": level,
        "message": message,
        "endpoint": endpoint,
        "status_code": status_code,
        "trace_id": trace_id,
        **extra,
    }
    logger.log(getattr(logging, level), json.dumps(record, ensure_ascii=False))


def metrics():
    return Response(generate_latest(registry), content_type=CONTENT_TYPE_LATEST)
