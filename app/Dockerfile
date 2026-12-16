FROM python:3.13.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

ARG WITH_KAFKA=0
ARG WITH_POSTGRES=0
COPY requirements.txt requirements-kafka.txt requirements-postgres.txt ./
RUN pip install --no-cache-dir -r requirements.txt \
    && if [ "$WITH_KAFKA" = "1" ]; then pip install --no-cache-dir -r requirements-kafka.txt; fi \
    && if [ "$WITH_POSTGRES" = "1" ]; then pip install --no-cache-dir -r requirements-postgres.txt; fi \
    && groupadd --gid 10001 techshop \
    && useradd --no-log-init --uid 10001 --gid techshop techshop \
    && install -d -o techshop -g techshop /var/log/techshop \
    && install -o techshop -g techshop -m 0644 /dev/null /var/log/techshop/requests.jsonl

COPY app.py telemetry.py experiments.py order_events.py postgres_store.py ./
COPY templates/ templates/
COPY static/ static/

USER 10001:10001
EXPOSE 8080
CMD ["gunicorn", "--bind", "0.0.0.0:8080", "--workers", "1", "--threads", "16", "app:app"]
