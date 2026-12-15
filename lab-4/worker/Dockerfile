FROM python:3.13.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /worker

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY worker.py setup_topic.py ./
COPY templates/ templates/

USER 10001:10001
EXPOSE 8081
CMD ["python", "worker.py"]
