"""Применяет настройки топика из Compose при запуске стенда."""

import json
from os import environ

from confluent_kafka import KafkaError
from confluent_kafka.admin import AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, NewPartitions, NewTopic


def main():
    topic = environ["KAFKA_TOPIC"]
    desired = int(environ["KAFKA_TOPIC_PARTITIONS"])
    settings = {
        "cleanup.policy": "delete",
        "min.insync.replicas": "1",
        "retention.ms": environ["KAFKA_TOPIC_RETENTION_MS"],
        "retention.bytes": "33554432",
        "segment.ms": environ["KAFKA_TOPIC_SEGMENT_MS"],
        "segment.bytes": "8388608",
    }
    admin = AdminClient({"bootstrap.servers": environ["KAFKA_BOOTSTRAP_SERVERS"], "client.id": "topic-init"})
    metadata = admin.list_topics(timeout=10).topics.get(topic)
    if metadata is None or (metadata.error and metadata.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART):
        admin.create_topics([NewTopic(topic, desired, replication_factor=1, config=settings)], request_timeout=15)[topic].result()
        current = desired
    else:
        if metadata.error:
            raise RuntimeError(str(metadata.error))
        current = len(metadata.partitions)
        if current < desired:
            admin.create_partitions([NewPartitions(topic, desired)], request_timeout=15)[topic].result()
            current = desired
        resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
        for name, value in settings.items():
            resource.add_incremental_config(ConfigEntry(name, value, incremental_operation=AlterConfigOpType.SET))
        admin.incremental_alter_configs([resource], request_timeout=15)[resource].result()

    print(json.dumps({
        "event": "topic_configured", "topic": topic, "requested_partitions": desired,
        "actual_partitions": current, "decrease_ignored": desired < current, **settings,
    }))


if __name__ == "__main__":
    main()
