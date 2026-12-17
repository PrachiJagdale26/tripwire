"""Create the Kafka topics declared in config.yaml (idempotent)."""

from __future__ import annotations

import logging

from confluent_kafka.admin import AdminClient, NewTopic

from tripwire.common.config import KafkaConfig

log = logging.getLogger(__name__)


def desired_topics(cfg: KafkaConfig) -> list[NewTopic]:
    return [
        NewTopic(name, num_partitions=cfg.partitions_for(name), replication_factor=1)
        for name in cfg.topics
    ]


def ensure_topics(cfg: KafkaConfig, timeout_s: float = 30.0) -> list[str]:
    """Create missing topics; return the names that were created."""
    admin = AdminClient({"bootstrap.servers": cfg.bootstrap})
    existing = set(admin.list_topics(timeout=timeout_s).topics)
    missing = [t for t in desired_topics(cfg) if t.topic not in existing]
    if not missing:
        return []
    for name, fut in admin.create_topics(missing, operation_timeout=timeout_s).items():
        fut.result()
        log.info("created topic %s", name)
    return [t.topic for t in missing]
