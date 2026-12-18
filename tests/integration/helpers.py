"""Shared helpers for integration tests (Kafka tails, Prometheus queries)."""

import time
import uuid

import httpx
from confluent_kafka import Consumer, TopicPartition

PROM = "http://localhost:9090"


def prom_value(query: str) -> float | None:
    result = prom(query)
    return float(result[0]["value"][1]) if result else None


def prom(query: str) -> list[dict]:
    return httpx.get(f"{PROM}/api/v1/query", params={"query": query}, timeout=5).json()["data"][
        "result"
    ]


def tail_consumer(cfg, topic: str) -> Consumer:
    c = Consumer(
        {
            "bootstrap.servers": cfg.kafka.bootstrap,
            "group.id": f"test-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    tps = []
    for p in parts:
        _, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        tps.append(TopicPartition(topic, p, high))
    c.assign(tps)
    return c


def drain(c: Consumer, seconds: float) -> list:
    out, end = [], time.time() + seconds
    while time.time() < end:
        out += [m for m in c.consume(500, timeout=0.5) if not m.error()]
    return out
