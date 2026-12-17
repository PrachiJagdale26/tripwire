"""Skeleton health probe.

Every interval it round-trips a message through Kafka, writes/reads Redis (including
a RedisBloom command, proving the module is loaded), and upserts a heartbeat row in
Postgres. It exports:

  tripwire_dependency_up{dependency}              1/0
  tripwire_dependency_check_seconds{dependency}   histogram of check latency
  tripwire_kafka_topic_present{topic}             1/0 for every topic in config.yaml

It stays in the stack as a synthetic check for the SRE dashboard.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from collections.abc import Callable

import psycopg
import redis
from confluent_kafka import Consumer, Producer, TopicPartition
from prometheus_client import Gauge, Histogram, start_http_server

from tripwire.common.config import Config, get_config
from tripwire.common.log import setup_logging

log = logging.getLogger("tripwire.probe")

UP = Gauge("tripwire_dependency_up", "Dependency reachable (1) or not (0)", ["dependency"])
LAT = Histogram(
    "tripwire_dependency_check_seconds",
    "Latency of one probe check",
    ["dependency"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)
TOPIC = Gauge("tripwire_kafka_topic_present", "Topic from config exists", ["topic"])

PROBE_TOPIC = "probe"


class KafkaEcho:
    """Keeps a consumer polling in a background thread (as real services do) so a
    produce→consume round trip measures Kafka, not an idle consumer waking up."""

    def __init__(self, bootstrap: str) -> None:
        self.producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 0})
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": "probe",  # required by the client; offsets are never committed
                "enable.auto.commit": False,
            }
        )
        self._seen: dict[bytes, threading.Event] = {}
        self._lock = threading.Lock()
        self.ready = threading.Event()
        threading.Thread(target=self._run, daemon=True, name="kafka-echo").start()

    def _run(self) -> None:
        # Only this thread touches the consumer. Assign the single probe partition at its
        # current end: every token produced after this is guaranteed to be read, with no
        # group rebalance or lazy offset reset involved.
        _, high = self.consumer.get_watermark_offsets(TopicPartition(PROBE_TOPIC, 0), timeout=10)
        self.consumer.assign([TopicPartition(PROBE_TOPIC, 0, high)])
        self.ready.set()
        while True:
            msg = self.consumer.poll(0.1)
            if msg is None or msg.error():
                continue
            with self._lock:
                event = self._seen.get(msg.value())
            if event:
                event.set()

    def round_trip(self, timeout_s: float = 5.0) -> None:
        if not self.ready.wait(timeout_s):
            raise TimeoutError("consumer not assigned yet")
        token = uuid.uuid4().hex.encode()
        event = threading.Event()
        with self._lock:
            self._seen[token] = event
        try:
            self.producer.produce(PROBE_TOPIC, value=token)
            self.producer.flush(timeout_s)
            if not event.wait(timeout_s):
                raise TimeoutError(f"probe message not consumed within {timeout_s}s")
        finally:
            with self._lock:
                self._seen.pop(token, None)

    def topics(self) -> set[str]:
        # The consumer belongs to the echo thread; confluent-kafka clients are not safe to
        # share across threads, so metadata goes through the (main-thread) producer.
        return set(self.producer.list_topics(timeout=5).topics)


class Probe:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.kafka = KafkaEcho(cfg.kafka.bootstrap)
        self.redis = redis.Redis(host=cfg.redis.host, port=cfg.redis.port, socket_timeout=2)

    def check_kafka(self) -> None:
        self.kafka.round_trip()

    def check_topics(self) -> None:
        present = self.kafka.topics()
        for name in self.cfg.kafka.topics:
            TOPIC.labels(name).set(1 if name in present else 0)

    def check_redis(self) -> None:
        key = "fp:probe:bloom"
        self.redis.execute_command("BF.ADD", key, "probe")
        if not self.redis.execute_command("BF.EXISTS", key, "probe"):
            raise RuntimeError("bloom filter lookup failed")
        self.redis.expire(key, 60)

    def check_postgres(self) -> None:
        with psycopg.connect(self.cfg.postgres.dsn(), connect_timeout=3) as conn:
            conn.execute(
                "INSERT INTO service_heartbeat(service, last_seen) VALUES ('probe', now())"
                " ON CONFLICT (service) DO UPDATE SET last_seen = excluded.last_seen"
            )

    def run_once(self) -> None:
        checks: dict[str, Callable[[], None]] = {
            "kafka": self.check_kafka,
            "redis": self.check_redis,
            "postgres": self.check_postgres,
        }
        try:
            self.check_topics()  # metadata only: not part of the latency histogram
        except Exception as exc:  # noqa: BLE001
            log.warning("topic listing failed: %s", exc)
        for name, check in checks.items():
            start = time.perf_counter()
            try:
                check()
                UP.labels(name).set(1)
            except Exception as exc:  # noqa: BLE001 - a failed probe is a metric, not a crash
                UP.labels(name).set(0)
                log.warning("%s check failed: %s", name, exc)
            finally:
                LAT.labels(name).observe(time.perf_counter() - start)


def main() -> None:
    setup_logging()
    cfg = get_config()
    start_http_server(cfg.probe.metrics_port)
    probe = Probe(cfg)
    log.info("probe running, metrics on :%d", cfg.probe.metrics_port)
    while True:
        probe.run_once()
        time.sleep(cfg.probe.interval_s)


if __name__ == "__main__":
    main()
