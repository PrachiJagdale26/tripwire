"""Stream processor: transactions -> Redis primitives -> Feast online + parquet.

One thread owns the Kafka consumer and producer. Offsets are committed after the
primitives are written (at-least-once; replays are idempotent because ZSET members
and set adds are keyed by txn/card/device). Chargebacks feed the compromised-device
Bloom filter. Malformed transactions go to `transactions.dlq` with the reason.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from typing import Any

import redis
from confluent_kafka import Consumer, Message, Producer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from tripwire.common.config import Config, get_config
from tripwire.common.feast_store import get_store
from tripwire.common.log import setup_logging
from tripwire.common.schemas import MalformedEvent, parse_transaction
from tripwire.stream.primitives import Primitives
from tripwire.stream.sinks import ParquetSink, PushBuffer, compact

log = logging.getLogger("tripwire.stream")

EVENTS = Counter("tripwire_stream_events_total", "Events consumed", ["topic", "result"])
# A live signal, not a model feature: a Bloom filter has no history, so a training row
# cannot ask "was this device in the filter at txn - 1 ms?" (README, "Redis primitives").
COMPROMISED = Counter(
    "tripwire_compromised_device_txns_total",
    "Txns from a device already in the compromised-device Bloom filter (confirmed fraud)",
)
BATCH = Histogram(
    "tripwire_stream_batch_seconds",
    "Processing time per consumed batch",
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
)
E2E = Histogram(
    "tripwire_stream_event_age_seconds",
    "Event time to features-written time (per txn)",
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
LAG = Gauge(
    "tripwire_consumer_lag_messages",
    "High watermark minus position",
    ["group", "topic", "partition"],
)
GROUP = "stream-processor"


def feature_rows(txn: dict[str, Any], f: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    ts = txn["event_ts_ms"]
    vel = {
        k: f[k]
        for k in (
            "txn_count_1m",
            "txn_count_10m",
            "txn_count_1h",
            "txn_sum_1m",
            "txn_sum_10m",
            "txn_sum_1h",
            "distinct_merchants_1h",
        )
    }
    rows = [
        (
            "card_velocity",
            {"card_id": txn["card_id"], **vel, "velocity_as_of_ms": ts, "event_ts_ms": ts},
        ),
        (
            "device_graph",
            {
                "device_id": txn["device_id"],
                "cards_per_device_24h": f["cards_per_device_24h"],
                "event_ts_ms": ts,
            },
        ),
    ]
    if f["new_card_device"]:
        rows.append(
            (
                "card_device",
                {
                    "card_id": txn["card_id"],
                    "device_id": txn["device_id"],
                    "device_first_seen_ms": ts,
                    "event_ts_ms": ts,
                },
            )
        )
    return rows


class Processor:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.consumer = Consumer(
            {
                "bootstrap.servers": cfg.kafka.bootstrap,
                "group.id": GROUP,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "fetch.wait.max.ms": 20,
            }
        )
        self.consumer.subscribe(["transactions", "chargebacks"])
        self.dlq = Producer({"bootstrap.servers": cfg.kafka.bootstrap, "linger.ms": 10})
        self.prims = Primitives(
            redis.Redis(host=cfg.redis.host, port=cfg.redis.port), cfg.stream.ttl_s
        )
        self.prims.ensure_bloom()
        self.push = PushBuffer(get_store(cfg), cfg.stream.push_interval_ms)
        self.last_compact = time.monotonic()
        self.compactor: threading.Thread | None = None
        self.parquet = ParquetSink(Path(cfg.feast.data_dir) / "offline", cfg.stream.parquet_flush_s)
        self.last_lag = 0.0

    def compact(self) -> None:
        start = time.perf_counter()
        try:
            merged = compact(Path(self.cfg.feast.data_dir) / "offline")
        except Exception:
            log.exception("compaction failed; will retry next interval")
            return
        if merged:
            log.info("compacted %s in %.1fs", merged, time.perf_counter() - start)

    def to_dlq(self, msg: Message, reason: str) -> None:
        self.dlq.produce(
            "transactions.dlq",
            msg.value() or b"",
            key=msg.key(),
            headers={"error": reason, "source": f"{msg.topic()}/{msg.partition()}/{msg.offset()}"},
        )
        EVENTS.labels(msg.topic(), "dlq").inc()

    def handle(self, msgs: list[Message]) -> None:
        txns: list[dict[str, Any]] = []
        compromised: list[str] = []
        for msg in msgs:
            if msg.topic() == "chargebacks":
                try:
                    cb = json.loads(msg.value())
                    compromised.append(str(cb["device_id"]))
                    self.parquet.add(
                        "chargebacks",
                        {
                            **cb,
                            "event_ts_ms": cb["chargeback_ts_ms"],
                            "txn_ts_ms": cb["event_ts_ms"],
                        },
                    )
                    EVENTS.labels("chargebacks", "ok").inc()
                except (ValueError, KeyError, TypeError) as exc:
                    self.to_dlq(msg, f"bad chargeback: {exc}")
                continue
            try:
                txns.append(parse_transaction(msg.value()))
            except MalformedEvent as exc:
                self.to_dlq(msg, str(exc))
        self.prims.mark_compromised(compromised)
        if not txns:
            return
        feats = self.prims.apply(txns)
        COMPROMISED.inc(sum(self.prims.is_compromised([str(t["device_id"]) for t in txns])))
        now = time.time()
        for txn, f in zip(txns, feats, strict=True):
            for view, row in feature_rows(txn, f):
                self.push.add(view, row)
                self.parquet.add(view, row)
            self.parquet.add("transactions", dict(txn))
            E2E.observe(max(0.0, now - txn["event_ts_ms"] / 1000))
        EVENTS.labels("transactions", "ok").inc(len(txns))

    def export_lag(self) -> None:
        assigned = self.consumer.assignment()
        if not assigned:
            return
        for tp in self.consumer.position(assigned):
            _, high = self.consumer.get_watermark_offsets(
                TopicPartition(tp.topic, tp.partition), timeout=2, cached=True
            )
            if tp.offset >= 0:
                LAG.labels(GROUP, tp.topic, str(tp.partition)).set(max(0, high - tp.offset))

    def run(self) -> None:
        while True:
            msgs = self.consumer.consume(self.cfg.stream.batch_size, timeout=0.05)
            if msgs:
                start = time.perf_counter()
                self.handle(msgs)
                self.consumer.commit(asynchronous=True)
                BATCH.observe(time.perf_counter() - start)
            if self.push.due():
                self.push.flush()
            if self.parquet.due():
                self.parquet.flush()
            if time.monotonic() - self.last_compact > self.cfg.stream.compact_every_s and not (
                self.compactor and self.compactor.is_alive()
            ):
                # Off the hot loop: merging ~100 files takes seconds. It only touches
                # files older than a minute, so the sink keeps writing alongside it.
                self.last_compact = time.monotonic()
                self.compactor = threading.Thread(target=self.compact, daemon=True)
                self.compactor.start()
            self.dlq.poll(0)
            if time.monotonic() - self.last_lag > 5:
                self.last_lag = time.monotonic()
                self.export_lag()


def main() -> None:
    setup_logging()
    cfg = get_config()
    start_http_server(cfg.stream.metrics_port)
    log.info("stream processor starting")
    Processor(cfg).run()


if __name__ == "__main__":
    main()
