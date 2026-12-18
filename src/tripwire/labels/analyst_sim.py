"""Analyst simulator: works the REVIEW queue under a fixed hourly capacity.

Reviews are taken highest score first. An analyst's verdict is noisy: fraud is confirmed
with `fraud_detect_rate`, a legit txn is wrongly called fraud with `false_alarm_rate`.
The "investigation" uses the simulator's ground truth (`attacks` topic), as a human
would use phone calls and evidence; the model never sees it. Reviews not reached within
`sla_s` expire unlabelled. Verdicts go to `analyst_reviews`.
"""

from __future__ import annotations

import heapq
import json
import logging
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any

import numpy as np
from confluent_kafka import Consumer, Producer
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from tripwire.common.config import AnalystConfig, get_config
from tripwire.common.log import setup_logging
from tripwire.common.schemas import dumps

log = logging.getLogger("tripwire.analyst")

QUEUE = Gauge("tripwire_analyst_queue_depth", "REVIEW decisions waiting for an analyst")
CAPACITY = Gauge("tripwire_analyst_capacity_per_hour", "Configured analyst capacity")
REVIEWS = Counter("tripwire_analyst_reviews_total", "Reviews", ["outcome"])
WAIT = Histogram(
    "tripwire_analyst_wait_seconds",
    "Decision -> review",
    buckets=(5, 15, 30, 60, 120, 300, 600, 900, 1800),
)


@dataclass(order=True)
class _Item:
    neg_score: float
    decided_ms: int
    decision: dict[str, Any] = field(compare=False)


class ReviewQueue:
    """Pure queue logic (no Kafka): add REVIEW decisions, work them at capacity."""

    def __init__(self, cfg: AnalystConfig, seed: int = 0) -> None:
        self.cfg = cfg
        self.heap: list[_Item] = []
        self.budget = 0.0
        self.rng = np.random.default_rng(seed)

    def add(self, d: dict[str, Any], decided_ms: int) -> None:
        heapq.heappush(self.heap, _Item(-float(d["score"]), decided_ms, d))

    def expire(self, now_ms: int) -> int:
        cutoff = now_ms - self.cfg.sla_s * 1000
        keep = [i for i in self.heap if i.decided_ms >= cutoff]
        expired = len(self.heap) - len(keep)
        if expired:
            heapq.heapify(keep)
            self.heap = keep
        return expired

    def work(self, now_ms: int, dt_s: float, is_attack: Any) -> list[dict[str, Any]]:
        """Spend dt_s of analyst time; returns verdicts. is_attack(txn_id) -> bool."""
        self.budget = min(self.budget + self.cfg.capacity_per_hour / 3600 * dt_s, 50.0)
        out = []
        while self.budget >= 1 and self.heap:
            if self.heap[0].decided_ms > now_ms - self.cfg.min_review_s * 1000:
                break  # a review takes a moment; also lets ground truth arrive first
            item = heapq.heappop(self.heap)
            if item.decided_ms < now_ms - self.cfg.sla_s * 1000:
                continue  # expired; counted by expire()
            self.budget -= 1
            d = item.decision
            fraud = bool(is_attack(d["txn_id"]))
            p = self.cfg.fraud_detect_rate if fraud else self.cfg.false_alarm_rate
            out.append(
                {
                    "txn_id": d["txn_id"],
                    "card_id": d["card_id"],
                    "amount": d["amount"],
                    "score": d["score"],
                    "model_version": d["model_version"],
                    "event_ts_ms": d["event_ts_ms"],
                    "decided_ts_ms": item.decided_ms,
                    "reviewed_ts_ms": now_ms,
                    "is_fraud": bool(self.rng.random() < p),
                }
            )
        if not self.heap:
            self.budget = min(self.budget, 1.0)  # idle analysts do not bank hours
        return out


def main() -> None:
    setup_logging()
    cfg = get_config()
    start_http_server(cfg.analysts.metrics_port)
    CAPACITY.set(cfg.analysts.capacity_per_hour)
    consumer = Consumer(
        {
            "bootstrap.servers": cfg.kafka.bootstrap,
            "group.id": "analyst-sim",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe(["decisions", "attacks"])
    producer = Producer({"bootstrap.servers": cfg.kafka.bootstrap})
    q = ReviewQueue(cfg.analysts, cfg.simulator.seed)
    truth: OrderedDict[str, str] = OrderedDict()  # txn_id -> attack_type, bounded
    last, last_sweep = time.monotonic(), 0.0
    while True:
        for m in consumer.consume(500, timeout=0.2):
            if m.error():
                continue
            try:
                ev = json.loads(m.value())
            except ValueError:
                continue
            if m.topic() == "attacks":
                truth[ev["txn_id"]] = ev["attack_type"]
                while len(truth) > 2_000_000:
                    truth.popitem(last=False)
            elif ev.get("decision") == "REVIEW":
                q.add(ev, int(time.time() * 1000))
        now = time.monotonic()
        now_ms = int(time.time() * 1000)
        if now - last_sweep > 10:
            REVIEWS.labels("expired").inc(q.expire(now_ms))
            last_sweep = now
        for v in q.work(now_ms, now - last, lambda t: t in truth):
            producer.produce("analyst_reviews", dumps(v), key=v["card_id"])
            REVIEWS.labels("fraud" if v["is_fraud"] else "legit").inc()
            WAIT.observe((v["reviewed_ts_ms"] - v["decided_ts_ms"]) / 1000)
        last = now
        QUEUE.set(len(q.heap))
        producer.poll(0)


if __name__ == "__main__":
    main()
