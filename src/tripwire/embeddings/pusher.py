"""Embedding pusher: transactions -> GRU state per card -> Feast (online + parquet).

Off the scoring path: its own consumer group, so the scorer never waits for it. For each
consumed batch it takes every card's state before the txn (in memory; on a cache miss,
from the Feast online store, which holds the state after the card's last txn), steps the
numpy GRU cell, and buffers the new state. Every `flush_ms` it pushes the latest state
per card online, then lands the same rows in parquet stamped with the push time: the
moment the scorer could first see them. Training joins on that time, so it never sees
a state the scorer could not have had (results/phase6.md).

Txns are keyed by card in Kafka, so one card's txns arrive in order within a partition.
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any

import numpy as np
from confluent_kafka import Consumer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from tripwire.common.config import Config, get_config
from tripwire.common.feast_store import get_store
from tripwire.common.log import setup_logging
from tripwire.common.schemas import MalformedEvent, parse_transaction
from tripwire.embeddings.model import HIDDEN, NumpyGRU, load, tokens
from tripwire.stream.sinks import ParquetSink, PushBuffer

log = logging.getLogger("tripwire.embeddings.pusher")
GROUP = "embedding-pusher"  # + "-<version>": a new model starts a new group
EMB = [f"emb_{i}" for i in range(HIDDEN)]

TXNS = Counter("tripwire_embedding_txns_total", "Txns folded into card states")
MISSES = Counter(
    "tripwire_embedding_state_misses_total", "Cards fetched from the online store", ["found"]
)
STEP = Histogram(
    "tripwire_embedding_batch_seconds", "GRU step time per consumed batch",
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1),
)  # fmt: skip
VISIBLE = Histogram(
    "tripwire_embedding_visible_seconds", "Txn event time -> its state pushed online",
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 1.5, 2, 3, 5, 10, 30),
)  # fmt: skip
VERSION = Gauge("tripwire_embedding_model_info", "Embedding model in use", ["version"])


class States:
    """Card -> (state after its last txn, that txn's time). Misses read Feast online."""

    def __init__(self, store: Any) -> None:
        self.store = store
        self.h: dict[str, np.ndarray] = {}
        self.last_ts: dict[str, float] = {}

    def prefetch(self, cards: list[str]) -> None:
        missing = list(dict.fromkeys(c for c in cards if c not in self.h))
        if not missing:
            return
        got = self.store.get_online_features(
            features=[f"card_embedding:{c}" for c in [*EMB, "embedding_as_of_ms"]],
            entity_rows=[{"card_id": c} for c in missing],
        ).to_dict()
        for i, c in enumerate(missing):
            asof = got["embedding_as_of_ms"][i]
            if asof is None:
                self.h[c], self.last_ts[c] = np.zeros(HIDDEN, "float32"), float("nan")
                MISSES.labels("no").inc()
            else:
                self.h[c] = np.array([got[k][i] for k in EMB], "float32")
                self.last_ts[c] = float(asof)
                MISSES.labels("yes").inc()


def fold_batch(gru: NumpyGRU, states: States, txns: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Step every txn in order; a card with several txns in the batch is stepped once
    per txn (position k of every card at a time). Txns at or before the card's state
    time are skipped. Returns one row per card: its latest state."""
    by_pos: list[list[int]] = []
    seen: dict[str, int] = {}
    for i, t in enumerate(txns):
        k = seen.get(t["card_id"], 0)
        seen[t["card_id"]] = k + 1
        if k == len(by_pos):
            by_pos.append([])
        by_pos[k].append(i)
    latest: dict[str, dict[str, Any]] = {}
    for idx in by_pos:
        # Already folded (the seed, or a replayed message): the state is past this txn.
        batch = [
            t
            for t in (txns[i] for i in idx)
            if not t["event_ts_ms"] <= states.last_ts[t["card_id"]]
        ]
        if not batch:
            continue
        cards = [t["card_id"] for t in batch]
        h = np.stack([states.h[c] for c in cards])
        ts = np.array([t["event_ts_ms"] for t in batch], "float64")
        prev = np.array([states.last_ts[c] for c in cards], "float64")
        tok = tokens([t["mcc"] for t in batch], [t["amount"] for t in batch], ts, prev)
        new = gru.step(tok, h)
        for j, c in enumerate(cards):
            states.h[c], states.last_ts[c] = new[j], ts[j]
            latest[c] = {"card_id": c, **dict(zip(EMB, new[j].tolist(), strict=True)),
                         "embedding_as_of_ms": int(ts[j])}  # fmt: skip
    return list(latest.values())


class Pusher:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        root = Path(cfg.training.models_dir) / "embeddings"
        gru = None
        while gru is None:
            gru = load(root)
            if gru is None:
                log.info("no embedding model yet (make embeddings); retrying in 30 s")
                time.sleep(30)
        self.gru: NumpyGRU = gru
        VERSION.labels(gru.version).set(1)
        self.store = get_store(cfg)
        self.states = States(self.store)
        self.pending: dict[str, dict[str, Any]] = {}
        self.flush_s = cfg.embeddings.flush_ms / 1000
        self.last_flush = time.monotonic()
        self.parquet = ParquetSink(Path(cfg.feast.data_dir) / "offline", cfg.stream.parquet_flush_s)
        self.push = PushBuffer(self.store, cfg.embeddings.flush_ms)
        self.consumer = Consumer({
            "bootstrap.servers": cfg.kafka.bootstrap, "group.id": f"{GROUP}-{gru.version}",
            "enable.auto.commit": False, "auto.offset.reset": "latest",
        })  # fmt: skip
        # Rewind to just before the seed: txns the offline store had not flushed when
        # `make embeddings` ran are replayed; fold_batch skips the ones already in a state.
        meta = json.loads((root / gru.version / "meta.json").read_text())
        self.replay_from_ms: int = int(meta.get("seeded_until_ms", time.time() * 1000)) - 120_000
        self.consumer.subscribe(["transactions"], on_assign=self.on_assign)
        self.last_lag = 0.0
        # Same name as the other consumers' lag gauge (one dashboard panel, by group);
        # created here, not at import, so tests can import this module alongside them.
        self.lag = Gauge("tripwire_consumer_lag_messages", "High watermark minus position",
                         ["group", "topic", "partition"])  # fmt: skip

    def on_assign(self, consumer: Consumer, parts: list[TopicPartition]) -> None:
        """A version's group with no committed offset starts at its seed (minus 2 min);
        after that, restarts resume from the commit like any consumer."""
        committed = consumer.committed(parts, timeout=10)
        fresh = [p for p in committed if p.offset < 0]
        if not fresh:
            return
        want = [TopicPartition(p.topic, p.partition, self.replay_from_ms) for p in fresh]
        found = {(p.topic, p.partition): p for p in consumer.offsets_for_times(want, timeout=10)}
        log.info(
            "no commit yet: replaying from %d ms on %d partitions", self.replay_from_ms, len(fresh)
        )
        consumer.assign([found.get((p.topic, p.partition), p) for p in committed])

    def flush(self) -> None:
        self.last_flush = time.monotonic()
        if not self.pending:
            return
        rows = list(self.pending.values())
        for r in rows:
            self.push.add("card_embedding", {**r, "event_ts_ms": r["embedding_as_of_ms"]})
        self.push.flush()
        visible_ms = int(time.time() * 1000)  # online now: this is when the scorer can see it
        for r in rows:
            self.parquet.add("card_embedding", {**r, "event_ts_ms": visible_ms})
            VISIBLE.observe(max(0.0, (visible_ms - r["embedding_as_of_ms"]) / 1000))
        self.pending.clear()
        self.consumer.commit(asynchronous=True)

    def run(self) -> None:
        while True:
            msgs = self.consumer.consume(2000, timeout=0.05)
            txns = []
            for m in msgs:
                if m.error():
                    continue
                try:
                    txns.append(parse_transaction(m.value()))
                except MalformedEvent:
                    continue  # the stream processor routes these to the DLQ
            if txns:
                start = time.perf_counter()
                self.states.prefetch([t["card_id"] for t in txns])
                for r in fold_batch(self.gru, self.states, txns):
                    self.pending[r["card_id"]] = r
                STEP.observe(time.perf_counter() - start)
                TXNS.inc(len(txns))
            if time.monotonic() - self.last_flush >= self.flush_s:
                self.flush()
            if self.parquet.due():
                self.parquet.flush()
            if time.monotonic() - self.last_lag > 5:
                self.last_lag = time.monotonic()
                self.export_lag()

    def export_lag(self) -> None:
        assigned = self.consumer.assignment()
        for tp in self.consumer.position(assigned) if assigned else []:
            _, high = self.consumer.get_watermark_offsets(
                TopicPartition(tp.topic, tp.partition), timeout=2, cached=True
            )
            if tp.offset >= 0:
                self.lag.labels(f"{GROUP}-{self.gru.version}", tp.topic, str(tp.partition)).set(
                    max(0, high - tp.offset)
                )


def main() -> None:
    setup_logging()
    cfg = get_config()
    start_http_server(cfg.embeddings.metrics_port)
    Pusher(cfg).run()


if __name__ == "__main__":
    main()
