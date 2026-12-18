"""Scorer: transactions -> decisions (Kafka) + decision log (Postgres).

One thread owns the Kafka consumer and producer and scores in micro-batches: it blocks
for the first message, then takes whatever else is already waiting (up to max_batch),
so batches form only under backlog and an idle stream is scored one txn at a time.
The champion model is reloaded when models/registry.json changes (deploy annotation).
A FastAPI app serves /health, /model and POST /score (dry run: not logged, not produced).
"""

from __future__ import annotations

import logging
import threading
import time
from pathlib import Path
from typing import Any

import uvicorn
from confluent_kafka import Consumer, Producer, TopicPartition
from fastapi import FastAPI, HTTPException
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from tripwire.common.config import Config, get_config
from tripwire.common.feast_store import get_store
from tripwire.common.grafana import annotate
from tripwire.common.log import setup_logging
from tripwire.common.schemas import MalformedEvent, dumps, parse_transaction
from tripwire.model import registry
from tripwire.scorer.core import score_batch
from tripwire.scorer.decision_log import DecisionLog, to_row

log = logging.getLogger("tripwire.scorer")
GROUP = "scorer"

LAT_BUCKETS = (0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.03, 0.05, 0.075, 0.1, 0.25, 1)
LATENCY = Histogram(
    "tripwire_scorer_latency_seconds",
    "Per txn: read from Kafka -> decision produced (the scoring SLA, budget 50 ms)",
    buckets=LAT_BUCKETS,
)
E2E = Histogram(
    "tripwire_decision_e2e_seconds",
    "Per txn: event time -> decision produced (includes Kafka transit and queueing)",
    buckets=(*LAT_BUCKETS[:-1], 0.5, 1, 2.5, 5, 10, 30),
)
BATCH = Histogram(
    "tripwire_scorer_batch_size", "Txns per scored batch", buckets=(1, 2, 5, 10, 25, 50, 100, 200)
)
DECISIONS = Counter("tripwire_decisions_total", "Decisions", ["decision", "model_version"])
SCORE = Histogram(
    "tripwire_score",
    "Model score distribution",
    buckets=(0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 0.99, 1.0),
)
MALFORMED = Counter("tripwire_scorer_malformed_total", "Unparseable txns skipped (DLQ'd upstream)")
MODEL_INFO = Gauge(
    "tripwire_model_info", "Serving model (value 1)", ["role", "version", "review", "block"]
)
LAG = Gauge(
    "tripwire_consumer_lag_messages",
    "High watermark minus position",
    ["group", "topic", "partition"],
)
ERRORS = Counter("tripwire_scorer_errors_total", "Batches that failed to score", ["stage"])


class Champion:
    """The serving model, reloaded when the registry's champion pointer changes."""

    def __init__(self, root: Path, grafana: Any) -> None:
        self.root, self.grafana = root, grafana
        self.model: registry.LoadedModel | None = None
        self.mtime = 0.0

    def refresh(self) -> registry.LoadedModel | None:
        p = self.root / "registry.json"
        if not p.exists() or p.stat().st_mtime == self.mtime:
            return self.model
        self.mtime = p.stat().st_mtime
        version = registry.pointers(self.root).get("champion")
        if version and (self.model is None or self.model.version != version):
            old = self.model.version if self.model else None
            self.model = registry.load(self.root, version)
            MODEL_INFO.clear()
            t = self.model.thresholds
            MODEL_INFO.labels("champion", version, f"{t.review:.4f}", f"{t.block:.4f}").set(1)
            log.info("serving %s (review >= %.4f, block >= %.4f)", version, t.review, t.block)
            try:
                annotate(self.grafana, f"Scorer serving {version} (was {old})", "deploy", [version])
            except Exception as exc:  # noqa: BLE001
                log.warning("deploy annotation failed: %s", exc)
        return self.model


def export_lag(consumer: Consumer) -> None:
    assigned = consumer.assignment()
    for tp in consumer.position(assigned) if assigned else []:
        _, high = consumer.get_watermark_offsets(
            TopicPartition(tp.topic, tp.partition), timeout=2, cached=True
        )
        if tp.offset >= 0:
            LAG.labels(GROUP, tp.topic, str(tp.partition)).set(max(0, high - tp.offset))


def run_consumer(cfg: Config, champion: Champion) -> None:
    while champion.refresh() is None:
        log.warning("no champion model yet (run `make train`); retrying in 10 s")
        time.sleep(10)
    store = get_store(cfg)
    dlog = DecisionLog(cfg.postgres.dsn(), cfg.scorer.log_flush_s)
    dlog.start()
    producer = Producer({"bootstrap.servers": cfg.kafka.bootstrap, "linger.ms": 2})
    consumer = Consumer(
        {
            "bootstrap.servers": cfg.kafka.bootstrap,
            "group.id": GROUP,
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
            "fetch.wait.max.ms": 5,
        }
    )
    consumer.subscribe(["transactions"])
    last_check = 0.0
    while True:
        now = time.monotonic()
        if now - last_check > 5:
            champion.refresh()
            export_lag(consumer)
            last_check = now
        model = champion.model
        first = consumer.poll(0.5)
        if first is None:
            producer.poll(0)
            continue
        msgs = [first, *consumer.consume(num_messages=cfg.scorer.max_batch - 1, timeout=0)]
        consumed_ms = int(time.time() * 1000)
        start = time.perf_counter()
        txns = []
        for m in msgs:
            if m.error():
                continue
            try:
                txns.append(parse_transaction(m.value()))
            except MalformedEvent:
                MALFORMED.inc()
        if not txns or model is None:
            continue
        try:
            decisions, _ = score_batch(store, model, txns)
        except Exception:  # noqa: BLE001
            ERRORS.labels("score").inc()
            log.exception("scoring failed for a batch of %d", len(txns))
            continue
        for d in decisions:
            producer.produce("decisions", key=d["card_id"], value=dumps(d))
        producer.poll(0)
        decided_ms = int(time.time() * 1000)
        took = time.perf_counter() - start
        BATCH.observe(len(txns))
        for d in decisions:
            LATENCY.observe(took)
            E2E.observe(max(decided_ms - d["event_ts_ms"], 0) / 1000)
            SCORE.observe(d["score"])
            DECISIONS.labels(d["decision"], d["model_version"]).inc()
            dlog.put(to_row(d, consumed_ms, decided_ms))


def create_app(cfg: Config, champion: Champion) -> FastAPI:
    app = FastAPI(title="Tripwire scorer")
    store_lock = threading.Lock()
    state: dict[str, Any] = {}

    @app.get("/health")
    def health() -> dict[str, Any]:
        m = champion.model
        return {"ok": m is not None, "model_version": m.version if m else None}

    @app.get("/model")
    def model_info() -> dict[str, Any]:
        m = champion.refresh()
        if m is None:
            raise HTTPException(503, "no champion model in the registry")
        keep = ("version", "created_at", "git_commit", "features", "thresholds", "metrics")
        return {k: m.manifest.get(k) for k in keep}

    @app.post("/score")
    def score(txn: dict[str, Any]) -> dict[str, Any]:
        m = champion.model
        if m is None:
            raise HTTPException(503, "no champion model in the registry")
        try:
            parsed = parse_transaction(dumps(txn))
        except MalformedEvent as exc:
            raise HTTPException(422, str(exc)) from exc
        with store_lock:  # one FeatureStore for the API, separate from the Kafka loop's
            if "store" not in state:
                state["store"] = get_store(cfg)
            out, timings = score_batch(state["store"], m, [parsed])
        return {**out[0], "stage_ms": {k: round(v * 1000, 3) for k, v in timings.items()}}

    return app


def main() -> None:
    setup_logging()
    cfg = get_config()
    start_http_server(cfg.scorer.metrics_port)
    champion = Champion(Path(cfg.training.models_dir), cfg.grafana)
    threading.Thread(target=run_consumer, args=(cfg, champion), daemon=True).start()
    uvicorn.run(create_app(cfg, champion), host="0.0.0.0", port=cfg.scorer.api_port)


if __name__ == "__main__":
    main()
