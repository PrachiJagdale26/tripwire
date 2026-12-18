"""Scorer: transactions -> decisions (Kafka) + decision log (Postgres).

One thread owns the Kafka consumer and producer and scores in micro-batches: it blocks
for the first message, then takes whatever else is already waiting (up to max_batch),
so batches form only under backlog and an idle stream is scored one txn at a time.
The model is reloaded when models/registry.json changes (deploy annotation).
A FastAPI app serves /health, /model and POST /score (dry run: not logged, not produced).

`--role challenger` runs the same code as the shadow scorer: its own consumer group,
the registry's challenger, decisions logged to `shadow_decisions` only, never produced,
no fallback (a shadow that cannot fetch features simply skips the batch).

The champion also keeps the rules fallback state, watches the stream processor's lag
(stale features) and reports PSI drift of live traffic against its deployment baseline.
"""

from __future__ import annotations

import argparse
import json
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
from tripwire.monitoring.drift import Baseline, DriftWindow
from tripwire.scorer import fallback
from tripwire.scorer.core import Fetcher, score_batch
from tripwire.scorer.decision_log import DecisionLog, to_row

log = logging.getLogger("tripwire.scorer")
ROLES = {  # role -> (consumer group, decision log table)
    "champion": ("scorer", "decisions"),
    "challenger": ("shadow-scorer", "shadow_decisions"),
}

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
DEGRADED = Counter(
    "tripwire_degraded_decisions_total", "Decisions made in a degraded mode", ["reason"]
)
STALE = Gauge("tripwire_scorer_features_stale", "1 while the stream processor is behind")
SP_LAG = Gauge(
    "tripwire_scorer_seen_stream_lag_messages", "Stream processor lag, as the scorer sees it"
)
PSI = Gauge(
    "tripwire_feature_psi", "PSI of live traffic vs the model's deployment baseline", ["feature"]
)
BASELINE_READY = Gauge(
    "tripwire_drift_baseline_ready", "1 once the serving model's drift baseline is complete"
)


class Champion:
    """The serving model, reloaded when the registry's pointer for `role` changes."""

    def __init__(self, root: Path, grafana: Any, role: str = "champion") -> None:
        self.root, self.grafana, self.role = root, grafana, role
        self.model: registry.LoadedModel | None = None
        self.mtime = 0.0

    def refresh(self) -> registry.LoadedModel | None:
        p = self.root / "registry.json"
        if not p.exists() or p.stat().st_mtime == self.mtime:
            return self.model
        self.mtime = p.stat().st_mtime
        version = registry.pointers(self.root).get(self.role)
        if version is None and self.model is not None and self.role == "challenger":
            log.info("challenger %s retired", self.model.version)
            self.model = None
            MODEL_INFO.clear()
        if version and (self.model is None or self.model.version != version):
            old = self.model.version if self.model else None
            self.model = registry.load(self.root, version)
            MODEL_INFO.clear()
            t = self.model.thresholds
            MODEL_INFO.labels(self.role, version, f"{t.review:.4f}", f"{t.block:.4f}").set(1)
            log.info("%s %s (review >= %.4f, block >= %.4f)", self.role, version, t.review, t.block)
            what = "Scorer serving" if self.role == "champion" else "Shadow scoring challenger"
            try:
                annotate(self.grafana, f"{what} {version} (was {old})", "deploy", [version])
            except Exception as exc:  # noqa: BLE001
                log.warning("deploy annotation failed: %s", exc)
        return self.model


class StaleWatch:
    """Is the stream processor keeping up? Reads its committed offsets from Kafka (not
    Redis, which may be the thing that is slow) every few seconds, on its own thread."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.stale = False
        self.consumer = Consumer(
            {"bootstrap.servers": cfg.kafka.bootstrap, "group.id": "stream-processor"}
        )

    def lag(self) -> int:
        topic = "transactions"
        parts = self.consumer.list_topics(topic, timeout=5).topics[topic].partitions
        tps = [TopicPartition(topic, p) for p in parts]
        total = 0
        for tp in self.consumer.committed(tps, timeout=5):
            _, high = self.consumer.get_watermark_offsets(tp, timeout=5)
            total += max(0, high - tp.offset) if tp.offset >= 0 else 0
        return total

    def run(self) -> None:
        while True:
            try:
                lag = self.lag()
                SP_LAG.set(lag)
                self.stale = lag > self.cfg.scorer.stale_lag_messages
                STALE.set(int(self.stale))
            except Exception as exc:  # noqa: BLE001 - never kill the watcher
                log.warning("stale watch: %s", exc)
            time.sleep(2)


class DriftMonitor:
    """PSI of the last `window_s` of scored traffic against the serving model's baseline.

    The baseline is the first `baseline_s` of traffic the model scored, binned on the
    edges stored at training time and saved as models/<version>/drift_baseline.json, so
    a restart keeps it. Until it is complete no PSI is exported.
    """

    def __init__(self, window_s: int, baseline_s: int = 600, root: Path | None = None) -> None:
        self.window_s = window_s
        self.baseline_s = baseline_s
        self.root = root
        self.version: str | None = None
        self.window: DriftWindow | None = None
        self.baseline: Baseline | None = None
        self.last = 0.0

    def _path(self) -> Path | None:
        return self.root / str(self.version) / "drift_baseline.json" if self.root else None

    def for_model(self, model: registry.LoadedModel) -> DriftMonitor:
        if model.version != self.version:
            self.version = model.version
            self.window = self.baseline = None
            PSI.clear()
            path = self._path()
            ref = model.manifest.get("drift_reference")
            if path and path.exists():
                self.window = DriftWindow(json.loads(path.read_text()), self.window_s)
            elif ref:
                self.baseline = Baseline(ref, self.baseline_s, time.time())
            BASELINE_READY.set(int(self.window is not None))
            what = "baseline loaded" if self.window else f"collecting {self.baseline_s}s baseline"
            log.info("drift for %s: %s", self.version, what)
        return self

    def _finish_baseline(self) -> None:
        assert self.baseline is not None
        ref = self.baseline.reference()
        path = self._path()
        if path:
            try:
                path.write_text(json.dumps(ref) + "\n")
            except OSError as e:
                log.warning("could not save drift baseline: %s", e)
        self.window, self.baseline = DriftWindow(ref, self.window_s), None
        BASELINE_READY.set(1)
        log.info("drift baseline for %s complete", self.version)

    def __call__(self, x: Any, scores: Any) -> None:
        target = self.window.ref if self.window else self.baseline.edges if self.baseline else None
        if target is None:
            return
        now = time.time()
        cols = {c: x[c].to_numpy(dtype="float64") for c in target if c in x}
        cols["score"] = scores
        if self.baseline is not None:
            self.baseline.add(cols)
            if self.baseline.done(now):
                self._finish_baseline()
            return
        assert self.window is not None
        self.window.add(cols, now)
        if now - self.last > 15:
            self.last = now
            for k, v in self.window.psi().items():
                PSI.labels(k).set(round(v, 4))


def export_lag(consumer: Consumer, group: str) -> None:
    assigned = consumer.assignment()
    for tp in consumer.position(assigned) if assigned else []:
        _, high = consumer.get_watermark_offsets(
            TopicPartition(tp.topic, tp.partition), timeout=2, cached=True
        )
        if tp.offset >= 0:
            LAG.labels(group, tp.topic, str(tp.partition)).set(max(0, high - tp.offset))


def run_consumer(cfg: Config, champion: Champion, drift: DriftMonitor | None = None) -> None:
    role = champion.role
    group, table = ROLES[role]
    shadow = role == "challenger"
    while champion.refresh() is None:
        log.info("no %s model in the registry yet; retrying in 10 s", role)
        time.sleep(10)
    sc = cfg.scorer
    fetcher = Fetcher(get_store(cfg), sc.fetch_budget_ms / 1000, sc.breaker_trip_after,
                      sc.breaker_cooldown_s)  # fmt: skip
    # Warm up off the clock: the first Feast call loads the registry and opens Redis
    # connections (seconds); with a budget it would trip the breaker on every start.
    fetcher.fetch_unbudgeted([{"card_id": "c0000000", "device_id": "d00000000", "amount": 1.0,
                               "txn_ts_ms": int(time.time() * 1000)}])  # fmt: skip
    rules = None if shadow else fallback.RuleState()
    stale = None if shadow else StaleWatch(cfg)
    if stale:
        threading.Thread(target=stale.run, daemon=True, name="stale-watch").start()
    models = Path(cfg.training.models_dir)
    drift = drift or DriftMonitor(sc.drift_window_s, sc.drift_baseline_s, models)
    dlog = DecisionLog(cfg.postgres.dsn(), sc.log_flush_s, table)
    dlog.start()
    producer = Producer({"bootstrap.servers": cfg.kafka.bootstrap, "linger.ms": 2})
    consumer = Consumer(
        {
            "bootstrap.servers": cfg.kafka.bootstrap,
            "group.id": group,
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
            export_lag(consumer, group)
            last_check = now
        model = champion.model
        first = consumer.poll(0.5)
        if first is None:
            producer.poll(0)
            continue
        msgs = [first, *consumer.consume(num_messages=sc.max_batch - 1, timeout=0)]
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
        if rules is not None:
            for t in txns:
                rules.observe(t)
        if not txns or model is None:
            continue
        try:
            decisions, _ = score_batch(
                fetcher,
                model,
                txns,
                rules=rules,
                stale=bool(stale and stale.stale),
                monitor=None if shadow else drift.for_model(model),
            )
        except Exception:  # noqa: BLE001
            ERRORS.labels("score").inc()
            log.exception("scoring failed for a batch of %d", len(txns))
            continue
        if not shadow:
            for d in decisions:
                producer.produce("decisions", key=d["card_id"], value=dumps(d))
            producer.poll(0)
        decided_ms = int(time.time() * 1000)
        took = time.perf_counter() - start
        BATCH.observe(len(txns))
        for d in decisions:
            LATENCY.observe(took)
            E2E.observe(max(decided_ms - d["event_ts_ms"], 0) / 1000)
            if d["degraded"]:
                DEGRADED.labels(d["degraded_reason"]).inc()
            if d["score"] >= 0:
                SCORE.observe(d["score"])
            DECISIONS.labels(d["decision"], d["model_version"]).inc()
            if rules is not None and d["decision"] == "BLOCK":
                rules.record_block(d["device_id"], d["event_ts_ms"])
            dlog.put(to_row(d, consumed_ms, decided_ms))


def create_app(cfg: Config, champion: Champion, drift: DriftMonitor | None = None) -> FastAPI:
    app = FastAPI(title="Tripwire scorer")

    @app.get("/drift")
    def drift_detail() -> dict[str, Any]:
        """Per feature: bin edges, deployment-baseline (reference) and live proportions, PSI."""
        w = drift.window if drift else None
        if w is None:
            raise HTTPException(503, "no drift baseline for the serving model yet")
        out = {}
        for k, v in w.ref.items():
            counts = sum(b[1][k] for b in list(w.buckets)) if w.buckets else None
            n = int(counts.sum()) if counts is not None else 0
            live = (counts / max(n, 1)).round(4).tolist() if counts is not None else []
            edges = [round(e, 4) for e in v["edges"]]
            out[k] = {"edges": edges, "reference": v["props"], "live": live, "live_n": n}
        return {"model_version": drift.version, "features": out, "psi": w.psi()}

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
                state["store"] = Fetcher(get_store(cfg))
            out, timings = score_batch(state["store"], m, [parsed])  # no budget: no SLA here
        return {**out[0], "stage_ms": {k: round(v * 1000, 3) for k, v in timings.items()}}

    return app


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--role", choices=list(ROLES), default="champion")
    role = ap.parse_args().role
    cfg = get_config()
    start_http_server(cfg.scorer.metrics_port)
    champion = Champion(Path(cfg.training.models_dir), cfg.grafana, role)
    if role == "challenger":
        run_consumer(cfg, champion)  # shadow: no API, metrics only
        return
    sc = cfg.scorer
    drift = DriftMonitor(sc.drift_window_s, sc.drift_baseline_s, Path(cfg.training.models_dir))
    threading.Thread(target=run_consumer, args=(cfg, champion, drift), daemon=True).start()
    uvicorn.run(create_app(cfg, champion, drift), host="0.0.0.0", port=cfg.scorer.api_port)


if __name__ == "__main__":
    main()
