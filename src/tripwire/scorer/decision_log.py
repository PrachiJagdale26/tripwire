"""Batched Postgres writes for the decision log, off the scoring thread.

Rows queue up and a writer thread COPYs them every `flush_s` into a temp table, then
inserts with ON CONFLICT DO NOTHING (Kafka input is at-least-once; txn_id dedupes).
"""

from __future__ import annotations

import json
import logging
import queue
import threading
import time
from datetime import UTC, datetime
from typing import Any

import psycopg
from prometheus_client import Counter, Histogram

log = logging.getLogger(__name__)

COLUMNS = (
    "txn_id", "card_id", "device_id", "merchant_id", "amount", "score", "decision",
    "model_version", "review_threshold", "block_threshold", "reasons", "degraded",
    "event_ts", "consumed_ts", "decided_ts", "latency_ms", "degraded_reason",
)  # fmt: skip
WRITTEN = Counter("tripwire_decision_log_rows_total", "Decision rows written to Postgres")
DROPPED = Counter("tripwire_decision_log_dropped_total", "Decision rows dropped (queue full)")
FAILURES = Counter("tripwire_decision_log_failures_total", "Failed Postgres writes (retried)")
FLUSH = Histogram(
    "tripwire_decision_log_flush_seconds",
    "Time per batched Postgres write",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)


def ts(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


def to_row(d: dict[str, Any], consumed_ms: int, decided_ms: int) -> tuple[Any, ...]:
    return (
        d["txn_id"], d["card_id"], d["device_id"], d["merchant_id"], d["amount"], d["score"],
        d["decision"], d["model_version"], d["thresholds"]["review"], d["thresholds"]["block"],
        json.dumps(d["reasons"]), d["degraded"], ts(d["event_ts_ms"]), ts(consumed_ms),
        ts(decided_ms), decided_ms - consumed_ms, d.get("degraded_reason"),
    )  # fmt: skip


class DecisionLog:
    def __init__(self, dsn: str, flush_s: float = 1.0, table: str = "decisions") -> None:
        assert table in ("decisions", "shadow_decisions")
        self.dsn, self.flush_s, self.table = dsn, flush_s, table
        self.q: queue.Queue[tuple[Any, ...]] = queue.Queue(maxsize=200_000)
        self.thread = threading.Thread(target=self._run, name="decision-log", daemon=True)

    def start(self) -> None:
        self.thread.start()

    def put(self, row: tuple[Any, ...]) -> None:
        try:
            self.q.put_nowait(row)
        except queue.Full:
            DROPPED.inc()  # visible on the SRE dashboard; no per-row log spam

    def _drain(self) -> list[tuple[Any, ...]]:
        rows = []
        while True:
            try:
                rows.append(self.q.get_nowait())
            except queue.Empty:
                return rows

    def _run(self) -> None:
        conn: psycopg.Connection | None = None
        rows: list[tuple[Any, ...]] = []
        while True:
            time.sleep(self.flush_s)
            rows = (rows + self._drain())[-200_000:]  # keep unwritten rows for a retry
            if not rows:
                continue
            try:
                if conn is None or conn.closed:
                    conn = psycopg.connect(self.dsn)
                    conn.execute(
                        f"CREATE TEMP TABLE decisions_stage (LIKE {self.table} INCLUDING DEFAULTS)"
                        " ON COMMIT DELETE ROWS"
                    )
                    conn.commit()
                start = time.perf_counter()
                with conn.cursor() as cur:
                    cols = ", ".join(COLUMNS)
                    with cur.copy(f"COPY decisions_stage ({cols}) FROM STDIN") as cp:
                        for r in rows:
                            cp.write_row(r)
                    cur.execute(
                        f"INSERT INTO {self.table} ({cols}) SELECT {cols} FROM decisions_stage"
                        " ON CONFLICT DO NOTHING"
                    )
                conn.commit()
                FLUSH.observe(time.perf_counter() - start)
                WRITTEN.inc(len(rows))
                rows = []
            except Exception as exc:  # noqa: BLE001 - this thread must never die
                FAILURES.inc()
                log.error("decision log write failed (%d rows kept for retry): %s", len(rows), exc)
                if conn is not None:
                    conn.close()
                conn = None
