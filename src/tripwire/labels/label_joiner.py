"""Label joiner: chargebacks + analyst reviews -> Postgres `labels`; attacks -> `ground_truth`.

Also runs the cohort snapshot (cohorts.py) every `snapshot_every_s`. Writes are batched
(COPY into a temp table, then INSERT ... ON CONFLICT), offsets committed after each
successful write, so a crash replays rather than loses labels.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import UTC, datetime
from typing import Any

import psycopg
from confluent_kafka import Consumer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from tripwire.common.config import get_config
from tripwire.common.log import setup_logging
from tripwire.labels.cohorts import snapshot

log = logging.getLogger("tripwire.labels")
GROUP = "label-joiner"

LABELS = Counter("tripwire_labels_total", "Labels written", ["source", "is_fraud"])
DELAY = Histogram(
    "tripwire_label_delay_seconds",
    "Txn time -> label known",
    ["source"],
    buckets=(10, 30, 60, 120, 300, 600, 900, 1200, 1500, 1800, 2400, 3600),
)
SNAP = Histogram("tripwire_cohort_snapshot_seconds", "Cohort snapshot query time")
PENDING = Gauge(
    "tripwire_cohort_flagged_pending_pct",
    "Flagged txns still waiting for a label, by cohort age",
    ["age"],
)
LAG = Gauge(
    "tripwire_consumer_lag_messages",
    "High watermark minus position",
    ["group", "topic", "partition"],
)
TOPICS = ["chargebacks", "analyst_reviews", "attacks"]


def ts(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


def to_label(topic: str, ev: dict[str, Any]) -> tuple[Any, ...] | None:
    """(txn_id, source, is_fraud, reason, txn_ts, label_ts) or None for non-label topics."""
    if topic == "chargebacks":
        return (ev["txn_id"], "chargeback", True, ev.get("source", "fraud"),
                ts(ev["event_ts_ms"]), ts(ev["chargeback_ts_ms"]))  # fmt: skip
    if topic == "analyst_reviews":
        return (ev["txn_id"], "analyst", bool(ev["is_fraud"]), "review",
                ts(ev["event_ts_ms"]), ts(ev["reviewed_ts_ms"]))  # fmt: skip
    return None


def copy_upsert(
    conn: psycopg.Connection,
    table: str,
    cols: list[str],
    key: list[str],
    rows: list[tuple[Any, ...]],
) -> None:
    """COPY into a temp copy of `table`, then insert new keys (replays are no-ops)."""
    names, keys = ", ".join(cols), ", ".join(key)
    with conn.cursor() as cur:
        cur.execute(
            f"CREATE TEMP TABLE IF NOT EXISTS stage_{table} (LIKE {table} INCLUDING DEFAULTS)"
            " ON COMMIT DROP"
        )
        with cur.copy(f"COPY stage_{table} ({names}) FROM STDIN") as cp:
            for r in rows:
                cp.write_row(r)
        cur.execute(
            f"INSERT INTO {table} ({names}) SELECT DISTINCT ON ({keys}) {names}"
            f" FROM stage_{table} ON CONFLICT DO NOTHING"
        )


LABEL_COLS = ["txn_id", "source", "is_fraud", "reason", "txn_ts", "label_ts"]
TRUTH_COLS = ["txn_id", "campaign_id", "attack_type", "event_ts"]


def export_lag(consumer: Consumer) -> None:
    assigned = consumer.assignment()
    for tp in consumer.position(assigned) if assigned else []:
        _, high = consumer.get_watermark_offsets(
            TopicPartition(tp.topic, tp.partition), timeout=2, cached=True
        )
        if tp.offset >= 0:
            LAG.labels(GROUP, tp.topic, str(tp.partition)).set(max(0, high - tp.offset))


def main() -> None:
    setup_logging()
    cfg = get_config()
    start_http_server(cfg.labels.metrics_port)
    consumer = Consumer(
        {
            "bootstrap.servers": cfg.kafka.bootstrap,
            "group.id": GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(TOPICS)
    conn = psycopg.connect(cfg.postgres.dsn())
    labels: list[tuple[Any, ...]] = []
    truth: list[tuple[Any, ...]] = []
    last_flush = last_snap = 0.0
    while True:
        for m in consumer.consume(1000, timeout=0.5):
            if m.error():
                continue
            try:
                ev = json.loads(m.value())
                if m.topic() == "attacks":
                    truth.append((ev["txn_id"], ev["campaign_id"], ev["attack_type"],
                                  ts(ev["event_ts_ms"])))  # fmt: skip
                else:
                    row = to_label(m.topic(), ev)
                    if row:
                        labels.append(row)
            except (ValueError, KeyError, TypeError) as exc:
                log.warning("skipping bad %s message: %s", m.topic(), exc)
        now = time.monotonic()
        if now - last_flush >= 1 and (labels or truth):
            try:
                if conn.closed:
                    conn = psycopg.connect(cfg.postgres.dsn())
                if labels:
                    copy_upsert(conn, "labels", LABEL_COLS, ["txn_id", "source"], labels)
                if truth:
                    copy_upsert(conn, "ground_truth", TRUTH_COLS, ["txn_id"], truth)
                conn.commit()
                consumer.commit(asynchronous=False)
                for r in labels:
                    LABELS.labels(r[1], str(r[2]).lower()).inc()
                    DELAY.labels(r[1]).observe((r[5] - r[4]).total_seconds())
                labels, truth = [], []
            except psycopg.Error as exc:
                log.error("label write failed, will retry: %s", exc)
                conn.close()
            last_flush = now
            export_lag(consumer)
        if now - last_snap >= cfg.labels.snapshot_every_s:
            last_snap = now
            try:
                if conn.closed:
                    conn = psycopg.connect(cfg.postgres.dsn())
                s = time.perf_counter()
                n = snapshot(conn, cfg)
                SNAP.observe(time.perf_counter() - s)
                export_pending(conn)
                conn.commit()  # end the read: an open transaction pins now() for the next insert
                log.info("cohort snapshot: %d cohorts in %.2fs", n, time.perf_counter() - s)
            except psycopg.Error as exc:
                log.error("cohort snapshot failed: %s", exc)
                conn.close()


def export_pending(conn: psycopg.Connection) -> None:
    """Pending % for cohorts at fixed ages, for alerting and the SRE view."""
    rows = conn.execute(
        "SELECT DISTINCT ON (cohort_start) cohort_start, age_s, flagged_pending_pct"
        " FROM cohort_metrics WHERE measured_at > now() - interval '2 minutes'"
        " ORDER BY cohort_start, measured_at DESC"
    ).fetchall()
    for label, lo, hi in (("5-10m", 300, 600), ("15-20m", 900, 1200), ("30-35m", 1800, 2100)):
        vals = [p for _, age, p in rows if lo <= age < hi and p is not None]
        if vals:
            PENDING.labels(label).set(vals[0])


if __name__ == "__main__":
    main()
