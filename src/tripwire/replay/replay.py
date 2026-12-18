"""Backtest: re-score a past slice of the transaction stream with any registered model.

    python -m tripwire.replay.replay --from 2026-12-18T06:00:00Z --minutes 10 --model m...

1. A dedicated consumer group (`replay-<model>-<unix ts>`) seeks every partition of
   `transactions` to --from with offsets_for_times, and reads until --to. Kafka keeps 7
   days, so any recent window can be replayed; the live groups are untouched.
2. Features come from Feast's offline store, point in time at txn - 1 ms: what the
   online store held when the txn was first scored, not what it holds now.
3. Scores, decisions and a summary land in Postgres (`backtest_runs`, `backtest`).

The summary compares the backtest with what was decided live for the same txns
(agreement), with labels that have arrived since, and with simulator ground truth.
Agreement below 100 % for the model that was live is training/serving skew: online
feature staleness and the same-millisecond ordering the offline join cannot see.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import psycopg
from confluent_kafka import Consumer, TopicPartition

from tripwire.common.config import Config, get_config
from tripwire.common.log import setup_logging
from tripwire.common.schemas import MalformedEvent, parse_transaction
from tripwire.model import registry
from tripwire.model.features import build_vector
from tripwire.model.policy import decide
from tripwire.stream.sinks import reading_offline_store
from tripwire.training.dataset import historical_features

log = logging.getLogger("tripwire.replay")


def read_window(cfg: Config, group: str, start_ms: int, end_ms: int) -> list[dict[str, Any]]:
    c = Consumer(
        {"bootstrap.servers": cfg.kafka.bootstrap, "group.id": group, "enable.auto.commit": False}
    )
    parts = c.list_topics("transactions", timeout=10).topics["transactions"].partitions
    starts = c.offsets_for_times([TopicPartition("transactions", p, start_ms) for p in parts], 10)
    ends = c.offsets_for_times([TopicPartition("transactions", p, end_ms) for p in parts], 10)
    stop = {}
    for tp in ends:
        _, high = c.get_watermark_offsets(tp, timeout=10)
        stop[tp.partition] = tp.offset if tp.offset >= 0 else high
    todo = [tp for tp in starts if 0 <= tp.offset < stop[tp.partition]]
    c.assign(todo)
    left = {tp.partition for tp in todo}
    txns = []
    while left:
        for m in c.consume(1000, timeout=1.0):
            if m.error() or m.partition() not in left:
                continue
            if m.offset() >= stop[m.partition()]:
                left.discard(m.partition())
                continue
            try:
                t = parse_transaction(m.value())
            except MalformedEvent:
                continue
            if start_ms <= t["event_ts_ms"] < end_ms:
                txns.append(t)
            if m.offset() == stop[m.partition()] - 1:
                left.discard(m.partition())
    c.close()
    return txns


def score(cfg: Config, model: registry.LoadedModel, txns: list[dict[str, Any]]) -> pd.DataFrame:
    tx = pd.DataFrame(txns).drop_duplicates("txn_id").sort_values("event_ts_ms", ignore_index=True)
    ts = pd.to_datetime(tx["event_ts_ms"], unit="ms", utc=True)
    ent = pd.DataFrame(
        {
            "row": np.arange(len(tx)),
            "card_id": tx["card_id"],
            "device_id": tx["device_id"],
            "event_timestamp": ts - pd.Timedelta(milliseconds=1),
            "amount": tx["amount"],
            "txn_ts_ms": tx["event_ts_ms"],
        }
    )
    with reading_offline_store(Path(cfg.feast.data_dir) / "offline"):
        feats = historical_features(cfg, ent, model.feast_features)
    tx = tx.iloc[feats["row"].to_numpy()].reset_index(drop=True)
    x = build_vector({c: feats[c] for c in feats.columns}, tx, model.gru)[model.features]
    tx["score"] = model.booster.predict(x, num_threads=4)
    if model.gru is not None:
        tx["seq_surprise"] = x["seq_surprise"].to_numpy()
    tx["decision"] = decide(tx["score"].to_numpy(), model.thresholds)
    return tx


def summarise(conn: psycopg.Connection, run_id: str) -> dict[str, Any]:
    row = conn.execute(
        """
        SELECT count(*),
               count(*) FILTER (WHERE b.decision <> 'ALLOW'),
               count(*) FILTER (WHERE b.decision = 'BLOCK'),
               count(d.txn_id),
               count(*) FILTER (WHERE d.decision = b.decision),
               count(*) FILTER (WHERE d.degraded),
               count(l.txn_id) FILTER (WHERE l.is_fraud),
               count(*) FILTER (WHERE l.is_fraud AND b.decision <> 'ALLOW'),
               count(*) FILTER (WHERE l.is_fraud AND d.decision <> 'ALLOW')
        FROM backtest b
        LEFT JOIN decisions d USING (txn_id)
        LEFT JOIN resolved_labels l USING (txn_id)
        WHERE b.run_id = %s
        """,
        (run_id,),
    ).fetchone()
    assert row is not None
    n, flagged, blocked, live, agree, live_degraded, fraud, bt_caught, live_caught = row
    per_attack = {
        r[0]: {"txns": r[1], "backtest_caught": r[2], "live_caught": r[3]}
        for r in conn.execute(
            """
            SELECT g.attack_type, count(*),
                   count(*) FILTER (WHERE b.decision <> 'ALLOW'),
                   count(*) FILTER (WHERE d.decision <> 'ALLOW')
            FROM backtest b JOIN ground_truth g USING (txn_id)
            LEFT JOIN decisions d USING (txn_id)
            WHERE b.run_id = %s GROUP BY 1 ORDER BY 1
            """,
            (run_id,),
        )
    }
    return {
        "rows": n,
        "flagged": flagged,
        "blocked": blocked,
        "decided_live": live,
        "agreement_with_live": round(agree / live, 4) if live else None,
        "live_degraded": live_degraded,
        "labelled_fraud": fraud,
        "labelled_fraud_caught": {"backtest": bt_caught, "live": live_caught},
        "per_attack_ground_truth": per_attack,
    }


def run(cfg: Config, start_ms: int, end_ms: int, version: str | None) -> dict[str, Any]:
    root = Path(cfg.training.models_dir)
    model = registry.load_role(root) if version is None else registry.load(root, version)
    assert model is not None, "no champion in the registry"
    run_id = f"replay-{model.version}-{int(time.time())}"
    t0 = time.perf_counter()
    txns = read_window(cfg, run_id, start_ms, end_ms)
    read_s = time.perf_counter() - t0
    log.info("%s: %d txns read from Kafka in %.1fs", run_id, len(txns), read_s)
    if not txns:
        raise SystemExit("no transactions in that window")
    tx = score(cfg, model, txns)
    score_s = time.perf_counter() - t0 - read_s
    utc = lambda ms: datetime.fromtimestamp(ms / 1000, tz=UTC)  # noqa: E731
    with psycopg.connect(cfg.postgres.dsn()) as conn:
        conn.execute(
            "INSERT INTO backtest_runs (run_id, model_version, from_ts, to_ts)"
            " VALUES (%s, %s, %s, %s)",
            (run_id, model.version, utc(start_ms), utc(end_ms)),
        )
        with conn.cursor().copy(
            "COPY backtest (run_id, txn_id, event_ts, amount, score, decision) FROM STDIN"
        ) as cp:
            for r in tx.itertuples(index=False):
                cp.write_row((run_id, r.txn_id, utc(r.event_ts_ms), r.amount, float(r.score),
                              str(r.decision)))  # fmt: skip
        conn.commit()
        summary = {
            "run_id": run_id,
            "model_version": model.version,
            "window": [utc(start_ms).isoformat(), utc(end_ms).isoformat()],
            "txns_read": len(txns),
            "rows_dropped_same_ms_collision": len(set(t["txn_id"] for t in txns)) - len(tx),
            **summarise(conn, run_id),
            "seconds": {"kafka_read": round(read_s, 1), "features_and_score": round(score_s, 1)},
        }
        conn.execute(
            "UPDATE backtest_runs SET rows = %s, summary = %s WHERE run_id = %s",
            (len(tx), json.dumps(summary), run_id),
        )
        conn.commit()
    return summary


def parse_time(s: str) -> int:
    ts = pd.Timestamp(s)
    ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts
    return int(ts.timestamp() * 1000)


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--from", dest="start", required=True, help="ISO time (UTC if no zone)")
    ap.add_argument("--minutes", type=float, default=10)
    ap.add_argument("--model", help="registry version (default: the champion)")
    a = ap.parse_args()
    start = parse_time(a.start)
    out = run(get_config(), start, start + int(a.minutes * 60_000), a.model)
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
