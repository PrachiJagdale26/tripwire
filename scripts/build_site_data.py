"""Export one recorded `make demo` run as the time series the website replays (docs/).

    uv run --env-file .env python scripts/build_site_data.py results/demo-<time>.json

Reads the run's window from its results file, then Postgres (decisions joined to the
simulator's ground truth) and Prometheus (attacker level, retrainer state, PSI, latency,
drift alert), in 10-second buckets. Writes docs/data/replay.json. Nothing is estimated:
an empty bucket stays empty.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import httpx
import psycopg

STEP_S = 10
ROOT = Path(__file__).resolve().parents[1]
PROM = os.environ.get("PROM_URL", "http://localhost:9090")
PSI_FEATURES = ["txn_count_10m", "cards_per_device_24h", "distinct_merchants_1h", "is_new_device"]


def prom_range(query: str, start: float, end: float) -> dict[int, float]:
    r = httpx.get(
        f"{PROM}/api/v1/query_range",
        params={"query": query, "start": start, "end": end, "step": STEP_S},
        timeout=30,
    )
    r.raise_for_status()
    out: dict[int, float] = {}
    for series in r.json()["data"]["result"]:
        for t, v in series["values"]:
            if v not in ("NaN", "+Inf", "-Inf"):  # e.g. a latency quantile with no txns
                out[int(float(t) - start)] = round(float(v), 4)
    return out


def pg_dsn() -> str:
    e = os.environ
    return (
        f"host={e.get('TRIPWIRE__POSTGRES__HOST', 'localhost')} port=5432 dbname=tripwire "
        f"user={e.get('POSTGRES_USER', 'tripwire')} password={e['POSTGRES_PASSWORD']}"
    )


BUCKETS = """
SELECT floor(extract(epoch FROM d.decided_ts - %(t0)s) / %(step)s)::int * %(step)s AS t,
       coalesce(g.attack_type, 'normal') AS kind,
       count(*) AS n,
       count(*) FILTER (WHERE d.decision <> 'ALLOW') AS caught
FROM decisions d LEFT JOIN ground_truth g USING (txn_id)
WHERE d.decided_ts >= %(t0)s AND d.decided_ts < %(t1)s
GROUP BY 1, 2 ORDER BY 1
"""

# A few real decisions per bucket for the feed: flagged attack txns and plain normal ones.
SAMPLES = """
SELECT * FROM (
  SELECT floor(extract(epoch FROM d.decided_ts - %(t0)s) / %(step)s)::int * %(step)s AS t,
         coalesce(g.attack_type, 'normal') AS kind, d.card_id, d.device_id, d.amount::float,
         round(d.score::numeric, 4)::float AS score, d.decision, d.reasons, d.model_version,
         round(d.latency_ms::numeric, 1)::float AS latency_ms,
         row_number() OVER (
           PARTITION BY floor(extract(epoch FROM d.decided_ts - %(t0)s) / %(step)s),
                        g.attack_type IS NULL
           ORDER BY d.txn_id) AS k
  FROM decisions d LEFT JOIN ground_truth g USING (txn_id)
  WHERE d.decided_ts >= %(t0)s AND d.decided_ts < %(t1)s
) s WHERE k <= 2 ORDER BY t
"""

EVENTS = """
SELECT extract(epoch FROM at - %(t0)s)::float AS t, event, model_version, detail
FROM model_events WHERE at >= %(t0)s AND at < %(t1)s ORDER BY at
"""


def main() -> None:
    run_file = Path(sys.argv[1])
    run = json.loads(run_file.read_text())
    t0 = datetime.fromisoformat(run["started"].replace("Z", "+00:00")).astimezone(UTC)
    end = t0.timestamp() + run["duration_s"]
    t1 = datetime.fromtimestamp(end, UTC)
    start = t0.timestamp()

    series: dict[int, dict] = {}

    def at(t: int) -> dict:
        return series.setdefault(t, {"t": t})

    with psycopg.connect(pg_dsn()) as pg:
        q = {"t0": t0, "t1": t1, "step": STEP_S}
        for t, kind, n, caught in pg.execute(BUCKETS, q):
            at(t)[kind] = {"n": n, "caught": caught}
        samples = [
            {
                "t": t,
                "kind": kind,
                "card": card,
                "device": dev,
                "amount": amount,
                "score": score,
                "decision": decision,
                "reasons": [r["feature"] for r in reasons[:3]],
                "model": model,
                "latency_ms": lat,
            }
            for t, kind, card, dev, amount, score, decision, reasons, model, lat, _ in pg.execute(
                SAMPLES, q
            )
        ]
        events = []
        for t, event, model, detail in pg.execute(EVENTS, q):
            e = {"t": round(t, 1), "event": event, "model": model}
            if event == "promoted":
                e["detail"] = {k: detail[k] for k in ("why", "labelled_fraud",
                               "champion_fraud_caught", "challenger_fraud_caught")}  # fmt: skip
            if event == "drift":
                e["psi"] = {k: v for k, v in detail["psi"].items() if v >= 0.05}
            events.append(e)

    prom = {
        "level": "max(tripwire_sim_adaptive_level)",
        "waiting": 'max(tripwire_retrainer_state{state="waiting_for_labels"})',
        "training": 'max(tripwire_retrainer_state{state="training"})',
        "shadow": 'max(tripwire_retrainer_state{state="shadow"})',
        "alert": 'max(ALERTS{alertname="FeatureDrift", alertstate="firing"})',
        "pending": 'max(ALERTS{alertname="FeatureDrift", alertstate="pending"})',
        "p99_ms": "1000 * histogram_quantile(0.99, sum by (le) "
        '(rate(tripwire_scorer_latency_seconds_bucket{job="scorer"}[30s])))',
    }
    for f in PSI_FEATURES:
        prom[f"psi_{f}"] = f'max(tripwire_feature_psi{{job="scorer", feature="{f}"}})'
    for key, query in prom.items():
        for t, v in prom_range(query, start, end).items():
            at(t)[key] = v

    # Act 2 starts once the scorer's drift baseline is ready (each act's t_s is its start).
    # Before that, PSI and the alert describe the previous model's baseline.
    baseline_ready = run["acts"][1]["t_s"]
    for row in series.values():
        if row["t"] < baseline_ready:
            for k in [k for k in row if k.startswith("psi_") or k in ("alert", "pending")]:
                del row[k]

    out = {
        "source": f"results/{run_file.name}",
        "started": run["started"],
        "duration_s": run["duration_s"],
        "step_s": STEP_S,
        "acts": run["acts"],
        "events": events,
        "series": [series[t] for t in sorted(series) if 0 <= t <= run["duration_s"]],
        "samples": samples,
    }
    dest = ROOT / "docs" / "data" / "replay.json"
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(out, separators=(",", ":"), allow_nan=False) + "\n")
    print(f"{dest.relative_to(ROOT)}: {len(out['series'])} buckets, {len(samples)} samples, "
          f"{len(events)} events")  # fmt: skip


if __name__ == "__main__":
    main()
