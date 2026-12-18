"""Phase 6 live A/B: sequence model as champion, baseline in shadow, on fresh attacks.

    python scripts/phase6_live.py --seq m... --base m... [--levels 3 4] [--minutes 8]

Run on the host with the stack up and the retrainer stopped (so drift cannot swap the
models mid-run). For each level: launch the adaptive attacker held at that level (new
victims, never seen in training), wait, then measure both models on the same txns
against simulator ground truth: champion from `decisions`, shadow from
`shadow_decisions`. Also reads scorer vs shadow-scorer latency from Prometheus.
Writes results/phase6-live.json.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any

import httpx
import psycopg

from tripwire.common.config import get_config
from tripwire.model import registry

SIM, PROM = "http://localhost:8001", "http://localhost:9090"

RATES = """
WITH c AS (
  SELECT d.txn_id, d.decision AS champ, s.decision AS shadow, g.attack_type, g.campaign_id
  FROM decisions d
  JOIN shadow_decisions s USING (txn_id)
  LEFT JOIN ground_truth g USING (txn_id)
  WHERE d.decided_ts >= to_timestamp(%(start)s) AND d.decided_ts < to_timestamp(%(end)s)
    AND NOT d.degraded
)
SELECT coalesce(CASE WHEN campaign_id = %(camp)s THEN 'this_attack' END, attack_type,
                'normal') AS who,
       count(*),
       avg((champ <> 'ALLOW')::int), avg((shadow <> 'ALLOW')::int),
       avg((champ = 'BLOCK')::int), avg((shadow = 'BLOCK')::int)
FROM c GROUP BY 1 ORDER BY 1
"""


def prom(q: str, at: float) -> float | None:
    r = httpx.get(f"{PROM}/api/v1/query", params={"query": q, "time": at}, timeout=10).json()
    res = r["data"]["result"]
    return round(float(res[0]["value"][1]) * 1000, 2) if res else None


def latency(job: str, minutes: float, at: float) -> dict[str, Any]:
    w = f"{int(minutes)}m"
    series = {
        "scoring": f'tripwire_scorer_latency_seconds_bucket{{job="{job}"}}',
        "fetch": f'tripwire_scorer_stage_seconds_bucket{{job="{job}",stage="fetch"}}',
    }
    out: dict[str, Any] = {}
    for name, sel in series.items():
        for p in (0.5, 0.99):
            expr = f"histogram_quantile({p}, sum by (le) (rate({sel}[{w}])))"
            out[f"{name}_p{int(p * 100)}_ms"] = prom(expr, at)
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seq", required=True)
    ap.add_argument("--base", required=True)
    ap.add_argument("--levels", type=int, nargs="+", default=[3, 4])
    ap.add_argument("--minutes", type=float, default=8)
    ap.add_argument("--out", default="results/phase6-live.json")
    a = ap.parse_args()
    cfg = get_config()
    root = Path(cfg.training.models_dir)
    registry.set_role(root, "champion", a.seq, "phase6 live A/B: sequence model live")
    registry.set_role(root, "challenger", a.base, "phase6 live A/B: baseline in shadow")
    print("models set; letting scorers reload and settle for 120 s", flush=True)
    time.sleep(120)
    result: dict[str, Any] = {"champion_seq": a.seq, "shadow_base": a.base, "levels": {}}
    for level in a.levels:
        camp = httpx.post(
            f"{SIM}/attacks/adaptive",
            json={"start_level": level, "hold": True, "duration_s": a.minutes * 60},
            timeout=10,
        ).json()
        start = time.time()
        print(f"level {level}: {camp['campaign_id']} launched", flush=True)
        time.sleep(a.minutes * 60 + 15)
        end = time.time()
        with psycopg.connect(cfg.postgres.dsn()) as conn:
            rows = conn.execute(
                RATES, {"start": start, "end": end, "camp": camp["campaign_id"]}
            ).fetchall()
        result["levels"][str(level)] = {
            "campaign": camp["campaign_id"],
            "window_utc": [time.strftime("%H:%M:%S", time.gmtime(t)) for t in (start, end)],
            "by_truth": {
                who: {
                    "txns": n,
                    "flagged_seq": round(float(cs), 5),
                    "flagged_base": round(float(bs), 5),
                    "blocked_seq": round(float(cb), 5),
                    "blocked_base": round(float(bb), 5),
                }
                for who, n, cs, bs, cb, bb in rows
            },
            "latency": {
                "scorer_seq": latency("scorer", a.minutes, end),
                "shadow_base": latency("shadow-scorer", a.minutes, end),
            },
        }
        print(json.dumps(result["levels"][str(level)], indent=1), flush=True)
        time.sleep(30)  # let the campaign's last txns drain before the next level
    Path(a.out).write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
