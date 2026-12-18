"""Scoring load test: hold normal traffic at each TPS level, then read per-txn latency
percentiles for every scoring stage from Prometheus.

    make loadtest [LEVELS="200 500 1000"]      (stack up, champion model registered)

The simulator is the load generator (its producer runs in its own container), so the
numbers include real Kafka transit. Writes results/phase3-loadtest.json with the machine
and commit it ran on.
"""

from __future__ import annotations

import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

import httpx

PROM, SIM, SCORER = "http://localhost:9090", "http://localhost:8001", "http://localhost:8002"
STAGES = ("fetch", "vector", "predict", "explain", "policy")
WINDOW = "2m"


def q(expr: str) -> float | None:
    r = httpx.get(f"{PROM}/api/v1/query", params={"query": expr}, timeout=10).json()
    res = r["data"]["result"]
    return round(float(res[0]["value"][1]), 5) if res else None


def hq(quantile: float, metric: str, where: str = "") -> float | None:
    sel = f"{{{where}}}" if where else ""
    return q(f"histogram_quantile({quantile}, sum by (le) (rate({metric}_bucket{sel}[{WINDOW}])))")


def ms(v: float | None) -> float | None:
    return None if v is None else round(v * 1000, 2)


def cpu(service: str) -> str:
    cid = subprocess.run(
        ["docker", "compose", "ps", "-q", service], capture_output=True, text=True
    ).stdout.strip()
    return subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}", cid],
        capture_output=True,
        text=True,
    ).stdout.strip()


def level(tps: int, settle_s: int) -> dict:
    httpx.post(f"{SIM}/traffic", json={"tps": tps}, timeout=5)
    time.sleep(settle_s)
    row = {
        "target_tps": tps,
        "produced_per_s": q(f"sum(rate(tripwire_sim_events_total[{WINDOW}]))"),
        "scored_per_s": q(f"sum(rate(tripwire_decisions_total[{WINDOW}]))"),
        "max_scorer_lag": q(
            f'max_over_time(sum(tripwire_consumer_lag_messages{{group="scorer"}})[{WINDOW}:5s])'
        ),
        "batch_size_p50": hq(0.5, "tripwire_scorer_batch_size"),
        "batch_size_p99": hq(0.99, "tripwire_scorer_batch_size"),
        "scoring_ms": {
            f"p{p}": ms(hq(p / 100, "tripwire_scorer_latency_seconds")) for p in (50, 95, 99)
        },
        "event_to_decision_ms": {
            f"p{p}": ms(hq(p / 100, "tripwire_decision_e2e_seconds")) for p in (50, 95, 99)
        },
        "stage_ms": {
            s: {
                f"p{p}": ms(hq(p / 100, "tripwire_scorer_stage_seconds", f'stage="{s}"'))
                for p in (50, 95, 99)
            }
            for s in STAGES
        },
        "scorer_cpu": cpu("scorer"),
        "stream_cpu": cpu("stream-processor"),
    }
    print(json.dumps(row), file=sys.stderr)
    return row


def main() -> None:
    levels = [int(x) for x in sys.argv[1:]] or [200, 500, 1000]
    settle = int(os.environ.get("LOADTEST_SETTLE_S", "150"))
    model = httpx.get(f"{SCORER}/model", timeout=5).json()
    commit = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True
    ).stdout.strip()
    out = {
        "measured_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "commit": commit,
        "machine": {"cpus": os.cpu_count(), "platform": platform.platform()},
        "model_version": model["version"],
        "window": WINDOW,
        "levels": [level(t, settle) for t in levels],
    }
    httpx.post(f"{SIM}/traffic", json={"tps": 200}, timeout=5)
    path = Path("results/phase3-loadtest.json")
    path.write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
