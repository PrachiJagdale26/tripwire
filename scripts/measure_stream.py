"""Phase 2 measurements: sustained throughput per TPS level + attack feature separation.

Run with the stack up:  uv run --env-file .env python scripts/measure_stream.py
(host overrides as in `make test-integration`). Writes results/phase2-run.json.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path

import httpx

PROM, SIM = "http://localhost:9090", "http://localhost:8001"


def q(expr: str) -> float | None:
    r = httpx.get(f"{PROM}/api/v1/query", params={"query": expr}, timeout=5).json()
    res = r["data"]["result"]
    return round(float(res[0]["value"][1]), 4) if res else None


def container_cpu(service: str) -> str:
    cid = subprocess.run(
        ["docker", "compose", "ps", "-q", service], capture_output=True, text=True
    ).stdout.strip()
    out = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}", cid],
        capture_output=True,
        text=True,
    ).stdout.strip()
    return out


def throughput(levels: list[int], settle_s: int = 90) -> list[dict]:
    rows = []
    for tps in levels:
        httpx.post(f"{SIM}/traffic", json={"tps": tps}, timeout=5)
        time.sleep(settle_s)
        rows.append(
            {
                "target_tps": tps,
                "produced_per_s": q("sum(rate(tripwire_sim_events_total[1m]))"),
                "consumed_per_s": q(
                    'sum(rate(tripwire_stream_events_total{topic="transactions",result="ok"}[1m]))'
                ),
                "max_lag_1m": q("max_over_time(sum(tripwire_consumer_lag_messages)[1m:5s])"),
                "batch_p99_s": q(
                    "histogram_quantile(0.99, sum by (le) "
                    "(rate(tripwire_stream_batch_seconds_bucket[1m])))"
                ),
                "event_to_features_p50_s": q(
                    "histogram_quantile(0.5, sum by (le) "
                    "(rate(tripwire_stream_event_age_seconds_bucket[1m])))"
                ),
                "event_to_features_p99_s": q(
                    "histogram_quantile(0.99, sum by (le) "
                    "(rate(tripwire_stream_event_age_seconds_bucket[1m])))"
                ),
                "push_p99_s": q(
                    "histogram_quantile(0.99, sum by (le) (rate("
                    'tripwire_feature_push_seconds_bucket{view="card_velocity"}[1m])))'
                ),
                "stream_cpu": container_cpu("stream-processor"),
                "simulator_cpu": container_cpu("simulator"),
            }
        )
        print(rows[-1], file=sys.stderr)
    httpx.post(f"{SIM}/traffic", json={"tps": 200}, timeout=5)
    return rows


def main() -> None:
    levels = [int(x) for x in sys.argv[1:]] or [200, 500, 1000]
    out = {
        "measured_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "throughput": throughput(levels),
    }
    Path("results/phase2-run.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
