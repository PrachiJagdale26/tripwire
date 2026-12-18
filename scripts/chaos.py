"""Chaos scenario: Redis latency, then a paused stream processor. Measures each phase.

Run with `make chaos` (which first routes the scorer's feature reads through the
`redis-chaos` latency proxy). Phases, each annotated on all three dashboards:

  baseline         nothing injected
  redis_latency    every scorer -> Redis request delayed LATENCY_MS (+/- jitter):
                   fetches miss the 25 ms budget, the breaker opens, rules decide
  recovery         latency removed: breaker probes, closes, the model decides again
  processor_pause  `docker compose pause stream-processor`: features go stale, the
                   scorer sees the lag and takes the stricter of model and rules
  recovery         unpaused: the processor catches up

For each phase: scoring p50/p99 (budget 50 ms), decisions/s, degraded share by reason,
and how the live attack was decided. Written to results/phase5-chaos.json.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx

PROM = "http://localhost:9090"
CHAOS = "http://localhost:8004"
SIM = "http://localhost:8001"
GRAFANA = "http://localhost:3000"
AUTH = (os.environ.get("GRAFANA_ADMIN_USER", "admin"), os.environ["GRAFANA_ADMIN_PASSWORD"])
PHASE_S = int(os.environ.get("PHASE_S", "90"))
LATENCY_MS = float(os.environ.get("LATENCY_MS", "80"))


def prom(q: str) -> float | None:
    r = httpx.get(f"{PROM}/api/v1/query", params={"query": q}, timeout=10).json()["data"]["result"]
    return float(r[0]["value"][1]) if r else None


def prom_by(q: str, label: str) -> dict[str, float]:
    r = httpx.get(f"{PROM}/api/v1/query", params={"query": q}, timeout=10).json()["data"]["result"]
    return {x["metric"].get(label, ""): round(float(x["value"][1]), 4) for x in r}


def annotate(text: str) -> None:
    httpx.post(
        f"{GRAFANA}/api/annotations",
        json={"time": int(time.time() * 1000), "tags": ["tripwire", "chaos"], "text": text},
        auth=AUTH,
        timeout=5,
    ).raise_for_status()


SCORER = 'job="scorer"'


def quantile_ms(q: float, w: str) -> float:
    lat = f"sum by (le) (rate(tripwire_scorer_latency_seconds_bucket{{{SCORER}}}[{w}]))"
    return round(1000 * (prom(f"histogram_quantile({q}, {lat})") or 0), 1)


def measure(name: str, seconds: int) -> dict:
    """Wait out the phase, then read Prometheus over exactly that window."""
    time.sleep(seconds)
    w = f"{seconds}s"
    total = prom(f"sum(increase(tripwire_decisions_total{{{SCORER}}}[{w}]))") or 0
    degraded = prom_by(
        f"sum by (reason) (increase(tripwire_degraded_decisions_total[{w}]))", "reason"
    )
    under = prom(
        f'sum(increase(tripwire_scorer_latency_seconds_bucket{{{SCORER},le="0.05"}}[{w}]))'
        f" / sum(increase(tripwire_scorer_latency_seconds_count{{{SCORER}}}[{w}]))"
    )
    out = {
        "phase": name,
        "seconds": seconds,
        "scoring_p50_ms": quantile_ms(0.5, w),
        "scoring_p99_ms": quantile_ms(0.99, w),
        "share_under_50ms": round(under, 5) if under is not None else None,
        "decisions": round(total),
        "degraded_by_reason": {k: round(v) for k, v in degraded.items() if v >= 0.5},
        "degraded_share": round(sum(degraded.values()) / total, 4) if total else None,
        "breaker_open_max": prom(f"max_over_time(tripwire_scorer_breaker_open[{w}])"),
        "stale_max": prom(f"max_over_time(tripwire_scorer_features_stale[{w}])"),
        "stream_lag_max": prom(f"max_over_time(tripwire_scorer_seen_stream_lag_messages[{w}])"),
    }
    print(json.dumps(out), flush=True)
    return out


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


def settle(min_s: float = 60, max_s: float = 300) -> None:
    """`make chaos` has just recreated the scorer: wait for it to clear its backlog, so
    the baseline measures steady state and not the catch-up after a restart."""
    t0 = time.time()
    while time.time() - t0 < max_s:
        lag = prom(f'sum(tripwire_consumer_lag_messages{{{SCORER},group="scorer"}})')
        if time.time() - t0 >= min_s and lag is not None and lag < 200:
            print(f"settled after {time.time() - t0:.0f}s (scorer lag {lag:.0f})", flush=True)
            return
        time.sleep(5)
    print("scorer did not settle; measuring anyway", flush=True)


def main() -> None:
    httpx.get(f"{CHAOS}/", timeout=5).raise_for_status()  # the proxy must be in the path
    settle()
    started = time.time()
    attack = httpx.post(
        f"{SIM}/attacks/card_testing", json={"duration_s": PHASE_S * 5 + 60}, timeout=10
    ).json()["campaign_id"]
    phases = []
    annotate("Chaos: baseline")
    phases.append(measure("baseline", PHASE_S))

    httpx.post(f"{CHAOS}/latency", json={"ms": LATENCY_MS, "jitter_ms": LATENCY_MS / 4}, timeout=5)
    annotate(f"Chaos: Redis latency +{LATENCY_MS:.0f} ms on the scorer's feature reads")
    phases.append(measure("redis_latency", PHASE_S))
    httpx.post(f"{CHAOS}/latency", json={"ms": 0, "jitter_ms": 0}, timeout=5)
    annotate("Chaos: Redis latency removed")
    phases.append(measure("recovery_1", PHASE_S))

    compose("pause", "stream-processor")
    annotate("Chaos: stream processor paused")
    try:
        phases.append(measure("processor_pause", PHASE_S))
    finally:
        compose("unpause", "stream-processor")
    annotate("Chaos: stream processor resumed")
    phases.append(measure("recovery_2", PHASE_S))
    httpx.delete(f"{SIM}/attacks/{attack}", timeout=5)

    out = {
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
        "latency_injected_ms": LATENCY_MS,
        "attack_during_run": attack,
        "phases": phases,
    }
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "results/phase5-chaos.json")
    path.write_text(json.dumps(out, indent=2) + "\n")
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
