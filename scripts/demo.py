"""`make demo`: the Fraud War Room storyline, run for real against the live stack.

    normal traffic -> card testing -> detection -> adaptive attacker evades
    -> drift alert -> retrain -> shadow -> promotion -> recovery

Nothing is scripted to succeed: every act waits for the system to do the thing (the
attacker to climb, the PSI alert to fire, the retrainer to train and promote) and fails
with a timeout if it does not. The slow clocks are compressed by docker-compose.demo.yml
(chargebacks, label maturity, drift window, label wait, shadow); the normal timings are
put back at the end. Every number printed is queried from Postgres or Prometheus, and the
run is saved to results/demo-<time>.json.

The demo starts from a champion trained on the backfill only, the model a clean
`make up` + `make train` gives you: it has never seen the adaptive attacker.
"""

from __future__ import annotations

import contextlib
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import httpx
import psycopg

from tripwire.common.config import get_config
from tripwire.common.grafana import annotate
from tripwire.model import registry
from tripwire.training.train import DATASET_SCHEMA

SIM, SCORER, RETRAIN, PROM = (
    "http://localhost:8001",
    "http://localhost:8002",
    "http://localhost:8003",
    "http://localhost:9090",
)
DEMO_SERVICES = ["simulator", "scorer", "shadow-scorer", "label-joiner", "retrainer"]
COMPOSE = ["docker", "compose"]
DEMO_COMPOSE = [*COMPOSE, "-f", "docker-compose.yml", "-f", "docker-compose.demo.yml"]

CAUGHT_SQL = """
SELECT count(*), coalesce(avg((d.decision <> 'ALLOW')::int), 0)
FROM decisions d JOIN ground_truth g USING (txn_id)
WHERE g.campaign_id = %(camp)s
  AND d.decided_ts >= to_timestamp(%(t0)s) AND d.decided_ts < to_timestamp(%(t1)s)
"""
NORMAL_SQL = """
SELECT count(*), coalesce(avg((d.decision = 'BLOCK')::int), 0),
       coalesce(avg((d.decision = 'REVIEW')::int), 0)
FROM decisions d LEFT JOIN ground_truth g USING (txn_id)
WHERE g.txn_id IS NULL
  AND d.decided_ts >= to_timestamp(%(t0)s) AND d.decided_ts < to_timestamp(%(t1)s)
"""

cfg = get_config()
ROOT = Path(cfg.training.models_dir)
T0 = time.time()
RUN: dict[str, Any] = {"started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "acts": []}


# ---- helpers ---------------------------------------------------------------------------
def say(msg: str) -> None:
    m, s = divmod(int(time.time() - T0), 60)
    print(f"[{m:02d}:{s:02d}] {msg}", flush=True)


def act(n: int, title: str) -> None:
    print(f"\n=== Act {n}: {title} ===", flush=True)
    RUN["acts"].append({"act": n, "title": title, "t_s": round(time.time() - T0, 1)})
    with contextlib.suppress(Exception):  # annotations are decoration, not the demo
        annotate(cfg.grafana, f"Demo act {n}: {title}", "system", ["demo"])


def record(**kw: Any) -> None:
    RUN["acts"][-1].update(kw)


def prom(q: str) -> list[dict[str, Any]]:
    return httpx.get(f"{PROM}/api/v1/query", params={"query": q}, timeout=5).json()["data"][
        "result"
    ]


def prom1(q: str) -> float | None:
    r = prom(q)
    return float(r[0]["value"][1]) if r else None


def sql(query: str, **params: Any) -> tuple:
    with psycopg.connect(cfg.postgres.dsn()) as conn:
        return conn.execute(query, params).fetchone()


def caught(camp: str, t0: float, t1: float) -> tuple[int, float]:
    n, rate = sql(CAUGHT_SQL, camp=camp, t0=t0, t1=t1)
    return int(n), float(rate)


def normal(t0: float, t1: float) -> dict[str, float]:
    n, block, review = sql(NORMAL_SQL, t0=t0, t1=t1)
    return {"txns": int(n), "blocked_pct": 100 * float(block), "review_pct": 100 * float(review)}


def wait_for(what: str, check: Any, timeout_s: float, every_s: float = 10) -> Any:
    """Poll check() until it returns something truthy; narrate check's own output."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        got = check()
        if got:
            return got
        time.sleep(every_s)
    raise SystemExit(f"demo failed: {what} did not happen within {timeout_s:.0f} s")


def compose(args: list[str], demo: bool) -> None:
    subprocess.run([*(DEMO_COMPOSE if demo else COMPOSE), *args], check=True)


# ---- setup -----------------------------------------------------------------------------
def find_seed(root: Path) -> str | None:
    """Newest model trained on the backfill only (no live window, no sequence features)
    with the current dataset schema: the model a clean `make up` + `make train` gives."""
    for d in sorted(root.glob("m*/manifest.json"), reverse=True):
        m = json.loads(d.read_text())
        data = m.get("data", {})
        if (
            data.get("dataset_schema") == DATASET_SCHEMA
            and "live_window_ms" not in data
            and not m.get("embedding_version")
        ):
            return str(m["version"])
    return None


def seed_champion() -> str:
    """The backfill-only starting champion, trained if there is none yet."""
    seed = find_seed(ROOT)
    if seed:
        return seed
    say("no backfill-only model yet: training one (make train), ~3 minutes")
    subprocess.run(
        [*COMPOSE, "run", "--rm", "--no-deps", "-v", "./models:/app/models", "init",
         "python", "-m", "tripwire.training.train"],
        check=True,
    )  # fmt: skip
    seed = find_seed(ROOT)
    if seed is None:
        raise SystemExit("demo failed: training did not register a backfill-only model")
    return seed


def setup() -> str:
    for url in (f"{SIM}/health", f"{RETRAIN}/status"):
        httpx.get(url, timeout=5).raise_for_status()
    for c in httpx.get(f"{SIM}/attacks", timeout=5).json():
        httpx.delete(f"{SIM}/attacks/{c['campaign_id']}", timeout=5)
    seed = seed_champion()
    registry.set_role(ROOT, "champion", seed, "demo: backfill-only starting champion")
    registry.set_role(ROOT, "challenger", None, "demo: start clean")
    # A fresh drift baseline every run, collected on the demo's own normal traffic.
    (ROOT / seed / "drift_baseline.json").unlink(missing_ok=True)
    say(f"champion -> {seed} (backfill only, has never seen the adaptive attacker)")
    say("switching to demo timings (docker-compose.demo.yml) ...")
    compose(["up", "-d", "--wait", "--no-deps", *DEMO_SERVICES], demo=True)
    # A FeatureDrift alert left over from before the demo must not start the retrainer:
    # wait until it clears (the restarted scorer has no PSI yet), then start it afresh.
    wait_for("the previous FeatureDrift alert to clear",
             lambda: not prom('ALERTS{alertname="FeatureDrift"}'), 180, every_s=5)  # fmt: skip
    if httpx.get(f"{RETRAIN}/status", timeout=5).json()["state"] != "idle":
        compose(["up", "-d", "--wait", "--no-deps", "--force-recreate", "retrainer"], demo=True)
    RUN["seed_champion"] = seed
    return seed


# ---- the storyline ---------------------------------------------------------------------
def act_normal() -> None:
    act(1, "normal traffic")
    say(f"simulator at {cfg.simulator.tps} TPS; the scorer collects its drift baseline (60 s)")
    t0 = time.time()

    def ready() -> bool:
        tps = prom1('sum(rate(tripwire_decisions_total{job="scorer"}[30s]))') or 0
        p99 = prom1(
            "histogram_quantile(0.99, sum by (le) "
            '(rate(tripwire_scorer_latency_seconds_bucket{job="scorer"}[1m])))'
        )
        say(f"scoring {tps:.0f} txns/s, p99 {1000 * (p99 or 0):.1f} ms")
        return prom1('max(tripwire_drift_baseline_ready{job="scorer"})') == 1

    wait_for("drift baseline", ready, 240)
    n = normal(t0, time.time())
    say(f"normal traffic: {n['txns']:,} txns, {n['blocked_pct']:.3f} % blocked, "
        f"{n['review_pct']:.3f} % sent to review")  # fmt: skip
    record(normal=n)


def act_card_testing() -> None:
    act(2, "card testing attack -> detection")
    c = httpx.post(f"{SIM}/attacks/card_testing", json={"duration_s": 45}, timeout=5).json()
    camp, t0 = c["campaign_id"], time.time()
    say(f"card testing: 40 stolen cards, 25 tiny charges/s for 45 s ({camp})")
    for _ in range(6):
        time.sleep(10)
        n, rate = caught(camp, t0, time.time())
        say(f"card testing so far: {n:,} txns, {100 * rate:.1f} % blocked or sent to review")
    n, rate = caught(camp, t0, time.time())
    # Chargebacks for the first charges arrive within seconds (demo clock): their devices
    # go into the RedisBloom filter, and the attacker's next txns come from flagged devices.
    secs = int(time.time() - t0)
    hits = prom1(f"sum(increase(tripwire_compromised_device_txns_total[{secs}s]))") or 0
    # Normal customers hit the filter too: a friendly-fraud dispute flags a real device.
    before = prom1(
        f"sum(increase(tripwire_compromised_device_txns_total[{secs}s] offset {secs + 5}s))"
    )
    say(
        f"RedisBloom: {hits:,.0f} txns came from devices already tied to confirmed fraud, "
        f"against {before or 0:,.0f} in the {secs} s of normal traffic before the attack"
    )
    record(
        campaign=camp,
        txns=n,
        caught_pct=round(100 * rate, 2),
        bloom_hits=round(hits),
        bloom_hits_normal_before=round(before or 0),
    )


def act_adaptive() -> tuple[str, float]:
    act(3, "adaptive attacker evades")
    c = httpx.post(f"{SIM}/attacks/adaptive", json={"duration_s": 1800}, timeout=5).json()
    camp, t0 = c["campaign_id"], time.time()
    say(f"adaptive attacker launched ({camp}); it removes a signal each time 30 % is caught")
    levels: list[dict[str, Any]] = []

    def evading() -> bool:
        level = int(prom1("tripwire_sim_adaptive_level") or 0)
        n, rate = caught(camp, time.time() - 30, time.time())
        say(f"attacker level {level}, caught in the last 30 s: {100 * rate:.1f} % of {n}")
        levels.append({"t_s": round(time.time() - T0), "level": level, "caught_pct": 100 * rate})
        # Evading = it has stopped climbing: well under its 30 % climb trigger.
        return level >= 2 and n >= 100 and rate < 0.15

    wait_for("evasion (attacker at level 2+, under 15 % caught)", evading, 360)
    record(campaign=camp, timeline=levels)
    return camp, t0


def act_drift(camp: str) -> None:
    act(4, "drift alert")
    say("waiting for the FeatureDrift alert (max PSI > 0.2 for 2 minutes)")

    def firing() -> bool:
        rows = prom('tripwire_feature_psi{job="scorer"}')
        psi = {x["metric"]["feature"]: float(x["value"][1]) for x in rows}
        top = sorted(psi.items(), key=lambda kv: -kv[1])[:3]
        state = prom('ALERTS{alertname="FeatureDrift"}')
        alert = state[0]["metric"]["alertstate"] if state else "inactive"
        n, rate = caught(camp, time.time() - 30, time.time())
        say(f"PSI {', '.join(f'{k} {v:.2f}' for k, v in top)} | alert {alert} | "
            f"attacker caught {100 * rate:.1f} %")  # fmt: skip
        if alert == "firing":
            record(psi_top=dict(top))
            return True
        return False

    wait_for("FeatureDrift firing", firing, 600)
    # When did it start? The alert can go pending during card testing already: any
    # attack traffic moves the PSI, not only the evasion.
    when = alert_since()
    say(", ".join(f"alert {k} since {v // 60:02d}:{v % 60:02d}" for k, v in when.items()))
    record(alert_since_s=when)


def alert_since() -> dict[str, int]:
    """Seconds into the demo at which FeatureDrift first went pending / firing."""
    r = httpx.get(
        f"{PROM}/api/v1/query_range",
        params={"query": 'ALERTS{alertname="FeatureDrift"}', "start": T0, "end": time.time(),
                "step": 5},
        timeout=5,
    ).json()["data"]["result"]  # fmt: skip
    since: dict[str, int] = {}
    for x in r:  # start of the last unbroken stretch: an earlier one is a different alert
        ts = [float(t) for t, _ in x["values"]]
        i = len(ts) - 1
        while i > 0 and ts[i] - ts[i - 1] <= 10:
            i -= 1
        since[x["metric"]["alertstate"]] = int(ts[i] - T0)
    return since


def act_retrain() -> dict[str, Any]:
    act(5, "retrain -> shadow -> promotion")
    seen: list[str] = []

    def done() -> dict[str, Any] | None:
        s = httpx.get(f"{RETRAIN}/status", timeout=5).json()
        if not seen or seen[-1] != s["state"]:
            seen.append(s["state"])
            record(states=list(seen))
        extra = f", challenger {s['challenger']}" if s["challenger"] else ""
        say(f"retrainer: {s['state']} for {s['seconds_in_state']} s{extra}")
        if s["state"] == "cooldown" and "shadow" in seen:
            return s
        if s["state"] == "cooldown" and "training" in seen:
            raise SystemExit("demo failed: training failed (see make logs S=retrainer)")
        return None

    s = wait_for("promotion decision", done, 900)
    ev = s["last_evaluation"]
    with psycopg.connect(cfg.postgres.dsn()) as conn:
        verdict, version, detail = conn.execute(
            "SELECT event, model_version, detail FROM model_events "
            "WHERE event IN ('promoted', 'rejected') ORDER BY at DESC LIMIT 1"
        ).fetchone()
    say(f"challenger {version} {verdict}: {detail.get('why')}")
    say(
        f"on final labels: champion caught {ev.get('champion_fraud_caught')} of "
        f"{ev.get('labelled_fraud')} frauds, challenger {ev.get('challenger_fraud_caught')}"
    )
    record(verdict=verdict, challenger=version, evaluation=ev)
    return {"verdict": verdict, "version": version, "at": time.time()}


def act_recovery(camp: str, promo: dict[str, Any]) -> None:
    act(6, "recovery")
    if promo["verdict"] != "promoted":
        say("the challenger was rejected, so there is no recovery to show")
        record(recovered=False)
        return
    before = caught(camp, promo["at"] - 120, promo["at"] - 10)
    time.sleep(70)  # the scorer reloads the champion within a few seconds; let it serve
    after = caught(camp, promo["at"] + 10, time.time())
    nb = normal(promo["at"] - 120, promo["at"] - 10)
    na = normal(promo["at"] + 10, time.time())
    level = int(prom1("tripwire_sim_adaptive_level") or 0)
    say(f"adaptive attacker (level {level}) caught: {100 * before[1]:.1f} % before promotion "
        f"-> {100 * after[1]:.1f} % after ({after[0]:,} txns)")  # fmt: skip
    say(f"normal txns blocked: {nb['blocked_pct']:.3f} % before -> {na['blocked_pct']:.3f} % after")
    record(
        caught_before_pct=round(100 * before[1], 2),
        caught_after_pct=round(100 * after[1], 2),
        txns_after=after[0],
        normal_before=nb,
        normal_after=na,
        attacker_level=level,
    )


def teardown(camp: str | None) -> None:
    if camp:
        httpx.delete(f"{SIM}/attacks/{camp}", timeout=5)
    say("restoring normal timings ...")
    compose(["up", "-d", "--wait", "--no-deps", *DEMO_SERVICES], demo=False)


def main() -> None:
    camp = None
    try:
        setup()
        act_normal()
        act_card_testing()
        camp, _ = act_adaptive()
        act_drift(camp)
        promo = act_retrain()
        act_recovery(camp, promo)
        RUN["result"] = "completed"
    except SystemExit as e:
        RUN["result"] = str(e)
        print(e, file=sys.stderr)
    finally:
        RUN["duration_s"] = round(time.time() - T0, 1)
        out = Path("results") / f"demo-{RUN['started'].replace(':', '')}.json"
        out.write_text(json.dumps(RUN, indent=2, default=str))
        m, s = divmod(int(RUN["duration_s"]), 60)
        print(f"\nstoryline {RUN['result']} in {m} min {s} s -> {out}", flush=True)
        teardown(camp)
    sys.exit(0 if RUN["result"] == "completed" else 1)


if __name__ == "__main__":
    main()
