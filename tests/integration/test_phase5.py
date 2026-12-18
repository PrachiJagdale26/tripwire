"""Phase 5 acceptance: drift, retrain + shadow + promotion, rules fallback under chaos,
stale-feature mode, replay backtests.

Needs `make up` with a champion trained in Phase 5 (it carries a drift reference). The
arms-race test reads the record of a full adaptive-attack loop (see results/phase5.md);
the chaos tests inject faults themselves and restore the stack afterwards.
"""

import json
import os
import subprocess
import time

import httpx
import psycopg
import pytest
from helpers import prom, prom_value

from tripwire.common.config import get_config
from tripwire.monitoring.drift import DRIFT_FEATURES

pytestmark = pytest.mark.integration
RETRAINER, CHAOS = "http://localhost:8003", "http://localhost:8004"
SCORER = 'job="scorer"'


@pytest.fixture(scope="module")
def cfg():
    get_config.cache_clear()
    return get_config()


@pytest.fixture(scope="module")
def pg(cfg):
    with psycopg.connect(cfg.postgres.dsn(), autocommit=True) as conn:
        yield conn


def compose(*args, env=None):
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True,
                   env={**os.environ, **(env or {})})  # fmt: skip


def degraded(reason_re: str) -> float:
    q = f'sum(tripwire_degraded_decisions_total{{reason=~"{reason_re}"}})'
    return prom_value(q) or 0.0


def wait_for(fn, timeout_s: float, every_s: float = 2.0):
    end = time.time() + timeout_s
    while time.time() < end:
        v = fn()
        if v:
            return v
        time.sleep(every_s)
    return fn()


# ---- drift ---------------------------------------------------------------------------
def test_scorer_reports_psi_for_every_monitored_feature():
    got = wait_for(lambda: {r["metric"]["feature"] for r in prom("tripwire_feature_psi")}, 60)
    assert got == set(DRIFT_FEATURES)


def test_retrainer_and_shadow_scorer_are_up():
    s = httpx.get(f"{RETRAINER}/status", timeout=5).json()
    assert s["state"] in ("idle", "waiting_for_labels", "training", "shadow", "cooldown")
    assert prom_value('up{job="shadow-scorer"}') == 1


# ---- the arms race (recorded by the full loop run) -------------------------------------
def test_arms_race_drift_retrain_shadow_promotion_recorded(pg):
    rows = pg.execute(
        "SELECT event, model_version, detail, at FROM model_events ORDER BY at"
    ).fetchall()
    events = [r[0] for r in rows]
    assert "drift" in events and "challenger" in events and "promoted" in events, events
    promotions = [r for r in rows if r[0] == "promoted"]
    for _, _, d, _ in promotions:
        assert d["challenger_net_usd"] > d["champion_net_usd"]
        assert d["labelled_fraud"] >= get_config().retrain.min_labelled_fraud
    # Recovery, measured where both models saw the same attack: during shadow, on the
    # adaptive txns (ground truth, dashboards only). After promotion the attacker adapts
    # again, which is the next round, reported in results/phase5.md. Later promotions
    # (e.g. one judged on card testing, results/phase6.md) had no adaptive traffic in
    # shadow, so the arms-race one is looked up rather than assumed to be the last.
    gaps = {}
    for _, version, _, _ in promotions:
        champ, chall = pg.execute(
            """
            SELECT avg((d.decision <> 'ALLOW')::int), avg((s.decision <> 'ALLOW')::int)
            FROM shadow_decisions s
            JOIN decisions d USING (txn_id)
            JOIN ground_truth g USING (txn_id)
            WHERE s.model_version = %s AND g.attack_type = 'adaptive' AND NOT d.degraded
            """,
            (version,),
        ).fetchone()
        if champ is not None and chall is not None:
            gaps[version] = (float(champ), float(chall))
    print(f"ARMS RACE adaptive caught in shadow (champion, challenger): {gaps}")
    assert any(chall > champ + 0.3 for champ, chall in gaps.values()), gaps


def test_shadow_decisions_cover_the_same_txns(pg):
    n_shadow, n_matched = pg.execute(
        "SELECT count(*), count(d.txn_id) FROM shadow_decisions s"
        " LEFT JOIN decisions d USING (txn_id)"
    ).fetchone()
    assert n_shadow > 1000 and n_matched / n_shadow > 0.99


# ---- chaos ---------------------------------------------------------------------------
@pytest.fixture
def scorer_via_proxy():
    compose("--profile", "chaos", "up", "-d", "--wait", "redis-chaos", "scorer",
            env={"SCORER_FEAST_REDIS": "redis-chaos:6380"})  # fmt: skip
    time.sleep(15)
    try:
        yield
    finally:
        httpx.post(f"{CHAOS}/latency", json={"ms": 0}, timeout=5)
        compose("up", "-d", "--wait", "scorer")
        compose("--profile", "chaos", "stop", "redis-chaos")


def test_redis_latency_falls_back_to_rules_within_budget(scorer_via_proxy):
    before = degraded("feature_store_timeout|breaker_open")
    httpx.post(f"{CHAOS}/latency", json={"ms": 100, "jitter_ms": 20}, timeout=5).raise_for_status()
    time.sleep(45)
    p99 = prom_value(
        "histogram_quantile(0.99, sum by (le) "
        f"(rate(tripwire_scorer_latency_seconds_bucket{{{SCORER}}}[30s])))"
    )
    rate = prom_value(f"sum(rate(tripwire_decisions_total{{{SCORER}}}[30s]))")
    during = degraded("feature_store_timeout|breaker_open") - before
    print(f"CHAOS redis +100 ms: p99 {p99 * 1000:.1f} ms, {rate:.0f} decisions/s, "
          f"{during:.0f} degraded")  # fmt: skip
    assert during > 1000, "rules decided while Redis was slow"
    assert rate > 150, "decisions kept flowing"
    assert p99 < 0.05, "inside the 50 ms budget"
    httpx.post(f"{CHAOS}/latency", json={"ms": 0}, timeout=5)
    time.sleep(10)
    settled = degraded("feature_store_timeout|breaker_open")
    time.sleep(20)
    assert degraded("feature_store_timeout|breaker_open") - settled < 50, "model back in charge"
    assert prom_value("max(tripwire_scorer_breaker_open)") == 0


def test_paused_stream_processor_puts_scorer_in_stale_mode():
    before = degraded("stale_features")
    compose("pause", "stream-processor")
    try:
        assert wait_for(lambda: prom_value("max(tripwire_scorer_features_stale)") == 1, 40)
        time.sleep(10)
        assert degraded("stale_features") - before > 500
    finally:
        compose("unpause", "stream-processor")
    assert wait_for(lambda: prom_value("max(tripwire_scorer_features_stale)") == 0, 90)


# ---- replay --------------------------------------------------------------------------
def test_replay_writes_backtest_rows(pg):
    start = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 600))
    out = subprocess.run(
        ["make", "-s", "replay", f"FROM={start}", "MINUTES=2"],
        check=True, capture_output=True, text=True,
    ).stdout  # fmt: skip
    s = json.loads(out[out.index("{") :])
    print("REPLAY", json.dumps({k: s[k] for k in ("rows", "agreement_with_live", "seconds")}))
    assert s["rows"] > 10_000
    assert s["rows_dropped_same_ms_collision"] <= max(10, 1e-4 * s["txns_read"])
    n = pg.execute("SELECT count(*) FROM backtest WHERE run_id = %s", (s["run_id"],)).fetchone()
    assert n[0] == s["rows"]
    assert s["agreement_with_live"] > 0.95, "offline replay reproduces live decisions"
