"""Phase 4 acceptance: delayed labels, analyst capacity, cohort maturity, dashboards.

Needs `make up` running for at least ~15 minutes with some attacks launched, so labels
from both sources and several cohort snapshots exist.
"""

import time

import httpx
import psycopg
import pytest
from helpers import outside_demos, prom_value

from tripwire.common.config import get_config

pytestmark = pytest.mark.integration
SIM = "http://localhost:8001"
DASHBOARDS = ["tripwire-sre", "tripwire-ml", "tripwire-business"]


@pytest.fixture(scope="module")
def cfg():
    get_config.cache_clear()
    return get_config()


@pytest.fixture(scope="module")
def pg(cfg):
    with psycopg.connect(cfg.postgres.dsn(), autocommit=True) as conn:
        yield conn


def one(pg, sql, *args):
    return pg.execute(sql, args).fetchone()


def test_labels_arrive_from_both_sources_with_configured_delays(pg, cfg):
    # make demo compresses chargeback delays for txns made during a demo: skip those.
    demo_sql, demo_params = outside_demos("txn_ts")
    rows = {
        r[0]: r[1:]
        for r in pg.execute(
            "SELECT source, count(*), min(extract(epoch FROM label_ts - txn_ts)),"
            " max(extract(epoch FROM label_ts - txn_ts)) FROM labels"
            " WHERE reason IS DISTINCT FROM 'test'"  # test_phase2's synthetic chargeback
            + demo_sql
            + " GROUP BY source",
            demo_params,
        )
    }
    assert set(rows) == {"chargeback", "analyst"}, rows
    n, lo, hi = rows["chargeback"]
    sim = cfg.simulator
    day = sim.seconds_per_sim_day
    assert n > 100
    assert lo >= sim.chargeback.min_days * day - 1 and hi <= sim.chargeback.max_days * day + 1
    n, lo, _ = rows["analyst"]
    assert n > 0 and lo >= cfg.analysts.min_review_s, "no instant analyst verdicts"
    # Labels are stored when they arrive, never before their label time. Checked over the
    # last hour: older rows predate two Phase 5 fixes (results/phase5.md, "What broke").
    early = one(
        pg,
        "SELECT count(*) FROM labels WHERE received_ts < label_ts - interval '2 s'"
        " AND received_ts > now() - interval '1 hour'",
    )
    assert early[0] == 0


def test_analysts_only_review_queued_decisions(pg):
    """The queue is fed by REVIEW decisions. The decision log keeps a txn's first decision;
    a scorer restart re-scores uncommitted txns (at-least-once) with fresher features, so
    a txn first logged as ALLOW can be re-decided REVIEW and reach the queue. Rare.
    Checked over the last hour: before Phase 5's txn-id fix, repeated ids joined verdicts
    to other txns' decisions (results/phase5.md)."""
    # make demo restarts the scorer twice per run, so it re-scores more: skip demos.
    demo_sql, demo_params = outside_demos("d.decided_ts")
    bad, total = pg.execute(
        "SELECT count(*) FILTER (WHERE d.decision <> 'REVIEW'), count(*)"
        " FROM labels l JOIN decisions d USING (txn_id) WHERE l.source = 'analyst'"
        " AND l.label_ts > now() - interval '1 hour'" + demo_sql,
        demo_params,
    ).fetchone()
    assert total > 0 and bad <= max(1, 0.01 * total), (bad, total)


def test_analyst_throughput_bounded_by_capacity(cfg):
    cap = prom_value("tripwire_analyst_capacity_per_hour")
    assert cap == cfg.analysts.capacity_per_hour
    assert prom_value("tripwire_analyst_queue_depth") is not None
    done = prom_value('sum(increase(tripwire_analyst_reviews_total{outcome!="expired"}[10m]))')
    assert done is not None and done > 0
    burst = 50  # ReviewQueue's budget cap
    assert done <= cap / 6 * 1.05 + burst, f"{done} reviews in 10m at {cap}/h"


def test_ground_truth_recorded(pg):
    n, kinds = one(pg, "SELECT count(*), array_agg(DISTINCT attack_type) FROM ground_truth")
    assert n > 0 and {"card_testing", "account_takeover", "mule_ring"} <= set(kinds)


def test_cohort_pending_falls_as_labels_mature(pg):
    # Snapshots taken under make demo's 60 s label maturity are not comparable: skip them.
    demo_sql, demo_params = outside_demos("measured_at")
    rows = pg.execute(
        "SELECT cohort_start, flagged_pending_pct FROM cohort_metrics"
        " WHERE flagged > 0" + demo_sql + " ORDER BY cohort_start, measured_at",
        demo_params,
    ).fetchall()
    series: dict = {}
    for cohort, pct in rows:
        series.setdefault(cohort, []).append(float(pct))
    multi = {c: s for c, s in series.items() if len(s) >= 2}
    assert multi, "need a flagged cohort measured at least twice"
    for c, s in multi.items():
        assert all(b <= a + 1e-6 for a, b in zip(s[:-1], s[1:], strict=True)), (
            f"pending rose for {c}: {s}"
        )
    assert any(s[0] - s[-1] >= 10 for s in multi.values()), "no cohort matured visibly"
    matured = pg.execute(
        "SELECT count(*) FROM cohort_metrics WHERE flagged > 0 AND age_s > %s"
        " AND flagged_pending_pct > 0" + demo_sql,
        [get_config().labels.maturity_s + get_config().labels.cohort_bucket_s, *demo_params],
    ).fetchone()
    assert matured[0] == 0, "cohorts past the chargeback window have nothing pending"


def _panels(dash):
    for p in dash["panels"]:
        if p.get("type") == "row":
            yield from p.get("panels", [])
        else:
            yield p


@pytest.mark.parametrize("uid", DASHBOARDS)
def test_every_panel_returns_data(cfg, uid):
    auth, url = cfg.grafana.auth, cfg.grafana.url
    dash = httpx.get(f"{url}/api/dashboards/uid/{uid}", auth=auth, timeout=5).json()["dashboard"]
    empty = []
    for p in _panels(dash):
        if not p.get("targets"):
            continue
        queries = [
            {**t, "datasource": t.get("datasource", p["datasource"]),
             "intervalMs": 15000, "maxDataPoints": 200}
            for t in p["targets"]
        ]  # fmt: skip
        r = httpx.post(
            f"{url}/api/ds/query",
            auth=auth,
            timeout=30,
            json={"queries": queries, "from": "now-3h", "to": "now"},
        )
        assert r.status_code == 200, (p["title"], r.text[:300])
        frames = [f for res in r.json()["results"].values() for f in res.get("frames", [])]
        values = sum(
            1
            for f in frames
            for field, col in zip(
                f["schema"]["fields"], f.get("data", {}).get("values", []), strict=False
            )
            if field.get("type") != "time"
            for v in col
            if v is not None
        )
        if values == 0:
            empty.append(p["title"])
    assert not empty, f"{uid}: panels with no data: {empty}"


def test_attack_annotation_on_all_dashboards(cfg):
    auth, url = cfg.grafana.auth, cfg.grafana.url
    start = time.time()
    r = httpx.post(f"{SIM}/attacks/card_testing", json={"duration_s": 20}, timeout=10)
    assert r.status_code == 200, r.text
    campaign = r.json()["campaign_id"]
    found = httpx.get(
        f"{url}/api/annotations",
        auth=auth,
        timeout=5,
        params={"tags": ["tripwire", "attack"], "from": int(start * 1000) - 5000},
    ).json()
    assert any(campaign in a["text"] for a in found), found
    for uid in DASHBOARDS:
        dash = httpx.get(f"{url}/api/dashboards/uid/{uid}", auth=auth, timeout=5).json()
        tag_sets = [
            set(a["target"]["tags"])
            for a in dash["dashboard"]["annotations"]["list"]
            if a.get("enable") and a.get("target", {}).get("type") == "tags"
        ]
        assert {"tripwire", "attack"} in tag_sets, uid
