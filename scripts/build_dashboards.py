"""Source of truth for the provisioned Grafana dashboards.

Run `make dashboards` after editing; it rewrites infra/grafana/dashboards/*.json.
All three dashboards share the same annotation streams (attack, deploy, chaos, drift).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

OUT = Path(__file__).resolve().parents[1] / "infra/grafana/dashboards"
PROM = {"type": "prometheus", "uid": "prometheus"}
PG = {"type": "grafana-postgresql-datasource", "uid": "postgres"}
Panel = dict[str, Any]


def annotations() -> dict[str, Any]:
    items: list[dict[str, Any]] = [
        {
            "builtIn": 1,
            "datasource": {"type": "grafana", "uid": "-- Grafana --"},
            "enable": True,
            "hide": True,
            "iconColor": "rgba(0, 211, 255, 1)",
            "name": "Annotations & Alerts",
            "type": "dashboard",
        }
    ]
    for name, tag, color in [
        ("Attack launches", "attack", "red"),
        ("Model deploys", "deploy", "blue"),
        ("Chaos events", "chaos", "yellow"),
        ("Drift alerts", "drift", "orange"),
    ]:
        items.append(
            {
                "datasource": {"type": "grafana", "uid": "-- Grafana --"},
                "enable": True,
                "iconColor": color,
                "name": name,
                "target": {
                    "type": "tags",
                    "tags": ["tripwire", tag],
                    "matchAny": False,
                    "limit": 200,
                },
            }
        )
    return {"list": items}


class Layout:
    """Places panels left to right, wrapping at 24 columns."""

    def __init__(self) -> None:
        self.x = self.y = self.row_h = 0
        self.panels: list[Panel] = []

    def add(self, p: Panel, w: int, h: int) -> None:
        if self.x + w > 24:
            self.x, self.y, self.row_h = 0, self.y + self.row_h, 0
        p["gridPos"] = {"x": self.x, "y": self.y, "w": w, "h": h}
        p["id"] = len(self.panels) + 1
        self.panels.append(p)
        self.x += w
        self.row_h = max(self.row_h, h)

    def row(self, title: str) -> None:
        if self.x:
            self.x, self.y, self.row_h = 0, self.y + self.row_h, 0
        self.add({"type": "row", "title": title, "collapsed": False, "panels": []}, 24, 1)
        self.x, self.y, self.row_h = 0, self.y + 1, 0


def target(expr: str, legend: str, ref: str = "A") -> dict[str, Any]:
    return {"refId": ref, "datasource": PROM, "expr": expr, "legendFormat": legend}


def stat(
    title: str,
    expr: str,
    legend: str,
    *,
    updown: bool = False,
    unit: str = "short",
    green_from: float = 1,
) -> Panel:
    p: Panel = {
        "type": "stat",
        "title": title,
        "datasource": PROM,
        "targets": [target(expr, legend)],
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"]},
            "colorMode": "background",
            "graphMode": "none",
            "textMode": "value_and_name",
        },
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "thresholds": {
                    "mode": "absolute",
                    "steps": [
                        {"color": "red", "value": None},
                        {"color": "green", "value": green_from},
                    ],
                },
            },
            "overrides": [],
        },
    }
    if updown:
        p["fieldConfig"]["defaults"]["mappings"] = [
            {"type": "value", "options": {"0": {"text": "DOWN"}, "1": {"text": "UP"}}}
        ]
    return p


def ts(title: str, exprs: list[tuple[str, str]], unit: str = "short", stack: bool = False) -> Panel:
    custom = {"stacking": {"mode": "normal"}, "fillOpacity": 30} if stack else {}
    return {
        "type": "timeseries",
        "title": title,
        "datasource": PROM,
        "targets": [target(e, lg, chr(65 + i)) for i, (e, lg) in enumerate(exprs)],
        "fieldConfig": {"defaults": {"unit": unit, "custom": custom}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}},
    }


def sql_ts(
    title: str, sql: str, unit: str = "short", stack: bool = False, bars: bool = False
) -> Panel:
    custom: dict[str, Any] = {"stacking": {"mode": "normal"}, "fillOpacity": 40} if stack else {}
    if bars:
        custom.update(drawStyle="bars", fillOpacity=60)
    return {
        "type": "timeseries",
        "title": title,
        "datasource": PG,
        "targets": [
            {"refId": "A", "datasource": PG, "format": "time_series", "rawQuery": True,
             "editorMode": "code", "rawSql": sql}
        ],
        "fieldConfig": {"defaults": {"unit": unit, "custom": custom}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "right"}},
    }  # fmt: skip


def sql_table(title: str, sql: str) -> Panel:
    return {
        "type": "table",
        "title": title,
        "datasource": PG,
        "targets": [
            {"refId": "A", "datasource": PG, "format": "table", "rawQuery": True,
             "editorMode": "code", "rawSql": sql}
        ],
        "fieldConfig": {"defaults": {}, "overrides": []},
        "options": {"showHeader": True},
    }  # fmt: skip


def sql_stat(title: str, sql: str, unit: str = "short") -> Panel:
    return {
        "type": "stat",
        "title": title,
        "datasource": PG,
        "targets": [
            {"refId": "A", "datasource": PG, "format": "table", "rawQuery": True,
             "editorMode": "code", "rawSql": sql}
        ],
        "fieldConfig": {
            "defaults": {"unit": unit, "color": {"mode": "fixed", "fixedColor": "green"}},
            "overrides": [],
        },
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value",
                    "graphMode": "none", "textMode": "value_and_name"},
    }  # fmt: skip


LATEST_COHORTS = """
SELECT DISTINCT ON (cohort_start) *
FROM cohort_metrics
WHERE $__timeFilter(cohort_start) AND measured_at > now() - interval '5 minutes'
ORDER BY cohort_start, measured_at DESC
"""


def text(md: str) -> Panel:
    return {"type": "text", "title": "", "options": {"mode": "markdown", "content": md}}


BURN = (
    '(1 - sum(rate(tripwire_scorer_latency_seconds_bucket{{job="scorer",le="0.05"}}[{w}]))'
    ' / sum(rate(tripwire_scorer_latency_seconds_count{{job="scorer"}}[{w}]))) / 0.01'
)
CHAMPION_ONLY = ("tripwire_scorer_", "tripwire_score", "tripwire_decision_e2e")


def q(quantile: float, metric: str, by: str) -> str:
    # the shadow scorer exports the same names: scorer panels show the champion (job=scorer)
    sel = '{job="scorer"}' if metric.startswith(CHAMPION_ONLY) else ""
    return f"histogram_quantile({quantile}, sum by (le, {by}) (rate({metric}_bucket{sel}[1m])))"


def dashboard(uid: str, title: str, layout: Layout) -> dict[str, Any]:
    return {
        "uid": uid,
        "title": title,
        "tags": ["tripwire"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "refresh": "5s",
        "editable": False,
        "time": {"from": "now-15m", "to": "now"},
        "annotations": annotations(),
        "panels": layout.panels,
    }


def sre() -> dict[str, Any]:
    L = Layout()
    L.row("Platform health")
    L.add(stat("Dependencies", "tripwire_dependency_up", "{{dependency}}", updown=True), 10, 4)
    L.add(stat("Scrape targets", "up", "{{job}}", updown=True), 10, 4)
    L.add(
        stat("Kafka topics present", "sum(tripwire_kafka_topic_present)", "topics", green_from=7),
        4,
        4,
    )
    L.row("Streaming")
    L.add(
        ts(
            "Throughput (events/s)",
            [
                ("sum by (kind) (rate(tripwire_sim_events_total[1m]))", "produced {{kind}}"),
                (
                    'sum(rate(tripwire_stream_events_total{topic="transactions",result="ok"}[1m]))',
                    "stream processed",
                ),
                ('sum(rate(tripwire_stream_events_total{result="dlq"}[1m]))', "dead-lettered"),
            ],
            "ops",
        ),
        12,
        8,
    )
    L.add(
        ts(
            "Consumer lag per group",
            [("sum by (group) (tripwire_consumer_lag_messages)", "{{group}}")],
        ),
        12,
        8,
    )
    L.add(
        ts(
            "Feature freshness (now − latest pushed event)",
            [("time() - tripwire_feature_view_latest_event_ts_seconds", "{{view}}")],
            "s",
        ),
        8,
        8,
    )
    L.add(
        ts(
            "Feast push latency",
            [
                (q(0.5, "tripwire_feature_push_seconds", "view"), "{{view}} p50"),
                (q(0.99, "tripwire_feature_push_seconds", "view"), "{{view}} p99"),
            ],
            "s",
        ),
        8,
        8,
    )
    L.add(
        ts(
            "Event time → features written",
            [
                (q(0.5, "tripwire_stream_event_age_seconds", "job"), "p50"),
                (q(0.99, "tripwire_stream_event_age_seconds", "job"), "p99"),
            ],
            "s",
        ),
        8,
        8,
    )
    L.row("Scoring pipeline (budget: p99 < 50 ms, Kafka read -> decision)")
    L.add(
        ts(
            "Scoring latency per txn",
            [
                (q(0.5, "tripwire_scorer_latency_seconds", "job"), "p50"),
                (q(0.95, "tripwire_scorer_latency_seconds", "job"), "p95"),
                (q(0.99, "tripwire_scorer_latency_seconds", "job"), "p99"),
                ("vector(0.05)", "budget"),
            ],
            "s",
        ),
        8,
        8,
    )
    L.add(
        ts(
            "Stage p99 (per txn)",
            [(q(0.99, "tripwire_scorer_stage_seconds", "stage"), "{{stage}}")],
            "s",
        ),
        8,
        8,
    )
    L.add(
        ts(
            "Event time -> decision",
            [
                (q(0.5, "tripwire_decision_e2e_seconds", "job"), "p50"),
                (q(0.99, "tripwire_decision_e2e_seconds", "job"), "p99"),
                ('sum(tripwire_consumer_lag_messages{group="scorer"})', "lag (msgs)"),
            ],
            "s",
        ),
        8,
        8,
    )
    L.add(
        ts(
            "Decision log (Postgres)",
            [
                ("sum(rate(tripwire_decision_log_rows_total[1m]))", "rows written/s"),
                ("sum(rate(tripwire_decision_log_dropped_total[1m]))", "dropped/s"),
                ("sum(rate(tripwire_decision_log_failures_total[1m]))", "failed writes/s"),
            ],
        ),
        12,
        6,
    )
    L.add(
        ts(
            "Latency SLO burn rate (SLO: 99 % of txns < 50 ms)",
            [
                (BURN.format(w="5m"), "burn 5m"),
                (BURN.format(w="1h"), "burn 1h"),
                ("vector(14.4)", "page: 14.4x for 5m (and 1x for 1h)"),
            ],
        ),
        12,
        6,
    )
    L.row("Degraded modes (chaos: Redis latency, stream processor paused)")
    L.add(
        ts(
            "Degraded decisions (share of all)",
            [
                (
                    "sum by (reason) (rate(tripwire_degraded_decisions_total[1m]))"
                    ' / scalar(sum(rate(tripwire_decisions_total{job="scorer"}[1m])))',
                    "{{reason}}",
                ),
                ("vector(0)", "none"),
            ],
            "percentunit",
            stack=True,
        ),
        8,
        7,
    )
    L.add(
        ts(
            "Breaker and staleness",
            [
                ("max(tripwire_scorer_breaker_open)", "breaker open"),
                ("max(tripwire_scorer_features_stale)", "features stale"),
            ],
        ),
        8,
        7,
    )
    L.add(
        ts(
            "Feature fetch misses and stream lag seen by the scorer",
            [
                (
                    "sum by (why) (rate(tripwire_scorer_fetch_failures_total[1m])) or vector(0)",
                    "fetch {{why}}/s",
                ),
                ("max(tripwire_scorer_seen_stream_lag_messages)", "stream lag (msgs)"),
            ],
        ),
        8,
        7,
    )
    L.row("Probe")
    L.add(
        ts(
            "Probe check latency",
            [
                (q(0.5, "tripwire_dependency_check_seconds", "dependency"), "{{dependency}} p50"),
                (q(0.99, "tripwire_dependency_check_seconds", "dependency"), "{{dependency}} p99"),
            ],
            "s",
        ),
        24,
        7,
    )
    return dashboard("tripwire-sre", "Tripwire · SRE", L)


def ml() -> dict[str, Any]:
    L = Layout()
    L.row("Serving model")
    champ = stat(
        "Champion",
        'max by (version, review, block) (tripwire_model_info{role="champion"})',
        "{{version}} · review ≥ {{review}} · block ≥ {{block}}",
        green_from=0,
    )
    champ["targets"][0]["instant"] = True  # the model serving now, not every one in range
    champ["options"]["textMode"] = "name"
    L.add(champ, 8, 6)
    L.add(
        ts(
            "Decisions by band",
            [
                (
                    'sum by (decision) (rate(tripwire_decisions_total{job="scorer"}[1m]))',
                    "{{decision}}",
                )
            ],
            "ops",
            stack=True,
        ),
        8,
        6,
    )
    L.add(
        ts(
            "Score quantiles",
            [
                (q(0.5, "tripwire_score", "job"), "p50"),
                (q(0.99, "tripwire_score", "job"), "p99"),
                (q(0.999, "tripwire_score", "job"), "p99.9"),
            ],
            "percentunit",
        ),
        8,
        6,
    )
    L.row("Redis fraud primitives: confirmed-fraud devices (RedisBloom, fp:bf:compromised_devices)")
    L.add(
        ts(
            "Devices tied to confirmed fraud: added to the Bloom filter vs txns seen from them",
            [
                (
                    'sum(rate(tripwire_stream_events_total{topic="chargebacks",result="ok"}[1m]))',
                    "chargebacks (device added)",
                ),
                (
                    "sum(rate(tripwire_compromised_device_txns_total[1m]))",
                    "txns from a flagged device",
                ),
            ],
            "ops",
        ),
        24,
        6,
    )
    L.row("Drift, retraining and shadow (the adaptive attacker's arms race)")
    L.add(
        ts(
            "PSI: live traffic (last 10 min) vs the champion's first 10 min live",
            [("tripwire_feature_psi", "{{feature}}"), ("vector(0.2)", "drift alert")],
        ),
        12,
        8,
    )
    L.add(
        sql_ts(
            "Adaptive attack caught (REVIEW or BLOCK), champion vs challenger, per minute",
            "SELECT date_trunc('minute', d.decided_ts) AS time, 'champion' AS metric,"
            " avg((d.decision <> 'ALLOW')::int) AS value"
            " FROM decisions d JOIN ground_truth g USING (txn_id)"
            " WHERE $__timeFilter(d.decided_ts) AND g.attack_type = 'adaptive' GROUP BY 1"
            " UNION ALL"
            " SELECT date_trunc('minute', s.decided_ts), 'challenger ' || s.model_version,"
            " avg((s.decision <> 'ALLOW')::int)"
            " FROM shadow_decisions s JOIN ground_truth g USING (txn_id)"
            " WHERE $__timeFilter(s.decided_ts) AND g.attack_type = 'adaptive'"
            " GROUP BY 1, 2 ORDER BY 1",
            "percentunit",
        ),
        12,
        8,
    )
    L.add(
        ts(
            "Adaptive attacker level and retrainer state",
            [
                ("max(tripwire_sim_adaptive_level)", "attacker level"),
                ('max(tripwire_retrainer_state{state="waiting_for_labels"}) * 1', "waiting"),
                ('max(tripwire_retrainer_state{state="training"}) * 2', "training"),
                ('max(tripwire_retrainer_state{state="shadow"}) * 3', "shadow"),
            ],
        ),
        8,
        7,
    )
    L.add(
        sql_table(
            "Model events (drift, retrain, promotion)",
            "SELECT at AS time, event, model_version,"
            " coalesce(detail->>'why', detail->>'psi', '') AS detail"
            " FROM model_events WHERE $__timeFilter(at) ORDER BY at DESC LIMIT 20",
        ),
        16,
        7,
    )
    L.add(
        sql_table(
            "Backtests (make replay)",
            "SELECT created_at AS time, model_version, from_ts, rows,"
            " summary->>'flagged' AS flagged,"
            " summary->>'agreement_with_live' AS agreement_with_live,"
            " summary->'labelled_fraud_caught'->>'backtest' AS fraud_caught_backtest,"
            " summary->'labelled_fraud_caught'->>'live' AS fraud_caught_live"
            " FROM backtest_runs ORDER BY created_at DESC LIMIT 10",
        ),
        24,
        6,
    )
    L.row("Card sequence model (Phase 6): GRU state per card, folded off the scoring path")
    L.add(
        ts(
            "Card state visible online after its txn (embedding pusher)",
            [
                (q(0.5, "tripwire_embedding_visible_seconds", "job"), "p50"),
                (q(0.99, "tripwire_embedding_visible_seconds", "job"), "p99"),
            ],
            "s",
        ),
        8,
        7,
    )
    L.add(
        ts(
            "Embedding pusher: txns folded and consumer lag",
            [
                ("sum(rate(tripwire_embedding_txns_total[1m]))", "txns/s folded"),
                (
                    'sum(tripwire_consumer_lag_messages{job="embedding-pusher"})',
                    "lag (messages)",
                ),
            ],
        ),
        8,
        7,
    )
    L.add(
        sql_ts(
            "Flagged txns with the card sequence in their top-3 reasons, by truth",
            "SELECT date_trunc('minute', d.decided_ts) AS time,"
            " coalesce(g.attack_type, 'normal') AS metric,"
            ' avg((d.reasons @> \'[{"feature": "card_sequence"}]\''
            ' OR d.reasons @> \'[{"feature": "seq_surprise"}]\')::int) AS value'
            " FROM decisions d LEFT JOIN ground_truth g USING (txn_id)"
            " WHERE $__timeFilter(d.decided_ts) AND d.decision <> 'ALLOW' AND NOT d.degraded"
            " GROUP BY 1, 2 ORDER BY 1",
            "percentunit",
        ),
        8,
        7,
    )
    L.row("Labels arrive late: quality by prediction-time cohort")
    L.add(
        sql_ts(
            "Flagged txns still waiting for a label, per 5-min cohort",
            "SELECT measured_at AS time,"
            " to_char(cohort_start AT TIME ZONE 'UTC', 'HH24:MI') AS metric,"
            " flagged_pending_pct AS value FROM cohort_metrics"
            " WHERE $__timeFilter(measured_at) AND flagged > 0 ORDER BY 1",
            "percent",
        ),
        14,
        9,
    )
    L.add(
        ts(
            "Label delay (txn -> label known)",
            [
                (q(0.5, "tripwire_label_delay_seconds", "source"), "{{source}} p50"),
                (q(0.9, "tripwire_label_delay_seconds", "source"), "{{source}} p90"),
            ],
            "s",
        ),
        10,
        9,
    )
    L.add(
        sql_table(
            "Cohorts, latest measurement (labels vs ground truth)",
            "SELECT cohort_start AS cohort, round(age_s / 60) AS age_min, txns, flagged, blocked,"
            " round(flagged_pending_pct::numeric, 1) AS pending_pct,"
            " round(precision_flagged::numeric, 3) AS precision_labels,"
            " round(recall_labelled::numeric, 3) AS recall_labels,"
            " round(true_precision::numeric, 3) AS true_precision,"
            " round(true_recall::numeric, 3) AS true_recall FROM ("
            + LATEST_COHORTS
            + ") c ORDER BY cohort_start DESC",
        ),
        24,
        9,
    )
    L.add(
        ts(
            "Labels written per minute",
            [
                (
                    "sum by (source, is_fraud) (rate(tripwire_labels_total[2m])) * 60",
                    "{{source}} fraud={{is_fraud}}",
                )
            ],
        ),
        12,
        7,
    )
    L.add(
        ts(
            "Chargebacks released (delayed labels)",
            [("sum by (source) (rate(tripwire_sim_chargebacks_total[5m])) * 60", "{{source}}/min")],
        ),
        12,
        7,
    )
    return dashboard("tripwire-ml", "Tripwire · ML", L)


def business() -> dict[str, Any]:
    L = Layout()
    L.row("Attack traffic (simulator ground truth: never shown to the model)")
    L.add(
        ts(
            "Attack transactions by type",
            [
                (
                    'sum by (attack_type) (rate(tripwire_sim_events_total{kind="attack"}[1m]))',
                    "{{attack_type}}",
                )
            ],
            "ops",
            stack=True,
        ),
        16,
        8,
    )
    L.add(
        stat(
            "Active campaigns",
            "sum by (attack_type) (tripwire_sim_active_campaigns)",
            "{{attack_type}}",
            green_from=0,
        ),
        8,
        8,
    )
    L.row("Decisions")
    L.add(
        ts(
            "Blocked and sent to review (per minute)",
            [
                (
                    'sum(rate(tripwire_decisions_total{job="scorer",decision="BLOCK"}[1m])) * 60',
                    "blocked/min",
                ),
                (
                    'sum(rate(tripwire_decisions_total{job="scorer",decision="REVIEW"}[1m])) * 60',
                    "review/min",
                ),
            ],
        ),
        24,
        7,
    )
    L.row("Money (ground truth; labels lag by up to 30 min)")
    L.add(
        sql_stat(
            "Fraud $ blocked (time range)",
            'SELECT sum(prevented_usd) AS "fraud blocked" FROM (' + LATEST_COHORTS + ") c",
            "currencyUSD",
        ),
        6,
        7,
    )
    L.add(
        sql_stat(
            "False-block cost (time range)",
            'SELECT sum(false_block_cost_usd) AS "good customers blocked" FROM ('
            + LATEST_COHORTS
            + ") c",
            "currencyUSD",
        ),
        6,
        7,
    )
    L.add(
        sql_ts(
            "Per 5-min cohort: fraud $ blocked vs false-block cost",
            'SELECT cohort_start AS time, prevented_usd AS "fraud blocked",'
            ' false_block_cost_usd AS "false-block cost" FROM ('
            + LATEST_COHORTS
            + ") c ORDER BY 1",
            "currencyUSD",
            bars=True,
        ),
        12,
        7,
    )
    L.row("Analysts and alerts")
    L.add(
        ts(
            "Analyst queue vs capacity",
            [
                ("sum(tripwire_analyst_queue_depth)", "queue depth"),
                (
                    'sum(rate(tripwire_analyst_reviews_total{outcome!="expired"}[5m])) * 3600',
                    "reviews/hour",
                ),
                ("sum(tripwire_analyst_capacity_per_hour)", "capacity/hour"),
                (
                    'sum(rate(tripwire_analyst_reviews_total{outcome="expired"}[5m])) * 3600',
                    "expired/hour",
                ),
            ],
        ),
        12,
        8,
    )
    L.add(
        sql_ts(
            "Alerts (REVIEW + BLOCK) by true attack type",
            "SELECT $__timeGroupAlias(d.decided_ts, '1m'),"
            " coalesce(g.attack_type, 'normal') AS metric,"
            " count(*) AS value FROM decisions d LEFT JOIN ground_truth g USING (txn_id)"
            " WHERE $__timeFilter(d.decided_ts) AND d.decision <> 'ALLOW' GROUP BY 1, 2 ORDER BY 1",
            stack=True,
        ),
        12,
        8,
    )
    return dashboard("tripwire-business", "Tripwire · Business", L)


def main() -> None:
    for name, d in (("sre", sre()), ("ml", ml()), ("business", business())):
        (OUT / f"{name}.json").write_text(json.dumps(d, indent=2) + "\n")
        print(f"wrote {name}.json ({len(d['panels'])} panels)")


if __name__ == "__main__":
    main()
