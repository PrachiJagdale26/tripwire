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


def text(md: str) -> Panel:
    return {"type": "text", "title": "", "options": {"mode": "markdown", "content": md}}


def q(quantile: float, metric: str, by: str) -> str:
    return f"histogram_quantile({quantile}, sum by (le, {by}) (rate({metric}_bucket[1m])))"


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
        text("Error-budget burn and degraded-mode (rules fallback) rate land here in **Phase 5**."),
        12,
        6,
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
        "max by (version, review, block) (tripwire_model_info)",
        "{{version}} · review ≥ {{review}} · block ≥ {{block}}",
        green_from=0,
    )
    champ["targets"][0]["instant"] = True  # the model serving now, not every one in range
    champ["options"]["textMode"] = "name"
    L.add(champ, 8, 6)
    L.add(
        ts(
            "Decisions by band",
            [("sum by (decision) (rate(tripwire_decisions_total[1m]))", "{{decision}}")],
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
    L.add(
        text(
            "PSI drift, precision/recall by prediction-time cohort **with % labels still "
            "pending**, and champion vs shadow challenger land here in **Phases 4–5**."
        ),
        24,
        2,
    )
    L.row("Labels")
    L.add(
        ts(
            "Chargebacks released (delayed labels)",
            [("sum by (source) (rate(tripwire_sim_chargebacks_total[5m])) * 60", "{{source}}/min")],
        ),
        24,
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
                ('sum(rate(tripwire_decisions_total{decision="BLOCK"}[1m])) * 60', "blocked/min"),
                ('sum(rate(tripwire_decisions_total{decision="REVIEW"}[1m])) * 60', "review/min"),
            ],
        ),
        24,
        7,
    )
    L.row("Money and queue")
    L.add(
        text(
            "$ fraud prevented, $ false-positive cost, analyst queue depth vs capacity and "
            "alerts by attack type land here in **Phase 4**."
        ),
        24,
        3,
    )
    return dashboard("tripwire-business", "Tripwire · Business", L)


def main() -> None:
    for name, d in (("sre", sre()), ("ml", ml()), ("business", business())):
        (OUT / f"{name}.json").write_text(json.dumps(d, indent=2) + "\n")
        print(f"wrote {name}.json ({len(d['panels'])} panels)")


if __name__ == "__main__":
    main()
