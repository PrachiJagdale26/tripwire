"""Retrainer: drift alert -> wait for labels -> retrain -> shadow -> promote or reject.

    idle --FeatureDrift firing--> waiting_for_labels --label_wait_s--> training
    training --challenger registered--> shadow --shadow_min_s--> evaluate
    evaluate --> promoted | rejected --> cooldown --cooldown_s--> idle

* Drift comes from Prometheus (`ALERTS{alertname="FeatureDrift"}`), the same signal the
  dashboards show; the scorer computes the PSI.
* Training runs `tripwire.training.train --live-minutes N --role challenger` as a child
  process (memory goes back to the OS when it ends). The live window uses analyst
  verdicts and chargebacks that have arrived; unlabelled txns count as legit only once
  their chargeback window has closed.
* The shadow scorer picks the challenger up from the registry and logs its decisions to
  `shadow_decisions` for the same txns the champion decides.
* Promotion is decided on *final* labels only: txns decided between the start of shadow
  and now - maturity_s, where a missing chargeback really does mean legit. The
  challenger wins if its net value (the training cost model) beats the champion's by
  `min_gain_usd` on at least `min_labelled_fraud` labelled frauds.

POST /retrain starts a retrain now (skips the drift and label wait); GET /status.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import numpy as np
import psycopg
import uvicorn
from fastapi import FastAPI
from prometheus_client import Gauge, start_http_server
from pydantic import BaseModel

from tripwire.common.config import Config, get_config
from tripwire.common.grafana import annotate
from tripwire.common.log import setup_logging
from tripwire.model import registry
from tripwire.model.policy import net_value

log = logging.getLogger("tripwire.retrain")
STATES = ("idle", "waiting_for_labels", "training", "shadow", "cooldown")
STATE = Gauge("tripwire_retrainer_state", "Current retrainer state (1 = active)", ["state"])
VALUE = Gauge(
    "tripwire_shadow_net_value_usd",
    "Net value on final labels in the last shadow evaluation",
    ["role"],
)

COMPARE_SQL = """
SELECT c.amount::float8, c.decision, s.decision, coalesce(l.is_fraud, false)
FROM decisions c
JOIN shadow_decisions s ON s.txn_id = c.txn_id AND s.model_version = %(challenger)s
LEFT JOIN resolved_labels l ON l.txn_id = c.txn_id
WHERE c.decided_ts >= %(since)s
  AND c.decided_ts < now() - make_interval(secs => %(maturity)s)
  AND NOT c.degraded
"""


def compare(conn: psycopg.Connection, cfg: Config, challenger: str, since: float) -> dict:
    """Champion vs challenger on the same txns, final labels only."""
    rows = conn.execute(
        COMPARE_SQL,
        {"challenger": challenger, "since": _ts(since), "maturity": cfg.labels.maturity_s},
    ).fetchall()
    if not rows:
        return {"txns": 0, "labelled_fraud": 0}
    amt = np.array([r[0] for r in rows])
    champ = np.array([r[1] for r in rows])
    chall = np.array([r[2] for r in rows])
    y = np.array([r[3] for r in rows], dtype=int)
    w = np.ones(len(rows))
    fraud = y == 1
    return {
        "txns": len(rows),
        "labelled_fraud": int(fraud.sum()),
        "champion_net_usd": round(net_value(champ, y, amt, w, cfg.costs), 2),
        "challenger_net_usd": round(net_value(chall, y, amt, w, cfg.costs), 2),
        "champion_fraud_caught": int((fraud & (champ != "ALLOW")).sum()),
        "challenger_fraud_caught": int((fraud & (chall != "ALLOW")).sum()),
        "champion_legit_blocked": int((~fraud & (champ == "BLOCK")).sum()),
        "challenger_legit_blocked": int((~fraud & (chall == "BLOCK")).sum()),
    }


def _ts(epoch_s: float) -> Any:
    from datetime import UTC, datetime

    return datetime.fromtimestamp(epoch_s, tz=UTC)


class Retrainer:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.rc = cfg.retrain
        self.root = Path(cfg.training.models_dir)
        self.state = "idle"
        self.since = time.time()
        self.challenger: str | None = None
        self.last: dict[str, Any] = {}
        self.forced = threading.Event()
        # A forced retrain may end its live window earlier than now, e.g. after downtime,
        # when the last hour holds little traffic and no matured labels (results/phase6.md).
        self.live_until: str | None = None
        self._set("idle")

    # ---- plumbing --------------------------------------------------------------------
    def _set(self, state: str) -> None:
        self.state, self.since = state, time.time()
        for s in STATES:
            STATE.labels(s).set(int(s == state))
        log.info("state -> %s", state)

    def event(self, event: str, version: str | None, detail: dict[str, Any], note: str) -> None:
        log.info("%s %s %s", event, version or "", json.dumps(detail, default=str))
        try:
            with psycopg.connect(self.cfg.postgres.dsn(), autocommit=True) as conn:
                conn.execute(
                    "INSERT INTO model_events (event, model_version, detail) VALUES (%s, %s, %s)",
                    (event, version, json.dumps(detail, default=str)),
                )
        except Exception as exc:  # noqa: BLE001 - the loop must survive a Postgres blip
            log.warning("model_events insert failed: %s", exc)
        kind = "drift" if event == "drift" else "deploy"
        try:
            annotate(self.cfg.grafana, note, kind, [event])
        except Exception as exc:  # noqa: BLE001
            log.warning("annotation failed: %s", exc)

    def drift_firing(self) -> list[dict[str, Any]]:
        r = httpx.get(
            f"{self.rc.prometheus_url}/api/v1/query",
            params={"query": 'ALERTS{alertname="FeatureDrift",alertstate="firing"}'},
            timeout=5,
        )
        return [x["metric"] for x in r.json()["data"]["result"]]

    def psi_now(self) -> dict[str, float]:
        r = httpx.get(
            f"{self.rc.prometheus_url}/api/v1/query",
            params={"query": "tripwire_feature_psi"},
            timeout=5,
        )
        return {
            x["metric"]["feature"]: round(float(x["value"][1]), 3)
            for x in r.json()["data"]["result"]
        }

    # ---- steps -----------------------------------------------------------------------
    def train(self) -> str | None:
        cmd = [sys.executable, "-m", "tripwire.training.train", "--role", "challenger",
               "--live-minutes", str(self.rc.live_minutes)]  # fmt: skip
        if self.live_until:
            cmd += ["--live-until", self.live_until]
        champ = registry.load_role(self.root, "champion")
        if champ is not None and champ.gru is not None:
            cmd.append("--embeddings")  # keep the champion's feature set
        start = time.time()
        proc = subprocess.run(cmd, capture_output=True, text=True)
        took = round(time.time() - start, 1)
        if proc.returncode != 0:
            log.error("training failed:\n%s", proc.stderr[-4000:])
            # returncode -9: killed by the kernel OOM killer (see results/phase5.md)
            detail = {"seconds": took, "returncode": proc.returncode}
            self.event("retrain_failed", None, detail, "Retrain failed")
            return None
        out = json.loads(proc.stdout[proc.stdout.index("{") :])
        self.event(
            "challenger",
            out["version"],
            {"seconds": took, "data": out.get("data", {}), "test": out.get("test", {})},
            f"Challenger {out['version']} trained in {took:.0f} s, now in shadow",
        )
        return out["version"]

    def evaluate(self) -> None:
        assert self.challenger
        with psycopg.connect(self.cfg.postgres.dsn()) as conn:
            res = compare(conn, self.cfg, self.challenger, self.since)
        self.last = res
        if res["labelled_fraud"] < self.rc.min_labelled_fraud:
            if time.time() - self.since < self.rc.shadow_max_s:
                return  # keep shadowing until enough final labels
            verdict = "rejected"
            why = f"only {res['labelled_fraud']} labelled frauds after {self.rc.shadow_max_s} s"
        else:
            VALUE.labels("champion").set(res["champion_net_usd"])
            VALUE.labels("challenger").set(res["challenger_net_usd"])
            gain = res["challenger_net_usd"] - res["champion_net_usd"]
            verdict = "promoted" if gain >= self.rc.min_gain_usd else "rejected"
            why = f"net value {gain:+,.0f} USD vs champion on {res['txns']} txns"
        champion = registry.pointers(self.root).get("champion")
        if verdict == "promoted":
            registry.set_role(self.root, "champion", self.challenger, f"retrainer: {why}")
        registry.set_role(self.root, "challenger", None, f"retrainer: {verdict}")
        self.event(
            verdict,
            self.challenger,
            {**res, "previous_champion": champion, "why": why},
            f"Challenger {self.challenger} {verdict}: {why}",
        )
        self.challenger = None
        self._set("cooldown")

    def step(self) -> None:
        if self.state == "idle":
            firing = [] if self.forced.is_set() else self.drift_firing()
            if self.forced.is_set() or firing:
                psi = self.psi_now()
                high = [
                    f"{k} {v:.2f}" for k, v in sorted(psi.items()) if v >= self.rc.psi_threshold
                ]
                note = f"Drift (PSI): {', '.join(high)}" if high else "Retrain requested"
                self.event(
                    "drift",
                    registry.pointers(self.root).get("champion"),
                    {"psi": psi, "forced": self.forced.is_set()},
                    note,
                )
                self._set("waiting_for_labels")
        elif self.state == "waiting_for_labels":
            if self.forced.is_set() or time.time() - self.since >= self.rc.label_wait_s:
                self.forced.clear()
                self._set("training")
                self.challenger = self.train()
                self.live_until = None
                self._set("shadow" if self.challenger else "cooldown")
        elif self.state == "shadow":
            if time.time() - self.since >= self.rc.shadow_min_s:
                self.evaluate()
        elif self.state == "cooldown" and time.time() - self.since >= self.rc.cooldown_s:
            self._set("idle")

    def run(self) -> None:
        while True:
            try:
                self.step()
            except Exception:  # noqa: BLE001 - keep looping; state is unchanged
                log.exception("retrainer step failed")
            time.sleep(10)


class RetrainBody(BaseModel):
    live_until: str | None = None  # ISO time: end of the live training window (default now)


def create_app(r: Retrainer) -> FastAPI:
    app = FastAPI(title="Tripwire retrainer")

    @app.get("/status")
    def status() -> dict[str, Any]:
        return {
            "state": r.state,
            "seconds_in_state": round(time.time() - r.since),
            "challenger": r.challenger,
            "last_evaluation": r.last,
            "registry": registry.pointers(r.root),
        }

    @app.post("/retrain")
    def retrain(body: RetrainBody | None = None) -> dict[str, Any]:
        if r.state not in ("idle", "waiting_for_labels", "cooldown"):
            return {"started": False, "state": r.state}
        if r.state == "cooldown":
            r._set("idle")
        r.live_until = body.live_until if body else None
        r.forced.set()
        return {"started": True, "live_until": r.live_until}

    return app


def main() -> None:
    setup_logging()
    cfg = get_config()
    start_http_server(cfg.retrain.metrics_port)
    r = Retrainer(cfg)
    threading.Thread(target=r.run, daemon=True).start()
    uvicorn.run(create_app(r), host="0.0.0.0", port=cfg.retrain.api_port)


if __name__ == "__main__":
    main()
