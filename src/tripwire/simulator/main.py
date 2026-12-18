"""Simulator service: traffic generator + red-team control panel API."""

from __future__ import annotations

import threading
import time
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException
from prometheus_client import start_http_server
from pydantic import BaseModel

from tripwire.common.config import get_config
from tripwire.common.log import setup_logging
from tripwire.simulator.attacks import ATTACK_TYPES, LADDER
from tripwire.simulator.engine import Simulator


class LaunchBody(BaseModel):
    duration_s: float | None = None
    rate_per_s: float | None = None
    n_cards: int | None = None
    n_devices: int | None = None
    # adaptive only: start at this evasion level (0-4); hold = never climb from it
    start_level: int | None = None
    hold: bool | None = None


class TrafficBody(BaseModel):
    tps: float


def create_app(sim: Simulator) -> FastAPI:
    app = FastAPI(title="Tripwire red-team control panel")

    def now_ms() -> int:
        return int(time.time() * 1000)

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/attacks/{attack_type}")
    def launch(attack_type: str, body: LaunchBody | None = None) -> dict[str, Any]:
        if attack_type not in ATTACK_TYPES:
            raise HTTPException(404, f"unknown attack type; choose one of {ATTACK_TYPES}")
        overrides = body.model_dump(exclude_none=True) if body else {}
        level, hold = overrides.pop("start_level", 0), overrides.pop("hold", False)
        if attack_type != "adaptive" and (level or hold):
            raise HTTPException(422, "start_level and hold apply to adaptive attacks only")
        if not 0 <= level < len(LADDER):
            raise HTTPException(422, f"start_level must be 0-{len(LADDER) - 1}")
        return sim.launch(attack_type, overrides, level, hold).summary(now_ms())

    @app.get("/attacks")
    def list_attacks() -> list[dict[str, Any]]:
        return [c.summary(now_ms()) for c in list(sim.campaigns.values())]

    @app.delete("/attacks/{campaign_id}")
    def stop(campaign_id: str) -> dict[str, bool]:
        if not sim.stop(campaign_id):
            raise HTTPException(404, "no such campaign")
        return {"stopped": True}

    @app.post("/traffic")
    def traffic(body: TrafficBody) -> dict[str, float]:
        if not 0 <= body.tps <= 5000:
            raise HTTPException(422, "tps must be within 0..5000")
        sim.set_tps(body.tps)
        return {"tps": sim.tps}

    return app


def main() -> None:
    setup_logging()
    cfg = get_config()
    start_http_server(cfg.simulator.metrics_port)
    sim = Simulator(cfg)
    threading.Thread(target=sim.run, daemon=True, name="generator").start()
    threading.Thread(target=sim.follow_decisions, daemon=True, name="decisions").start()
    uvicorn.run(create_app(sim), host="0.0.0.0", port=cfg.simulator.api_port, log_level="warning")


if __name__ == "__main__":
    main()
