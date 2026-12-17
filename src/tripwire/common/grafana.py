"""Grafana annotation client. Every annotation carries the 'tripwire' tag so all
three dashboards pick it up, plus a kind tag: deploy, attack or chaos."""

from __future__ import annotations

import time
from typing import Literal

import httpx

from tripwire.common.config import GrafanaConfig

Kind = Literal["deploy", "attack", "chaos", "drift", "system"]


def annotation_payload(
    text: str, kind: Kind, extra_tags: list[str] | None = None, ts_ms: int | None = None
) -> dict[str, object]:
    return {
        "time": ts_ms if ts_ms is not None else int(time.time() * 1000),
        "tags": ["tripwire", kind, *(extra_tags or [])],
        "text": text,
    }


def annotate(
    cfg: GrafanaConfig,
    text: str,
    kind: Kind,
    extra_tags: list[str] | None = None,
    timeout_s: float = 3.0,
) -> int:
    """Post an annotation; returns its id. Raises on HTTP errors."""
    resp = httpx.post(
        f"{cfg.url}/api/annotations",
        json=annotation_payload(text, kind, extra_tags),
        auth=cfg.auth,
        timeout=timeout_s,
    )
    resp.raise_for_status()
    return int(resp.json()["id"])
