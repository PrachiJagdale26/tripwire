"""One-shot init: create Kafka topics and apply Postgres migrations."""

from __future__ import annotations

import logging
import os
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

from tripwire.common.config import Config, get_config
from tripwire.common.db import apply_migrations
from tripwire.common.log import setup_logging
from tripwire.common.topics import ensure_topics
from tripwire.simulator.backfill import run as backfill

log = logging.getLogger("tripwire.init")
T = TypeVar("T")


def retry(fn: Callable[[], T], what: str, attempts: int = 20, delay_s: float = 2.0) -> T:
    for i in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - surface the last error after retries
            if i == attempts:
                raise
            log.warning("%s not ready (%s), retry %d/%d", what, exc, i, attempts)
            time.sleep(delay_s)
    raise RuntimeError("unreachable")


def main() -> None:
    setup_logging()
    cfg = get_config()
    created = retry(lambda: ensure_topics(cfg.kafka), "kafka")
    log.info("topics created: %s", created or "none (all present)")
    applied = retry(lambda: apply_migrations(cfg.postgres.dsn(), Path("sql")), "postgres")
    log.info("migrations applied: %s", applied or "none (up to date)")
    feast_apply(cfg)
    # Backfill must finish before live traffic starts: Feast's online store never
    # overwrites a newer value with an older one, so live "first seen" rows would
    # otherwise shadow the history (found in Phase 2, see results/phase2.md).
    backfill(cfg)


def feast_apply(cfg: Config) -> None:
    """Register feature views in the file registry (idempotent)."""
    data = Path(cfg.feast.data_dir).resolve()
    (data / "offline").mkdir(parents=True, exist_ok=True)
    (data / "offline" / "card_embedding").mkdir(exist_ok=True)  # filled by make embeddings
    env = {**os.environ, "FEAST_REDIS": f"{cfg.redis.host}:{cfg.redis.port}"}
    out = subprocess.run(
        ["feast", "apply"],
        cwd=cfg.feast.repo_path,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    log.info("feast apply: %s", out.stdout.strip().splitlines()[-1] if out.stdout else "ok")


if __name__ == "__main__":
    main()
