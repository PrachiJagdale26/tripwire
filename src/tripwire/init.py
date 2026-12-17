"""One-shot init: create Kafka topics and apply Postgres migrations."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

from tripwire.common.config import get_config
from tripwire.common.db import apply_migrations
from tripwire.common.log import setup_logging
from tripwire.common.topics import ensure_topics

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


if __name__ == "__main__":
    main()
