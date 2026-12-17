"""Minimal ordered SQL migrations: sql/NNN_name.sql, applied once each."""

from __future__ import annotations

import logging
import re
from pathlib import Path

import psycopg

log = logging.getLogger(__name__)
MIGRATION_RE = re.compile(r"^(\d{3})_[a-z0-9_]+\.sql$")


def migration_files(sql_dir: Path) -> list[Path]:
    files = [p for p in sql_dir.iterdir() if MIGRATION_RE.match(p.name)]
    return sorted(files, key=lambda p: int(MIGRATION_RE.match(p.name).group(1)))  # type: ignore[union-attr]


def apply_migrations(dsn: str, sql_dir: Path) -> list[str]:
    applied: list[str] = []
    with psycopg.connect(dsn, autocommit=False) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        done = {r[0] for r in conn.execute("SELECT name FROM schema_migrations")}
        for path in migration_files(sql_dir):
            if path.name in done:
                continue
            conn.execute(path.read_text())
            conn.execute("INSERT INTO schema_migrations(name) VALUES (%s)", (path.name,))
            applied.append(path.name)
            log.info("applied migration %s", path.name)
        conn.commit()
    return applied
