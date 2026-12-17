"""Single source of configuration: config.yaml, overridden by env vars.

Override any key with TRIPWIRE__<SECTION>__<KEY>=value (values are parsed as YAML,
so numbers and booleans keep their types). Secrets come only from env vars.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

ENV_PREFIX = "TRIPWIRE__"
DEFAULT_PATH = Path(os.environ.get("TRIPWIRE_CONFIG", "config.yaml"))


class TopicSpec(BaseModel):
    partitions: int | None = None


class KafkaConfig(BaseModel):
    bootstrap: str
    default_partitions: int = 6
    topics: dict[str, TopicSpec] = Field(default_factory=dict)

    def partitions_for(self, topic: str) -> int:
        spec = self.topics.get(topic) or TopicSpec()
        return spec.partitions or self.default_partitions


class RedisConfig(BaseModel):
    host: str
    port: int = 6379


class PostgresConfig(BaseModel):
    host: str
    port: int = 5432
    database: str
    user: str

    @property
    def password(self) -> str:
        return os.environ.get("POSTGRES_PASSWORD", "")

    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.database} "
            f"user={self.user} password={self.password}"
        )


class GrafanaConfig(BaseModel):
    url: str

    @property
    def auth(self) -> tuple[str, str]:
        return (
            os.environ.get("GRAFANA_ADMIN_USER", "admin"),
            os.environ.get("GRAFANA_ADMIN_PASSWORD", ""),
        )


class ProbeConfig(BaseModel):
    interval_s: float = 5.0
    metrics_port: int = 8000


class Config(BaseModel):
    kafka: KafkaConfig
    redis: RedisConfig
    postgres: PostgresConfig
    grafana: GrafanaConfig
    probe: ProbeConfig = Field(default_factory=ProbeConfig)


def apply_env_overrides(raw: dict[str, Any], env: dict[str, str]) -> dict[str, Any]:
    """Return a copy of raw with TRIPWIRE__A__B=value applied as raw[a][b] = value."""
    out: dict[str, Any] = {k: (dict(v) if isinstance(v, dict) else v) for k, v in raw.items()}
    for key, value in env.items():
        if not key.startswith(ENV_PREFIX):
            continue
        path = [p.lower() for p in key[len(ENV_PREFIX) :].split("__") if p]
        if not path:
            continue
        node = out
        for part in path[:-1]:
            child = node.get(part)
            child = dict(child) if isinstance(child, dict) else {}
            node[part] = child
            node = child
        node[path[-1]] = yaml.safe_load(value)
    return out


def load_config(path: Path | None = None, env: dict[str, str] | None = None) -> Config:
    raw = yaml.safe_load((path or DEFAULT_PATH).read_text()) or {}
    raw = apply_env_overrides(raw, dict(os.environ) if env is None else env)
    return Config.model_validate(raw)


@lru_cache(maxsize=1)
def get_config() -> Config:
    return load_config()
