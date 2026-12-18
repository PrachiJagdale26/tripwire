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


class ChargebackConfig(BaseModel):
    min_days: float = 1
    max_days: float = 30
    attack_prob: dict[str, float] = Field(default_factory=dict)
    normal_prob: float = 0.0


class SimulatorConfig(BaseModel):
    seed: int = 42
    n_cards: int = 300_000
    n_merchants: int = 20_000
    tps: float = 200
    api_port: int = 8001
    metrics_port: int = 8000
    seconds_per_sim_day: float = 60
    normal_new_device_rate: float = 0.03
    chargeback: ChargebackConfig = Field(default_factory=ChargebackConfig)


class AttackParams(BaseModel):
    duration_s: float = 120
    rate_per_s: float = 10
    n_cards: int = 20
    n_devices: int = 3


class StreamConfig(BaseModel):
    metrics_port: int = 8000
    batch_size: int = 500
    push_interval_ms: int = 200
    parquet_flush_s: float = 30
    compact_every_s: float = 600
    ttl_s: dict[str, int] = Field(default_factory=dict)


class FeastConfig(BaseModel):
    repo_path: str = "src/tripwire/features"
    data_dir: str = "data"


class BackfillConfig(BaseModel):
    history_days: int = 30
    history_rate_per_card_day: float = 1
    training_hours: float = 6
    campaign_every_min: float = 10  # attack types take turns, so every hour holds all four


class CostConfig(BaseModel):
    fraud_floor_usd: float = 25
    false_block_usd: float = 10
    review_usd: float = 3
    review_catch_rate: float = 0.9


class TrainingConfig(BaseModel):
    models_dir: str = "models"
    val_hours: float = 1
    test_hours: float = 1
    negative_sample_rate: float = 0.1
    join_chunk_hours: float = 1
    params: dict[str, Any] = Field(default_factory=dict)


class AnalystConfig(BaseModel):
    capacity_per_hour: float = 300
    fraud_detect_rate: float = 0.92
    false_alarm_rate: float = 0.03
    sla_s: float = 900
    min_review_s: float = 5
    metrics_port: int = 8000


class LabelsConfig(BaseModel):
    maturity_s: float = 1800
    cohort_bucket_s: int = 300
    cohort_horizon_s: int = 7200
    snapshot_every_s: float = 30
    metrics_port: int = 8000


class ScorerConfig(BaseModel):
    api_port: int = 8002
    metrics_port: int = 8000
    max_batch: int = 50
    log_flush_s: float = 1.0
    fetch_budget_ms: float = 25
    breaker_trip_after: int = 3
    breaker_cooldown_s: float = 5
    stale_lag_messages: int = 2000
    drift_window_s: int = 600
    drift_baseline_s: int = 600


class RetrainConfig(BaseModel):
    prometheus_url: str = "http://prometheus:9090"
    psi_threshold: float = 0.2
    label_wait_s: float = 600
    live_minutes: float = 60
    shadow_min_s: float = 2100
    shadow_max_s: float = 3600
    min_labelled_fraud: int = 30
    min_gain_usd: float = 0
    cooldown_s: float = 900
    api_port: int = 8003
    metrics_port: int = 8000


class EmbeddingsConfig(BaseModel):
    flush_ms: int = 1000
    metrics_port: int = 8000
    lag_ms: int = 1000  # backfill rows: assumed txn -> online delay (measured live, phase6.md)


class Config(BaseModel):
    kafka: KafkaConfig
    redis: RedisConfig
    postgres: PostgresConfig
    grafana: GrafanaConfig
    probe: ProbeConfig = Field(default_factory=ProbeConfig)
    simulator: SimulatorConfig = Field(default_factory=SimulatorConfig)
    attacks: dict[str, AttackParams] = Field(default_factory=dict)
    stream: StreamConfig = Field(default_factory=StreamConfig)
    feast: FeastConfig = Field(default_factory=FeastConfig)
    backfill: BackfillConfig = Field(default_factory=BackfillConfig)
    costs: CostConfig = Field(default_factory=CostConfig)
    training: TrainingConfig = Field(default_factory=TrainingConfig)
    scorer: ScorerConfig = Field(default_factory=ScorerConfig)
    analysts: AnalystConfig = Field(default_factory=AnalystConfig)
    labels: LabelsConfig = Field(default_factory=LabelsConfig)
    retrain: RetrainConfig = Field(default_factory=RetrainConfig)
    embeddings: EmbeddingsConfig = Field(default_factory=EmbeddingsConfig)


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
