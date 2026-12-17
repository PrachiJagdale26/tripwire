from pathlib import Path

import pytest

from tripwire.common.config import apply_env_overrides, load_config

ROOT = Path(__file__).resolve().parents[2]


def test_repo_config_loads():
    cfg = load_config(ROOT / "config.yaml", env={})
    assert cfg.kafka.bootstrap == "kafka:9092"
    assert "transactions" in cfg.kafka.topics


def test_env_override_parses_types():
    raw = {"probe": {"interval_s": 5, "metrics_port": 8000}}
    out = apply_env_overrides(raw, {"TRIPWIRE__PROBE__INTERVAL_S": "0.5", "OTHER": "x"})
    assert out["probe"]["interval_s"] == 0.5
    assert raw["probe"]["interval_s"] == 5, "input must not be mutated"


def test_env_override_creates_missing_sections():
    out = apply_env_overrides({}, {"TRIPWIRE__NEW__DEEP__KEY": "true"})
    assert out == {"new": {"deep": {"key": True}}}


def test_partitions_default_and_override():
    cfg = load_config(ROOT / "config.yaml", env={})
    assert cfg.kafka.partitions_for("transactions") == 6
    assert cfg.kafka.partitions_for("attacks") == 1


def test_secrets_never_in_config_file():
    text = (ROOT / "config.yaml").read_text().lower()
    for line in text.splitlines():
        stripped = line.split("#", 1)[0]
        assert "password:" not in stripped, f"secret-looking key in config.yaml: {line!r}"


def test_postgres_password_from_env(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "s3cret")
    cfg = load_config(ROOT / "config.yaml", env={})
    assert "password=s3cret" in cfg.postgres.dsn()
