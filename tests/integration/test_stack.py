"""Phase 1 acceptance: run with `make test-integration` while the stack is up."""

import os
import time
import uuid

import httpx
import psycopg
import pytest
import redis
from confluent_kafka.admin import AdminClient

from tripwire.common.config import get_config
from tripwire.common.grafana import annotate

pytestmark = pytest.mark.integration
PROM = os.environ.get("PROMETHEUS_URL", "http://localhost:9090")


@pytest.fixture(scope="module")
def cfg():
    get_config.cache_clear()
    return get_config()


def test_kafka_topics_exist(cfg):
    topics = AdminClient({"bootstrap.servers": cfg.kafka.bootstrap}).list_topics(timeout=10).topics
    for name in cfg.kafka.topics:
        assert name in topics
        assert len(topics[name].partitions) == cfg.kafka.partitions_for(name)


def test_redis_has_bloom_and_hll(cfg):
    r = redis.Redis(host=cfg.redis.host, port=cfg.redis.port)
    key = f"fp:test:{uuid.uuid4().hex}"
    r.execute_command("BF.RESERVE", key, 0.001, 1000)
    r.execute_command("BF.ADD", key, "device-1")
    assert r.execute_command("BF.EXISTS", key, "device-1") == 1
    r.pfadd(key + ":hll", "m1", "m2", "m2")
    assert r.pfcount(key + ":hll") == 2
    r.delete(key, key + ":hll")


def test_postgres_migrated(cfg):
    with psycopg.connect(cfg.postgres.dsn()) as conn:
        names = {r[0] for r in conn.execute("SELECT name FROM schema_migrations")}
        assert "001_init.sql" in names
        row = conn.execute(
            "SELECT now() - last_seen FROM service_heartbeat WHERE service='probe'"
        ).fetchone()
        assert row is not None and row[0].total_seconds() < 30


def test_prometheus_targets_up():
    targets = httpx.get(f"{PROM}/api/v1/targets", timeout=5).json()["data"]["activeTargets"]
    health = {t["labels"]["job"]: t["health"] for t in targets}
    assert set(health) >= {"prometheus", "probe"}
    assert set(health.values()) == {"up"}, health


def test_probe_reports_all_dependencies_up():
    q = httpx.get(
        f"{PROM}/api/v1/query", params={"query": "tripwire_dependency_up"}, timeout=5
    ).json()["data"]["result"]
    assert {r["metric"]["dependency"]: r["value"][1] for r in q} == {
        "kafka": "1",
        "redis": "1",
        "postgres": "1",
    }


def test_grafana_provisioned_and_annotations_round_trip(cfg):
    auth = cfg.grafana.auth
    ds = httpx.get(f"{cfg.grafana.url}/api/datasources", auth=auth, timeout=5).json()
    assert {d["uid"] for d in ds} >= {"prometheus", "postgres"}
    for uid in ["tripwire-sre", "tripwire-ml", "tripwire-business"]:
        r = httpx.get(f"{cfg.grafana.url}/api/dashboards/uid/{uid}", auth=auth, timeout=5)
        assert r.status_code == 200, uid
    health = httpx.get(
        f"{cfg.grafana.url}/api/datasources/uid/postgres/health", auth=auth, timeout=10
    ).json()
    assert health["status"] == "OK", health
    marker = f"integration-test {uuid.uuid4().hex[:8]}"
    ann_id = annotate(cfg.grafana, marker, "system", ["test"])
    time.sleep(0.5)
    found = httpx.get(
        f"{cfg.grafana.url}/api/annotations",
        params={"tags": ["tripwire", "system"], "limit": 50},
        auth=auth,
        timeout=5,
    ).json()
    assert any(a["id"] == ann_id and a["text"] == marker for a in found)
    httpx.delete(f"{cfg.grafana.url}/api/annotations/{ann_id}", auth=auth, timeout=5)
