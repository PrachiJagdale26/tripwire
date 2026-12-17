# Phase 1 results: skeleton

Run on 2026-12-17 in a cloud dev container, **not a laptop**:
4 × Intel Xeon @ 2.30 GHz, 15 GB RAM, Docker 29.9.3, Compose 5.7.1, kernel 6.18.

## Acceptance checks

| Check | Result |
|---|---|
| `make check` (ruff lint + format, unit tests) | pass, 10 unit tests |
| `make up` from scratch, image build included | all 7 services healthy, 47 s |
| `make up` restart with cached image | all healthy, 19 s |
| Topics and migrations idempotent across `make down && make up` | init logs "none (all present)" / "none (up to date)" |
| `make test-integration` (6 checks: topics + partitions, RedisBloom + HLL, migrations + heartbeat, Prometheus targets, probe all-up, Grafana datasources + dashboards + Postgres datasource health + annotation round trip) | 6/6 pass |
| Stop Redis 45 s | `tripwire_dependency_up{redis}=0`, `DependencyDown` **firing**; recovered after restart |
| Stop Kafka 45 s | `tripwire_dependency_up{kafka}=0`, `DependencyDown` **pending** (each failing check waits out its 5 s timeouts, so the 30 s `for:` window had not elapsed); recovered after restart |

## Probe check latency (Prometheus histogram estimates, 1-minute window, ~12 samples per dependency per minute)

| Dependency | What one check does | p50 | p95 | p99 |
|---|---|---|---|---|
| Kafka | produce + flush + consume one message | 1.92 ms | 7.25 ms | 9.45 ms |
| Redis | `BF.ADD` + `BF.EXISTS` + `EXPIRE` | 0.55 ms | 1.67 ms | 2.33 ms |
| Postgres | new connection + upsert heartbeat | 7.50 ms | 9.75 ms | 9.95 ms |

These are skeleton health numbers, not scoring latency. Postgres includes a fresh connection per
check; the scorer will use a pool. Bucket interpolation makes the tails coarse at this sample size.

## What broke and how it was fixed

1. **Kafka lost all topics on restart.** The `apache/kafka` image writes to `/tmp/kraft-combined-logs`,
   not the mounted volume. Fixed with `KAFKA_LOG_DIRS=/var/lib/kafka/data`; verified topics survive
   `make down && make up`.
2. **Kafka probe p50 was ~860 ms, p99 hit the 5 s bucket.** Two causes: the consumer sat idle between
   checks, and with `auto.offset.reset=latest` a token produced before the lazy offset reset resolved
   was skipped (a 10 s timeout). A standalone measurement showed Kafka itself round-trips in ~2.5 ms.
3. **First fix deadlocked.** Moving the consumer to a background thread while the main thread called
   `list_topics()` on it hung the probe: confluent-kafka clients are not safe to share across threads.
   Final design: the echo thread owns the consumer and assigns the probe partition at its high
   watermark (no group, no lazy reset); metadata goes through the producer. p50 dropped to 1.9 ms.

Lesson carried into later phases: each Kafka client is owned by exactly one thread, and latency
probes must keep consumers hot.
