# Tripwire

Real-time fraud detection under live attack: an adversary simulator launches fraud campaigns
against a streaming scoring system (Kafka → Feast/Redis → LightGBM + SHAP), which detects,
explains, degrades gracefully and adapts, all visible in Grafana.

**Status: Phase 5 (adversarial loop, chaos, replay) complete.** See [PLAN.md](PLAN.md) for the
phase plan, and [results/phase1.md](results/phase1.md) through [results/phase5.md](results/phase5.md)
for what was measured. The full README lands in Phase 7.

## Quick start

```bash
make up            # builds the image, starts everything, waits until healthy
make check         # ruff + unit tests
make test-integration
```

Grafana: http://localhost:3000 (anonymous viewer; admin login from `.env`) ·
Prometheus: http://localhost:9090 · Kafka from the host: `localhost:9094`

`make up` creates `.env` from `.env.example` on first run; change the passwords there.
Behind a TLS-intercepting proxy, pass its CA: `make up EXTRA_CA_CERT=/path/to/ca.crt`.

## Services (Phase 6)

| Service | Role |
|---|---|
| kafka | KRaft broker, single node, topics from `config.yaml` |
| redis | Redis Stack (RedisBloom for the compromised-device filter) |
| postgres | decision log, labels, ground truth (dashboards only), cohort metrics |
| init | one-shot: topics, `sql/` migrations, `feast apply`, 30-day backfill (first run ~5 min) |
| simulator | 300k-card population, normal traffic, attacks via `POST /attacks/{type}` (port 8001) |
| stream-processor | exact windows + Redis primitives → Feast pushes, parquet landing (compacted every 10 min), DLQ, chargebacks → Bloom |
| scorer | Kafka `transactions` → Feast → LightGBM → 3-band policy → SHAP reasons → `decisions` + Postgres; rules fallback (25 ms fetch budget, breaker, stale-feature mode) tagged `degraded=true`; PSI drift vs its first 10 min live; API on 8002 |
| analyst-sim | review queue fed by REVIEW decisions: 300 reviews/h, highest score first, noisy verdicts → `analyst_reviews` |
| label-joiner | chargebacks + analyst verdicts → `labels`; attack ground truth → `ground_truth`; cohort snapshot every 30 s |
| shadow-scorer | the registry's challenger on the same txns (own consumer group): `shadow_decisions` only, never produced |
| retrainer | PSI drift → wait for labels → train on backfill + last 60 min → shadow 35 min → promote if net value is higher; API on 8003 |
| embedding-pusher | Phase 6: folds each txn into its card's 16-number GRU state (numpy, own consumer group, off the scoring path) → Feast `card_embedding`, online every 1 s + parquet stamped with the push time |
| redis-chaos | `chaos` profile only: TCP latency proxy between the scorer and Redis, control API on 8004 |
| probe | synthetic check: Kafka round trip, RedisBloom, Postgres write → Prometheus |
| prometheus | scrapes services, evaluates `infra/prometheus/alerts.yml` |
| grafana | SRE / ML / Business dashboards provisioned from `infra/grafana/` |

## Driving it

```bash
make attack TYPE=card_testing DURATION=60   # or account_takeover, mule_ring, adaptive
```

```bash
make traffic TPS=500
```

```bash
make backfill FORCE=1
```

```bash
make train PROMOTE=1      # ~15 min: point-in-time training set, LightGBM, thresholds, registry
```

```bash
make loadtest             # scoring latency per stage at 200/500/1000 TPS
```

```bash
make retrain              # force a retrain now (normally triggered by drift); UNTIL=2026-12-18T14:00:00Z ends the live window there
```

```bash
make replay FROM=2026-12-18T10:35:00Z MINUTES=10 MODEL=m20261218-104826   # backtest a model on a past window
```

```bash
make embeddings           # Phase 6: train the card sequence GRU (torch CPU, on the host), seed Feast, restart the pusher
```

```bash
make train EMBEDDINGS=1   # LightGBM + card sequence features (needs make embeddings first)
```

```bash
curl -s -XPOST localhost:8001/attacks/adaptive -H 'content-type: application/json' -d '{"start_level": 4, "hold": true}'   # one evasion level, held
```

```bash
make chaos                # Redis latency, then a paused stream processor; writes results/phase5-chaos.json
```

A fresh `make up` has no model: the scorer stays idle until `make train` registers a champion.
