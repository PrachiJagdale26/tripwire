# Tripwire

Real-time fraud detection under live attack: an adversary simulator launches fraud campaigns
against a streaming scoring system (Kafka → Feast/Redis → LightGBM + SHAP), which detects,
explains, degrades gracefully and adapts, all visible in Grafana.

**Status: Phase 1 (skeleton) complete.** See [PLAN.md](PLAN.md) for the phase plan and
[results/phase1.md](results/phase1.md) for what was measured. The full README lands in Phase 7.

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

## Services (Phase 1)

| Service | Role |
|---|---|
| kafka | KRaft broker, single node, topics from `config.yaml` |
| redis | Redis Stack (RedisBloom for the compromised-device filter) |
| postgres | decision log and label store (tables arrive in Phases 3–4) |
| init | one-shot: creates topics, applies `sql/` migrations |
| probe | synthetic check: Kafka round trip, RedisBloom, Postgres write → Prometheus |
| prometheus | scrapes services, evaluates `infra/prometheus/alerts.yml` |
| grafana | SRE / ML / Business dashboards provisioned from `infra/grafana/` |
