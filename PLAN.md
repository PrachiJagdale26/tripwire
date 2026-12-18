# Tripwire: repo tree and phase plan

Status: **approved 2026-12-17. Phase 7 complete: all phases done** (see results/phase1.md – phase7.md).

## 1. Decisions to approve first

| # | Topic | Spec says | What I propose | Why |
|---|-------|-----------|----------------|-----|
| D1 | Redis image | Redis + RedisBloom | `redis/redis-stack-server:7.4.0-v1` | Bloom filters need the RedisBloom module. It is still Redis, one container, and holds both namespaces (`feast:*` and `fp:*`). Image pull tested in this environment. |
| D2 | Notebook | `notebooks/leak_experiment.ipynb` | `jupyter` as a **dev-only** dependency (`uv sync --group notebook`) | Not in the fixed stack, but the spec requires a notebook. It never goes into a service image. |
| D3 | `store.push()` rate | per-event pushes at 200–1000 TPS | Micro-batch pushes every 200 ms (configurable) | One push per event will not keep up. This adds ≤200 ms of staleness, which the freshness gauges show honestly. |
| D4 | On-demand features | ODFVs on the hot path | Feast ODFVs in `mode="python"`, computed in the scorer via `get_online_features` | Pandas-mode ODFVs cost several ms per call. Python mode keeps them under budget. I'll benchmark this at the start of Phase 3 and report before building more on it. |
| D5 | Fallback under Redis chaos | rules-only fallback | Fallback rules read **only** an in-process cache in the scorer (last-seen device blocklist plus per-card counters kept in memory from its own consumer stream) and never Redis | If the fallback read Redis, injected Redis latency would slow it too, and degradation would not be graceful. |
| D6 | Labels in the demo (≈10 min, not 3: see results/phase7.md) | delayed chargebacks (1–30 days, compressed) | `make demo` uses a high time-compression factor (1 simulated day ≈ 2 s). The retrain uses analyst labels plus chargebacks that have matured, and the README says so | Without compression, no chargeback arrives within 3 minutes. |
| D7 | Training history | Batch views need 30 days | `make backfill` runs the simulator in fast-forward to write 45 simulated days of parquet + labels (seeded) | The batch views and point-in-time training need history before the live stream starts. |
| D8 | Grafana annotations auth | via Grafana API | Basic auth with `GRAFANA_ADMIN_USER/PASSWORD` from `.env` (`.env.example` committed, `.env` git-ignored) | No hardcoded secrets, and no extra token bootstrap service. |
| D9 | Where numbers come from | "every README number from an actual run" | Every table in the README records the machine it ran on (CPU, RAM, Docker version) and the commit | This cloud container (4 vCPU, 15 GB) is not your laptop. I'll run on it and label it; you can re-run `make loadtest` on your laptop to replace the figures. |
| D10 | CI | "CI-ready pytest + ruff" | `make check` (ruff + pytest) plus a minimal GitHub Actions workflow | Remove the workflow if you'd rather not have it. |

| D11 | Data scale (added in Phase 2) | 30-day profiles at live TPS | **Hot population**: 300k cardholders; live 200 TPS ≈ 58 txns/card/day; 30-day profile history at 1 txn/card/day (~9M events); training window = 4 h at the live rate | 30 days at 200–1000 TPS is 0.5–2.6 B events. Profile features (amount mean/std, top MCCs, active hours) are rate-independent; velocity features are trained on live-rate data so train and serve match. Approved 2026-12-17. |
| D12 | Offline point-in-time join (added in Phase 5) | Feast offline store (file) | Feature definitions, TTLs, sources and the on-demand transformation stay in Feast; training and replay join with `pandas.merge_asof` over the same parquet (`features/offline_join.py`) | Feast's Dask join grows with (rows per key)², so a retrain with an attack in its window was OOM-killed at 12.1 GB. Same results on 12,000 real txns (19/19 features identical), 1.9 GB peak on the hour that OOM'd. Approved 2026-12-18. |
| D13 | Sequence model training and serving (added in Phase 6) | PyTorch for Phase 6 | PyTorch (CPU wheel, uv group `torch`) trains the GRU on the host (`make embeddings`); the pusher and scorer run the same weights in numpy (one GRU cell step) | The image stays free of torch (the PyPI wheel brings several GB of CUDA libraries). `tests/unit/test_embeddings.py` checks numpy against torch's GRUCell. Needed network access to download.pytorch.org and download-r2.pytorch.org. |

No other tools beyond the fixed stack. Pydantic comes with FastAPI; `httpx` is FastAPI's test client; `pyarrow` comes with Feast.

## 2. Repo tree

As proposed before Phase 1. While building, several planned modules were merged into fewer
files (for example `scorer/app.py`, `consumer.py` and `features.py` became `scorer/main.py` and
`scorer/core.py`); `src/tripwire/` is the source of truth.

```
tripwire/
├── README.md                      # Phase 7: architecture (Mermaid), trade-offs, measured results, "what broke"
├── PLAN.md
├── config.yaml                    # single config: TPS, seeds, windows, TTLs, budgets, costs, capacity
├── .env.example                   # secrets template (Postgres, Grafana); .env is git-ignored
├── pyproject.toml                 # uv project; ruff + pytest config; dependency groups: dev, notebook, torch
├── uv.lock
├── Makefile                       # up, down, check, test, backfill, train, loadtest, replay, chaos, demo
├── docker-compose.yml             # profiles: default, chaos
├── .github/workflows/ci.yml       # ruff + pytest (unit only)
├── docker/
│   └── app.Dockerfile             # one Python 3.11 image; each service picks its entrypoint
├── src/tripwire/
│   ├── init.py                    # one-shot: topics from config.yaml + sql/ migrations
│   ├── probe/main.py              # synthetic Kafka/Redis/Postgres check for the SRE dashboard
│   ├── common/
│   │   ├── config.py              # loads config.yaml, env overrides
│   │   ├── schemas.py             # Transaction, Decision, Chargeback, Review, AttackEvent (pydantic)
│   │   ├── kafka.py               # producer/consumer helpers, JSON (de)serialisation, dead-letter routing
│   │   ├── metrics.py             # shared Prometheus histograms/counters/gauges
│   │   ├── grafana.py             # annotation client
│   │   └── db.py                  # Postgres connection + migrations runner
│   ├── simulator/
│   │   ├── profiles.py            # seeded cardholders: home geo, MCC mix, amount dist, active hours, devices
│   │   ├── traffic.py             # normal traffic generator at configurable TPS
│   │   ├── attacks/
│   │   │   ├── card_testing.py
│   │   │   ├── account_takeover.py
│   │   │   ├── mule_ring.py
│   │   │   └── adaptive.py        # consumes `decisions` to react to its own blocks
│   │   ├── chargebacks.py         # delayed-label scheduler (1–30 days, time-compressed)
│   │   ├── backfill.py            # fast-forward history to parquet (D7)
│   │   ├── api.py                 # red-team control panel: POST /attacks/{type}, GET /attacks
│   │   └── main.py
│   ├── stream/
│   │   ├── windows.py             # exact sliding windows (pure logic, unit-tested)
│   │   ├── primitives.py          # Redis fp:* — ZSET windows, HLL, device→cards SET, Bloom, TTLs
│   │   ├── feast_push.py          # micro-batched store.push() (D3)
│   │   ├── parquet_sink.py        # raw events → data/offline/transactions/date=…/*.parquet
│   │   ├── freshness.py           # per-feature-view latest event timestamp gauges
│   │   └── main.py
│   ├── features/                  # Feast repo
│   │   ├── feature_store.yaml     # offline: file/parquet; online: redis
│   │   ├── entities.py            # card, device, account, merchant
│   │   ├── batch_views.py         # card_profile_30d
│   │   ├── push_views.py          # card_velocity (1m/10m/1h), card_merchants_1h, device_cards_24h, card_embedding (P6)
│   │   └── on_demand.py           # amount_ratio, amount_zscore, hour_deviation, is_new_device
│   ├── training/
│   │   ├── dataset.py             # get_historical_features + labels, point-in-time correct
│   │   ├── splits.py              # time-based train/val/test only
│   │   ├── train.py               # LightGBM: amount weights, class weights, monotone constraints
│   │   ├── thresholds.py          # 3-band cost optimisation under analyst capacity
│   │   ├── registry.py            # models/{version}/ read/write, champion/challenger pointers
│   │   └── evaluate.py
│   ├── scorer/
│   │   ├── app.py                 # FastAPI: /score, /health, /metrics, /model
│   │   ├── consumer.py            # Kafka loop: transactions → decisions
│   │   ├── features.py            # online fetch with latency budget + staleness check
│   │   ├── policy.py              # ALLOW / REVIEW / BLOCK
│   │   ├── fallback.py            # rules-only policy on in-process state (D5)
│   │   ├── explain.py             # SHAP TreeExplainer → top-3 reason codes
│   │   └── decision_log.py        # batched Postgres writes
│   ├── shadow/main.py             # challenger in its own consumer group; logs only
│   ├── labels/
│   │   ├── analyst_sim.py         # REVIEW queue under daily capacity, noisy labels
│   │   └── label_joiner.py        # chargebacks + reviews → Postgres labels
│   ├── monitoring/
│   │   ├── drift.py               # PSI on key features + score; exported gauges; retrain trigger
│   │   └── cohort_job.py          # refreshes cohort metrics table for Grafana
│   ├── replay/replay.py           # offset reset by timestamp, backtest MODEL on a dedicated group
│   ├── chaos/controller.py        # Redis latency injection, pause stream-processor, annotations
│   └── embeddings/                # Phase 6
│       ├── model.py               # GRU over a card's txns: next MCC + amount bucket heads; numpy cell
│       ├── sequences.py           # fold all cards at once; offline card_embedding rows
│       ├── train.py               # torch training (host), offline rows, online seed
│       └── pusher.py              # async, off hot path: 16-dim state per card → Feast push
├── sql/
│   ├── 001_decisions.sql          # decision log (model_version, thresholds, degraded, timestamps, reasons)
│   ├── 002_labels.sql             # labels with source + arrival time
│   └── 003_metrics_views.sql      # cohort precision/recall + % pending, $ prevented, FP cost
├── infra/
│   ├── prometheus/{prometheus.yml,alerts.yml}
│   └── grafana/
│       ├── provisioning/{datasources,dashboards}/*.yml
│       └── dashboards/{sre,ml,business}.json
├── scripts/
│   ├── loadtest.py                # fixed-TPS producer + latency report from Prometheus
│   └── demo.py                    # the ~10-minute storyline behind `make demo` (D6)
├── notebooks/leak_experiment.ipynb
├── models/                        # registry (git-ignored except .gitkeep)
├── data/                          # parquet offline store (git-ignored)
├── results/                       # committed run logs (machine, commit, raw output) behind every README number
└── tests/
    ├── unit/                      # windows, PSI, thresholds, policy, fallback, profiles determinism, schemas, DLQ
    └── integration/               # `-m integration`, needs compose up
```

### Kafka topics (KRaft, single broker, 6 partitions keyed by `card_id`)
`transactions`, `attacks` (ground truth, never read by the model), `chargebacks`, `analyst_reviews`, `decisions`, `transactions.dlq`.

### Consumer groups
`stream-processor`, `scorer` (champion), `shadow-scorer` (challenger), `analyst-sim`, `label-joiner`, `adaptive-attacker` (reads `decisions`), `replay-<model>-<ts>` (created by `make replay`).

## 3. Phases

Each phase ends with `make check` green, services running, the acceptance checks below run by me, and a summary of what works, what was measured and what's left. **I stop after each phase for your review.**

### Phase 1: Skeleton
- Compose: Kafka (KRaft), Redis Stack, Postgres, Prometheus, Grafana, all with health checks; a `hello` service exporting a metric.
- Makefile, uv project, ruff, pytest, config loader, `.env.example`, Grafana datasource provisioning, empty dashboards.
- **Accept:** `make up` brings every container to healthy; `make check` passes; Prometheus shows all targets UP; Grafana loads with both datasources; topics exist.

### Phase 2: Simulator + stream processor
- Seeded profiles, normal traffic, all four attacks, `POST /attacks/{type}` with annotations, ground truth on `attacks`, chargeback scheduler, DLQ.
- Stream processor: exact windows, Redis primitives with TTLs, micro-batched Feast pushes, parquet landing, freshness gauges + stall alert; `make backfill`.
- **Accept:** same seed gives byte-identical output; sustained target TPS measured; each attack moves its intended feature (e.g. card testing raises `distinct_merchants_1h`); online features readable from Feast; parquet files written; stopping the processor fires the stall alert.

### Phase 3: Model + scorer
- First: benchmark Feast online fetch + python-mode ODFVs (D4) and report. (Host spike in Phase 2: p99 1.28 ms.)
- Carry-overs from Phase 2: age-adjust stale velocity windows (zero a window when `txn_ts − velocity_as_of_ms` exceeds it, same rule offline); guard the Dask offline store against views with no matching entity rows.
- Point-in-time training set, time splits, LightGBM with amount weights, class weights, monotone velocity constraints; threshold search under capacity; registry.
- Scorer: fetch → ODFV → predict → policy → SHAP top-3 → `decisions` + Postgres; per-stage histograms; `scripts/loadtest.py`.
- **Accept:** registry folder complete; monotonicity unit-tested; every decision row has version, thresholds and timestamps; load test p50/p95/p99 per stage recorded at 200/500/1000 TPS.

### Phase 4: Labels + monitoring
- Carry-overs from Phase 3: compact `data/offline/*/live-*.parquet` (training time grows with file count); decide whether `make up` should train when no champion exists.
- Analyst simulator (capacity, noise), label joiner, cohort metrics with "% labels pending", three provisioned dashboards, shared annotations.
- **Accept:** labels arrive with the configured delays; cohort table shows pending % falling over time; every dashboard panel has data; launching an attack shows an annotation on all three.

### Phase 5: Adversarial loop + chaos + replay
- Adaptive attacker reacting to its blocks; PSI drift → retrain trigger → challenger into shadow → promotion with deploy annotation.
- `make replay FROM=… MODEL=…`; chaos profile with Redis latency + processor pause; fallback with `degraded=true`; SLA burn + fallback rate panels.
- **Accept:** adaptive attack measurably lowers catch rate, drift fires, retrained model recovers it (numbers recorded); replay writes backtest rows; under chaos the p99 stays inside SLA and degraded rate is visible.

### Phase 6: Sequence embeddings (stretch)
- GRU self-supervised on last N transactions; async pusher to Feast; retrain LightGBM with embedding.
- **Accept:** honest per-attack comparison with vs. without embeddings, including where they did not help.

### Phase 7: Polish
- README (Mermaid architecture, fraud primitives, why no SMOTE, trade-offs, measured results, "what broke and how I fixed it"), `make demo` 3-minute storyline, leak notebook final.
- **Accept:** `make demo` runs end to end from a clean `make up`; every README number traces to a run log in `results/`.

## 4. Keeping the work

This cloud container is temporary. Before Phase 1 code lands I'd like a GitHub repo to push each phase to, so nothing is lost when the session ends.
