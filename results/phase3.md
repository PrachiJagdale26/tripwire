# Phase 3 results: model + scorer

Run on 2026-12-18 in the same cloud dev container as Phases 1–2, **not a laptop**: 4 vCPU
(Xeon @ 2.30 GHz), 15.7 GB RAM, every service on one host. The runs used the Phase 3 working tree
before it was committed, so `phase3-loadtest.json` records the parent commit `e183ce9`. Run logs:

| File | What |
|---|---|
| `phase3-feast-bench.json` | D4 benchmark: Feast online fetch with and without the on-demand view |
| `phase3-loadtest.json` | per-stage scoring latency at 200 / 500 / 1000 TPS, final model |
| `phase3-loadtest-v1-explain-all.json` | the first load test (SHAP on every txn, first model; decision log was broken during it, see "What broke" #5) |
| `phase3-integration.log` | 25/25 integration checks (Phases 1–3), live attack decisions |
| `models/m20261218-051923/manifest.json` | the champion: data windows, splits, weights, thresholds, metrics (git-ignored; numbers copied below) |
| `phase3-sre-dashboard.png`, `phase3-ml-dashboard.png` | dashboards after the load test and integration run |

## Acceptance checks

| Check | Result |
|---|---|
| `make check` (ruff + 56 unit tests) | pass |
| Registry folder complete (`model.txt`, `manifest.json`, `importance.json`, `registry.json` pointer) | pass |
| Monotonicity unit-tested: 9 constrained features swept on a synthetic model, including one whose true effect is negative; then on the real champion | pass |
| Every decision (Kafka and Postgres) has model version, both thresholds, event / consumed / decided timestamps | pass; 625,530 rows logged, 0 dropped |
| Every REVIEW/BLOCK decision has 1–3 SHAP reasons | 7,246 / 7,246 flagged rows |
| Per-stage p50/p95/p99 at 200 / 500 / 1000 TPS | below |
| Scoring p99 < 50 ms | 18.6 ms at 1000 TPS |
| `make test-integration` | 25/25 pass |

## D4: Feast online fetch (inside the compose network, 400 or 100 calls each)

| Rows per call | Stored features p50 / p99 | + python-mode ODFV p50 / p99 |
|---|---|---|
| 1 | 0.44 / 1.50 ms | 0.82 / 2.39 ms |
| 10 | 1.36 / 1.94 ms | 2.29 / 2.97 ms |
| 50 | 4.99 / 6.66 ms | 7.81 / 10.48 ms |
| 200 | 17.4 / 115.9 ms | 29.8 / 116.6 ms |

The ODFV adds about 0.4 ms per call plus about 0.06 ms per row, so D4 stands. 200-row fetches have a
>100 ms tail, so the scorer caps batches at 50.

## Scoring latency (`make loadtest`, 150 s per level, 2-minute windows, champion m20261218-051923)

Per transaction. "Scoring" is Kafka read → decision produced, which is the budget. Stage
percentiles are per transaction: a txn in a batch waits for the whole stage.

| TPS (scored/s) | Scoring p50 / p95 / p99 | fetch p50 / p99 | vector | predict | explain | policy | Event → decision p50 / p99 | Max lag | Scorer CPU |
|---|---|---|---|---|---|---|---|---|---|
| 200 (201) | 6.1 / 8.3 / **10.8** ms | 3.3 / 5.9 | 1.8 / 4.3 | 0.3 / 1.0 | ≤0.5 | ≤0.5 | 41 / 74 ms | 14 | 23 % |
| 500 (497) | 7.8 / 11.5 / **14.7** ms | 4.6 / 9.3 | 1.8 / 4.1 | 0.3 / 1.0 | ≤0.5 | ≤0.5 | 43 / 75 ms | 32 | 29 % |
| 1000 (997) | 11.3 / 14.8 / **18.6** ms | 7.4 / 14.0 | 1.8 / 4.1 | 0.3 / 1.0 | ≤0.5 | ≤0.5 | 47 / 84 ms | 58 | 34 % |

- "≤0.5" is histogram resolution: the smallest bucket is 0.5 ms.
- Event → decision includes about 25 ms that the simulator adds by itself: it backdates event
  timestamps uniformly across its 50 ms tick. The rest is Kafka transit and the 5 ms producer linger.
- Feast fetch is now the dominant stage. In the first load test, SHAP on every txn was the largest
  stage: 24.9 ms p99 at 1000 TPS, for a 49.5 ms scoring p99. Explaining only REVIEW and BLOCK
  removed it.

## Model (champion m20261218-051923)

| | |
|---|---|
| Data | 6-hour live-rate window: 4,402,467 txns, 80,339 attack (ground truth), 9 campaigns of each type taking turns |
| Labels | chargebacks that had arrived by the label cutoff: 55,150 in window (attack and dispute); 25 still pending at cutoff |
| Training set | all positives + 10 % of negatives (weight 10): 489,567 rows; Feast point-in-time join at txn − 1 ms |
| Splits (time) | train 4 h (327,812 rows / 38,533 pos), val 1 h (81,031 / 8,682), test 1 h (82,957 / 10,440) |
| Weights | sampling correction × balanced class weight × fraud cost (amount, floored at $25) |
| Constraints | monotone +1 on all 6 velocity windows, distinct merchants, cards per device, new device |
| LightGBM | 118 trees (early stopping on val average precision), trained in 7.0 s |
| Thresholds (val) | review ≥ 0.9398, block ≥ 0.9565; 184 reviews/h (capacity 300) |
| Time | 14 m 53 s for `make train`; 861 s of it is the Feast join (see "What broke" #6) |

Test hour (sampled rows weighted back to the full hour):

| Metric | Value |
|---|---|
| Average precision vs chargeback labels | 0.796 |
| Average precision vs ground truth | 0.999 |
| Normal txns blocked | 0.0028 % (~20 per hour at 200 TPS) |
| Reviews per hour | 79 |

| Attack (test hour) | Txns | Blocked | Blocked or reviewed | Has a chargeback label |
|---|---|---|---|---|
| card_testing | 2,940 | 96.5 % | 99.1 % | 60.2 % |
| account_takeover | 319 | 97.5 % | 97.8 % | 96.9 % |
| mule_ring | 2,058 | 99.9 % | 99.9 % | 92.2 % |
| adaptive (not adapting: no feedback in backfill) | 8,965 | 99.6 % | 99.6 % | 69.7 % |

Live, against the running stack, during a 45 s burst of three attacks (integration log):

| Attack | Decisions | Blocked | Blocked or reviewed |
|---|---|---|---|
| card_testing | 1,146 | 85.3 % | 96.6 % |
| account_takeover | 137 | 94.2 % | 94.2 % |
| mule_ring | 262 | 98.9 % | 98.9 % |
| normal | 11,038 | 0 % | 0 % |

Top features by mean |SHAP| on the test hour: is_new_device 1.15, txn_sum_1m 0.61,
cards_per_device_24h 0.49, amount 0.22.

**Read these numbers with care.** The simulated attacks are textbook: each one is built to move a
specific feature, and the model finds exactly those features. Near-perfect separation here says
the pipeline works end to end (point-in-time join, weights, constraints, thresholds, serving). It
does not say this model would catch real fraud this well. Two things are more informative:

- Chargebacks label only 60–70 % of card-testing and adaptive fraud, yet the model blocks over
  96 % of it.
- The adaptive attacker has not adapted yet. Phase 5 is where catch rate should visibly fall.

## What broke and how it was fixed

1. **The simulator made fraud trivially easy.** Normal customers never used a new device, so
   `is_new_device` alone separated fraud. Added legitimate device churn: 3 % of normal txns come
   from a one-off device (`simulator.normal_new_device_rate`). It moved the numbers less than I
   expected: test AP vs ground truth 0.997 → 0.999, and a review band now appears (it was empty
   before: review = block threshold). The attacks stay separable on velocity and device-graph
   features.
2. **Backfill OOM (exit 137)** at 6 hours: per-row Python dicts for 4.4M feature rows. Now columns
   are collected as lists and intermediate frames freed. Peak about 13 GB of 15.7 GB, which is
   still tight: a 16 GB laptop running the stack may need `training_hours: 4`.
3. **Training OOM, twice.** (a) Loading the 13M-row transactions file as Python strings → now read
   with Arrow, filtered to the window and sampled there (1 GB). (b) Feast's Dask point-in-time join
   merges each entity row with all of that key's feature rows before filtering (>13 GB for one
   6-hour call) → the join runs in hourly chunks (peak 6.4 GB).
4. **Feast drops entity rows that share keys and a millisecond** (3–6 of 4.4M per run). They are
   dropped and counted in the manifest (`rows_dropped_same_ms_collision`), with a hard failure above
   0.01 %.
5. **The decision log never wrote a row.** The scorer passed `cfg.postgres.dsn` (a method) instead of
   calling it. The writer thread died on an exception it did not catch, and the queue filled and
   dropped rows silently. Fixed the call, made the writer survive any error and retry, and added
   counters, a dashboard panel and the `DecisionLogFailing` alert. A unit test checks that the
   writer survives a dead database. The first load test ran without Postgres writes, so it was
   rerun.
6. **Training time grows with live data.** The file offline store re-reads every live parquet file
   on every chunk: join time per chunk went 58 s → 180 s as the stream added a file every 30 s
   (6.7 min → 14.9 min end to end). Phase 4 needs a compaction job for `data/offline/*/live-*`.
7. **Feast/Dask crash on small entity frames with TTL nulls** ("Divisions calculation failed",
   Phase 2's known issue) broke the Phase 2 point-in-time test after the new backfill. The test
   now joins in-TTL rows only (expired windows are covered by the age adjustment, unit-tested).
   Training retries a failing chunk in halves. That fallback never fired in 4 training runs, so it
   is untested on real data.
8. **LightGBM's OpenMP pool burned the scorer's CPU.** At 200 TPS it used 85 % CPU, with a 15 ms
   explain p99 and 9 ms predict p99 on 5-row batches. `num_threads=1` for prediction: 33 % CPU,
   p99 18 ms → 11 ms.
9. **`shap` would not install** (its resolver pulled a numba source build). LightGBM's built-in
   TreeSHAP (`pred_contrib=True`) is the same algorithm. A unit test checks that contributions sum
   to the raw score.
10. **LightGBM needs `libgomp1`**, which python:3.11-slim lacks. The image installs it with apt; this
    container needed deb.debian.org allowed and apt pointed at the build proxy.
11. **The manifest's per-split counts were overwritten** by the dataset stats (same key). Caught by
    the integration test; renamed to `split_rows` / `split_positives` and retrained.

## Left for later phases

- `make up` does not train. On a fresh stack the scorer is healthy but idle (`/health` says
  `ok: false`, the `ScorerHasNoModel` alert fires) until `make train`. `make demo` (Phase 7) will
  chain them.
- Compact live parquet files (#6) before Phase 5's retrain loop depends on training time.
- Score calibration: thresholds live in raw class-weighted score space (0.94 / 0.96), not
  probabilities. That is fine for the policy, but the score panel is not a fraud probability.
- Leak notebook (point-in-time vs naive join) is planned for Phase 7.
