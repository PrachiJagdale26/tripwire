# Phase 5 results: adversarial loop, chaos, replay

Run on 2026-12-18 in the same cloud dev container as Phases 1–4 (4 vCPU, 15.7 GB RAM, every
service on one host). All numbers come from the live stack between 07:30 and 12:25 UTC, through
Postgres queries, Prometheus and these run logs:

| File | What |
|---|---|
| `phase5-armsrace.log` | the clean arms-race run, one line a minute: attacker level, max PSI, retrainer state, adaptive caught (champion / shadow) |
| `phase5-armsrace-run1-txnid-collisions.log` | the first arms-race run, discarded (see "What broke") |
| `phase5-chaos.json`, `phase5-chaos.log` | `make chaos`: five 90-second phases |
| `phase5-replay-*.log` | `make replay` runs |
| `phase5-integration.log` | `make test-integration` |
| `phase5-*-dashboard.png` | SRE and ML dashboards after the runs |

## Acceptance checks

| Check | Result |
|---|---|
| Adaptive attack measurably lowers the catch rate | Level 2 (`device_per_card`), reached 1 minute after launch, dropped the champion from 100 % caught to **under 1 %** within 3 minutes (2-minute windows, ground truth). 1,887 of 32,619 adaptive txns (5.8 %) were caught by the champion's model path during the 35-minute shadow |
| Drift fires | 10:36:05, 7 minutes after launch: `txn_count_10m` PSI 0.251 against the deployment baseline (alert threshold 0.2). Attack-free PSI before launch: ≤ 0.004 on every feature |
| A retrained model recovers the catch rate | Challenger `m20261218-104826`, trained on backfill plus the last hour (3,093 live positives), caught **98.1 %** (32,668 of 33,284) in shadow, against 5.8 % for the champion. It flagged 10 of 598,653 normal txns. Promoted at 11:23:28 on labels alone (+$32,604 net value). Live catch rate after promotion: 97.1–99.2 % until the attacker moved again |
| Replay writes backtest rows | 129,823 `backtest` rows per run. The champion agrees with its own live decisions on **99.99 %**; the challenger, replayed on the same window, catches 8,951 of 9,058 adaptive txns |
| Under chaos, p99 stays inside the 50 ms SLA and the degraded rate is visible | Redis +80 ms: p99 **7.3 ms**, 100 % degraded (`breaker_open`). Stream processor paused: p99 **43.6 ms**, 88.8 % degraded (`stale_features`). Both visible in the SRE "Degraded modes" row and on `tripwire_degraded_decisions_total{reason}` |
| `make check` | pass: ruff + 81 unit tests |
| `make test-integration` | **41/41** pass (Phases 1–5): 8 m 42 s with the Feast join, 7 m 29 s after switching to our own join (D12). Four failed on the first run; see item 8 under "What broke" |

## The arms race (clean run, 10:29–12:08)

One adaptive campaign at 15 txns/s, against champion `m20261218-073429` (trained on the 30-day
backfill only). Its drift baseline was collected on attack-free traffic from 10:16 to 10:26.
The attacker moves up a level when ≥ 30 % of the decisions since its last move were caught. It
needs at least 40 observations and 45 s between moves. "Caught" means REVIEW or BLOCK. The rates
below are from `decisions` joined with `ground_truth`, which the models never see.

| Time | What happened | Adaptive caught (live, 2-min window) |
|---|---|---|
| 10:29:16 | attack launched at level 0 (`baseline`: 80 cards, 6 shared devices) | 100 % |
| 10:30 | level 1 (`small_amounts`), then level 2 (`device_per_card`: one device per card) | 73.6 % |
| 10:32 | the champion no longer sees it | 0.5 % |
| 10:36:05 | **drift**: `txn_count_10m` PSI 0.251, `distinct_merchants_1h` 0.103, `score` 0.098 | 1.1 % |
| 10:46 | label wait over (600 s): retrain on backfill + 10:46 − 60 min of live traffic | 2.2 % |
| 10:48:26 | **challenger** `m20261218-104826` registered (141 s) and starts shadowing | 0.8 % |
| 11:23:28 | **promoted**: +$32,604 net value on 32,063 txns, 1,615 labelled fraud | 13.8 % → 98.6 % |
| 11:25–11:44 | new champion; its own baseline collected 11:23–11:33 *with* the attack, so PSI ≈ 0 | 97.1–99.2 % |
| 11:45 | attacker climbs to level 3 (`low_and_slow`: 2,000 cards, 400 merchants) | 94.4 % → 45.3 % |
| 11:47 | round two: the new champion no longer sees it | 0.0 % |
| 11:57:07 | **drift** again: `txn_count_10m` 0.345, `distinct_merchants_1h` 0.29, `score` 0.224 | 0.3 % |
| 12:07:45 | **retrain failed: OOM kill** (return code −9). The integration tests, started at 12:00, had put card-testing attacks into the live window (item 4 under "What broke") | — |

- **Live training data.** The live hour held 732,782 txns. 370,612 unlabelled txns younger than
  the 30-minute maturity were dropped rather than counted as legit. That left 38,921 rows after
  10 % negative sampling, with 3,093 positives (chargebacks plus analyst fraud verdicts). The
  backfill part comes from the dataset cache, so the whole retrain took 141 s, 63 s of it the
  Feast join.
- **Promotion is decided on labels only.** Shadow window: txns decided between shadow start and
  now − 30 min maturity.

  | Model | Fraud caught | Legit blocked | Net value |
  |---|---|---|---|
  | Challenger | 1,581 of 1,615 | 655 | $33,133 |
  | Champion | 28 | 2 | $530 |

  The 655 "legit" the challenger blocked are attack txns that never drew a chargeback: about 30 %
  of adaptive fraud is never disputed, so labels call it legit. By ground truth the challenger
  flagged 10 of 598,653 normal txns in shadow.
- **Why the attacker took 22 minutes to answer the new champion.** Its catch rate is counted
  over *everything since its last move*. After 53 minutes of near-zero catches at level 2, it
  took ~22 minutes of 98 % catches to push the cumulative share past 30 %. A real attacker would
  react to recent outcomes; a sliding window is a one-line change in `AdaptivePolicy` if the
  demo wants a faster second round.
- **Drift is relative to the serving model's baseline.** The promoted model's baseline already
  contained level 2, so level 2 was "normal" to it. Level 3 then moved PSI to 0.345 within 11
  minutes of the escalation. The low-and-slow attack is built to look like normal traffic per
  card, but it shifts the population: 2,000 extra cards with steady activity.
- **Replay load hurt live scoring.** While `make replay` ran during the shadow (11:00–11:06), up
  to 21 % of live decisions in a minute fell back to rules (breaker open on fetch timeouts), and
  minute p99 reached 66 ms. The rules caught ~10 % of level 2, which is why the champion's
  numbers above say "model path". Fix: `cpu_shares: 256` on `init` (which runs replay and
  `make train`) and on `retrainer`, against the default 1,024. The same replay afterwards
  degraded 15 of ~30,000 live decisions (0.05 %), with minute p99 23–28 ms. The two runs are not
  fully comparable: the level-2 attack (15/s) was running during the first and not the second.

Screenshot: `phase5-ml-dashboard.png` (10:20–11:35): PSI, adaptive caught champion vs
challenger, attacker level and retrainer state, model events, backtests.

## Chaos (`make chaos`, 09:34–09:42)

`make chaos` recreates the scorer with its Redis reads routed through `redis-chaos`, a small
asyncio TCP proxy with a latency control API. It then waits for the scorer to clear its restart
backlog and runs five 90-second phases with a card-testing attack (25/s) throughout. Each phase
is annotated on all three dashboards.

| Phase | Scoring p50 / p99 | < 50 ms | Degraded | Why | Card testing caught | Normal flagged |
|---|---|---|---|---|---|---|
| baseline | 13.9 / 35.6 ms | 99.91 % | 0.05 % | 10 fetch timeouts | 98.8 % | 0 of 18,360 |
| Redis +80 ms (±20) | 2.0 / 7.3 ms | 99.92 % | 100 % | breaker open (20,274), timeouts (53) | 100 % | 4 of 18,118 |
| recovery | 15.1 / 61.4 ms | 98.64 % | 0.42 % | timeouts (84) | 100 % | 0 of 17,822 |
| stream processor paused | 13.4 / 43.6 ms | 99.46 % | 88.8 % | stale features (17,902): lag reached 19,138 | 100 % | 8 of 18,180 |
| recovery | 13.3 / 29.4 ms | 99.91 % | 6.1 % | stale until the processor caught up | 100 % | 0 of 18,058 |

- **Redis latency.** Each fetch has a 25 ms budget. After three misses in a row the breaker
  opens and the rules decide (`rules-v1`, in-process state only). Rules are faster than the model
  path, so p99 *fell* to 7.3 ms. Every decision in this phase is tagged `degraded=true`,
  `degraded_reason=breaker_open`. The breaker half-opens every 5 s: each probe that misses adds
  one `feature_store_timeout`. After the latency was removed, the next probe closed the breaker.
- **Processor paused.** Online features stop updating. The scorer reads the stream processor's
  committed consumer offsets every 2 s; above 2,000 messages of lag it marks features stale and
  takes the stricter of model and rules (`stale_features`). Rules see the attack without Redis,
  so card testing stayed 100 % caught.
- **The recovery phase's p99 of 61.4 ms is over budget.** The p99 timeline (15 s rate, 5 s steps)
  is 40–48 ms for most of the phase, with one ~10 s spike to ~200 ms at 09:38:04. That spike lines
  up with the label-joiner's cohort snapshot (3.2 s of Postgres queries at 09:37:49–52) on this
  shared 4-vCPU host. This is a candidate cause, not a proven one. The same kind of spike
  appeared 5 s after `docker compose pause` (09:38:59).
- **First chaos run discarded.** Its baseline phase started the moment the recreated scorer
  turned healthy, so it measured the restart catch-up: p99 67.3 ms, with 1.5 % timeouts. The
  script now waits until the scorer's consumer lag is under 200 and 60 s have passed; it
  settled after 61 s.

## Replay (`make replay`)

`make replay FROM=… MINUTES=… MODEL=…` reads the window's transactions back from Kafka
(`offsets_for_times`, its own consumer group). It joins Feast point-in-time features at
txn time − 1 ms, scores them with the chosen model, and writes `backtest_runs` plus one
`backtest` row per txn. It then compares the results with the live decisions and with labels
and ground truth.

Window 10:35–10:45 (attacker at level 2, 129,823 txns):

| Model | Agreement with live | Flagged | Adaptive caught (ground truth) | Labelled fraud caught | Time |
|---|---|---|---|---|---|
| champion `m20261218-073429` (was live) | **99.99 %** | 61 | 52 of 9,058 (live: 54) | 37 of 4,973 | 156 s |
| challenger `m20261218-104826` | 93.11 % | 8,961 | 8,951 of 9,058 | 5,582 of 5,678 | 183 s |

- Agreement below 100 % for the live model comes from live decisions made under fallback (50
  degraded in the window) and features that moved within the same millisecond.
- The labelled-fraud counts differ between the two runs because chargebacks kept arriving
  between them.
- A replay is the cheap version of a shadow: it answered "would the challenger have caught
  this?" in 3 minutes, where the shadow took 35.
- The first replays (08:28 window) are in the table too but were affected by the repeated ids.

## What broke and how it was fixed

1. **Repeated transaction ids (19 % of all transactions).** The live simulator's generator was
   seeded only from `config.yaml`, so every restart replayed the previous run's txn ids. In
   Kafka, 707,015 of 3,649,265 transactions reuse an earlier id. The decision log and labels key
   on `txn_id` with `ON CONFLICT DO NOTHING`, so repeats were silently dropped, and a chargeback
   could attach to an older transaction that had the same id. It also distorted features:
   restarts less than an hour apart replayed the same cards into Redis windows that survive
   restarts, which inflated per-card counts. Found because the shadow scorer's rows joined to
   champion decisions from 05:04 with different amounts. Fix: `live_rng` draws fresh entropy per
   run, and the population stays fixed by the seed (unit test: two runs share no ids). What it
   invalidated:
   - the first arms-race run (`phase5-armsrace-run1-txnid-collisions.log`, kept as evidence)
   - the first replay runs
   - the champion's first drift baseline (`phase5-drift-baseline-inflated-by-replayed-ids.json`)
   - **Phase 4's label and cohort tables**, which were measured across restarts at 05:57 and
     06:09. They need re-measuring on clean data before the Phase 7 README quotes them.

   Latency results and the backfill-trained models are unaffected: backfill uses its own
   generator.
2. **Live chargebacks never reached training.** The backfill label file calls the arrival time
   `event_ts_ms`; the stream processor's live files call it `chargeback_ts_ms`. The loader read
   only the first, so every live chargeback got a NaN time and was dropped. The first challenger
   saw 81 live positives (analyst verdicts only) and caught 0.2 % in shadow. After the fix:
   3,093 live positives. Unit test reads both file shapes.
3. **PSI against the training hour fired with no attack running.** With the reference built on
   the backfill test hour, attack-free traffic read PSI 0.69 (`hour_deviation`), 0.35
   (`distinct_merchants_1h`) and 0.31 (`score`):
   - the reference hour held 1.8 % attack transactions, and 14.4 % new devices against 2.9 % live
   - `hour_deviation` moves with the clock by design

   Fix: PSI is measured against the first 10 minutes of traffic a model serves, binned on the
   training edges and saved as `models/<version>/drift_baseline.json`, so a restart keeps it.
   `hour_deviation` is no longer monitored. Attack-free PSI is now ≤ 0.005 on every feature.
   Drift now means "traffic changed since this model went live".
4. **Retraining OOM-killed (12.1 GB at 09:38; again at 12:07).** Feast's file (Dask)
   offline store merges each entity row with every feature row of its key inside the TTL,
   then filters. The six card-testing devices from the chaos runs had ~3,700 rows each in the
   window, so their merge alone was 88.6 M rows (Σ n² over keys). Memory grows with the square
   of rows per key, and attacks concentrate rows on few keys. The second kill (round two of
   the arms race) had the same cause: the integration tests had launched card testing into the
   live window. **Fix (D12): our own point-in-time join** (`features/offline_join.py`). It uses
   `pandas.merge_asof` with Feast's rule (newest row with timestamp in [entity time − TTL,
   entity time], both inclusive) and takes views, keys, TTLs, paths and the on-demand
   transformation from the Feast registry. Measured:

   | Check | Feast (Dask) | Own join |
   |---|---|---|
   | 12,000 real txns from 02:00, 07:00 and 11:00 (`scripts/compare_offline_join.py`) | 127.9 s | 10.5 s; **all 19 features identical, nulls included** |
   | every txn of 09:00–10:00 (752,379, hot chaos devices included) | OOM-killed at 12.1 GB | 13.7 s, 1.89 GB peak RSS |
   | forced retrain at 12:41, card testing (25/s for 5 min) in the live hour | — | live join 9.3 s, retrain 89.2 s, retrainer ≤ 1.8 GB |

   Feast still defines the features and serves them online; only the offline join changed.
   Unlike Feast, the join never drops entity rows that share a key and millisecond.
   `retrain_failed` now also records the process return code (−9 means the OOM killer).
5. **Breaker tripped on cold start.** The first budgeted fetches after start paid connection and
   registry setup, missed the 25 ms budget, and sent about 6k decisions to the rules. Fix: one
   unbudgeted warm-up fetch before consuming.
6. **Training slowed from 160 to 251 s per chunk.** While training held the offline-store lock,
   compaction paused and files piled up, and the Dask join re-reads every file. Fix: compact
   before reading inside `reading_offline_store()`, with per-process reader locks and an
   `flock` around compaction. Chunks went back to 82–104 s.
7. **Dataset cache wrote duplicate columns** (`amount` in both features and metadata). Metadata
   columns are now prefixed `meta__`, with a round-trip unit test.

8. **Four integration tests failed on the first run (37/41).**
   - Two Phase 4 checks read all history, including rows from before the id fix (268 analyst
     verdicts joined to other txns' decisions). They now check the last hour, and the reason is
     written in the test.
   - One of them also found a real bug: 330 labels "received" before their label time, by up
     to 26 s. The label-joiner left a read transaction open after each cohort snapshot, and
     `received_ts DEFAULT now()` takes the *transaction start*. So when the loop slowed (restart
     catch-up, CPU contention), inserts were stamped up to 26 s early. Fix: commit after the
     read, and `DEFAULT clock_timestamp()` (`sql/005`).
   - The Phase 3 registry check assumed train ends before validation, which is no longer true
     for live-retrained models.
   - A Decimal/float comparison in the new arms-race test.
## What's left

- Re-measure Phase 4's cohort and label numbers on collision-free data.
- The adaptive attacker reacts to its catch rate since its last move, so round two started 22
  minutes after promotion. A sliding window of recent outcomes would make the demo's second
  round prompt.
- Round two of the arms race (level 3) was detected but not retrained, because of the OOM
  above. With the new join it is worth re-running end to end in the Phase 7 demo.
- Campaign ids (`card_testing-0001`, …) also restart from 1 with the simulator, so they are
  unique only within one simulator run. Txn ids are now unique.
- The decision log still drops a conflicting row silently. A counter for conflicts would have
  shown the id bug on day one.
