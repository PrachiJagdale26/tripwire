# Phase 6 results: card sequence embeddings

Run on 2026-12-18 in the same cloud dev container as Phases 1–5 (4 vCPU, 15.7 GB RAM, every
service on one host), 13:10–14:25 UTC. Every number below comes from these files, Postgres
queries or Prometheus:

| File | What |
|---|---|
| `phase6-embeddings-train.log` | `make embeddings`: GRU training, offline rows, online seed |
| `phase6-train-*.log` | the LightGBM pairs, with and without sequence features (three pairs, below) |
| `phase6-compare*.json`, `phase6-compare*.log` | `scripts/compare_sequence.py`: test split, held-out live windows re-scored, ranking at equal false-positive rate, surprise alone |
| `phase6-live.json`, `phase6-live.log` | `scripts/phase6_live.py`: live A/B, sequence model live, baseline in shadow, adaptive levels 3 and 4 |
| `phase6-hits.txt`, `phase6-ranking.txt` | `scripts/phase6_hits.sql`, `scripts/phase6_ranking.sql` on the live A/B decisions |
| `phase6-ml-dashboard.png` | ML dashboard during the live A/B (new "Card sequence model" row) |
| `phase6-integration.log` | `make test-integration` |
| `phase6-retrain-attacks.log`, `phase6-retrain-shadow-truth.txt` | retraining the champion on the corrected features (last section) |

## Verdict

**The sequence embeddings did not help, and the sequence model is not the champion.** On the
backfill test split the two models are within 0.1 points on every attack. On fresh adaptive
attacks that no model had seen, the sequence model caught **68.6 %** of level 3 against
**73.8 %** without it, and **0 %** of level 4, like the baseline. It adds 3.7 ms at p50 and
9.2 ms at p99 to each txn's scoring latency.

The representation itself is not empty: `seq_surprise` alone separates the adaptive attacker from
normal traffic with AUC **0.88**. But it catches **0 %** of attack txns at 0.01 % or 0.1 % of
normal traffic flagged: normal cards produce plenty of out-of-character txns, and a fraud model
works at the far end of that tail.

The useful thing Phase 6 produced is a bug it surfaced: an offline TTL that had polluted every
training set since Phase 3. Fixing it raised the baseline's level-3 catch rate from 53.3 % to
73.8 % on the same txns, with 7× fewer normal txns flagged (below).

## Acceptance check

| Check | Result |
|---|---|
| GRU self-supervised on a card's last N txns | 150,000 card sequences, 5,683,870 txns (last 64 per card, up to the train-split end). Predicts the next txn's category and amount bucket: validation loss **3.09** nats per txn after 4 epochs, against **4.27** for overall frequencies. 141 s on 2 CPU threads |
| Async pusher to Feast | `embedding-pusher`: own consumer group, numpy GRU step per micro-batch, Feast push every 1 s. Folds 198 txns/s with lag 31 messages; a card's new state is visible online **0.65 s** after its txn at p50, **1.47 s** at p99. 8.5 % CPU, 222 MiB |
| LightGBM retrained with the embedding | 16 state dimensions + `seq_surprise`, fetched from Feast `card_embedding`; same rows, seed and window as the baseline. The sequence columns take 13.96 % of mean \|SHAP\| on the test split |
| Honest per-attack comparison, including where it did not help | Tables below: test split, zero-shot, retrained on live data, a live A/B, and the corrected pair. Where it did not help: everywhere that matters, detailed per attack |
| `make check` | pass: ruff + 93 unit tests (10 new for Phase 6) |
| `make test-integration` | 47 tests (Phases 1–6, 6 new): **45 passed, 2 failed** in 7 m 16 s (`phase6-integration.log`). Both failures were test bugs, item 4 under "What broke". Re-run of the two after the fix: 7/7 pass (`phase6-integration-rerun.log`) |

## How it works

* **Tokens.** Each txn: category (embedding of 8), amount bucket (16 log-spaced buckets from $1
  to $5,000, embedding of 4), hour of day (sin, cos), log time since the card's previous txn.
* **Model.** A GRU cell with 16 hidden units folds tokens into a state per card. Two heads read
  the state and predict the card's *next* category and amount bucket. No fraud labels are
  used. Trained with PyTorch (CPU wheel, uv group `torch`, on the host: D13).
* **Serving without torch.** The same weights run in numpy: one GRU cell step per txn
  (`NumpyGRU`). `test_numpy_cell_matches_torch` checks it against `torch.nn.GRUCell`.
* **Online.** The pusher keeps each card's state, steps it for every txn, and pushes the latest
  state per card every second. A card it has not seen since start is read back from Feast. A new
  model version is a new consumer group: `make embeddings` seeds every card's state online,
  and the pusher replays Kafka from 2 minutes before the seed time and skips txns already folded
  into a state, so none is folded twice or missed.
* **Offline, point in time.** Training joins `card_embedding` at txn − 1 ms, as for every other
  feature. Backfill rows are stamped txn time + 1 s; live rows are stamped with the moment the
  push completed. Stamping with the txn time would let training see states the scorer could not
  have had yet.
* **Model features.** `emb_0..15` (the state before this txn) and `seq_surprise` = −log p(this
  category) − log p(this amount bucket) under that state. A state at or after the txn's own time
  (the pusher got ahead of the scorer) counts as missing.
* **Explanations.** SHAP is computed per column, but the 16 dimensions are reported as one
  reason, `card_sequence` (their sum).
* **Feature set per model.** The manifest records `embedding_version` and its Feast features.
  The scorer fetches `card_embedding` only for a model that uses it. The retrainer keeps the
  champion's feature set.

## The comparison

Three LightGBM pairs. Within a pair the only difference is the 17 sequence columns. Each model
picks its own thresholds on validation data for the same review budget (300 reviews/hour), as in
Phase 3.

| Pair | Trained on | Baseline | Sequence |
|---|---|---|---|
| A, zero-shot | backfill only (adaptive level 0 only) | `m20261218-132350` | `m20261218-132725` |
| B, retrained like the retrainer | backfill + live 11:00–12:00 (adaptive levels 2 and 3, Phase 5 round two) | `m20261218-133346` | `m20261218-133644` |
| C, B after the TTL fix | same as B, corrected `card_device` features | `m20261218-140756` | `m20261218-141129` |

Held-out live windows are re-scored with point-in-time features, as in `make replay`. Two fresh
adaptive campaigns, run for this phase and held at one level (`start_level`, `hold`: new
simulator options) with new victim cards:

* **level 3** (`low_and_slow`) 13:39:36–13:47:36, 7,152 attack txns;
* **level 4** (`spoofed_device`, the victim's own device) 13:48:22–13:56:22, 6,969 attack txns.

### Test split (backfill, labels final): no difference

Blocked or reviewed, by attack type, 82,980 test rows:

| Attack | A base | A seq | C base | C seq |
|---|---|---|---|---|
| account_takeover | 97.81 % | 98.12 % | 98.75 % | 98.75 % |
| adaptive (level 0) | 99.58 % | 99.52 % | 99.70 % | 99.61 % |
| card_testing | 99.05 % | 98.81 % | 98.64 % | 98.54 % |
| mule_ring | 99.90 % | 99.85 % | 99.95 % | 99.95 % |
| AP vs ground truth | 0.9987 | 0.9991 | 0.9993 | 0.9996 |
| net value, $/hour | 1,177,667 | 1,177,810 | 1,179,322 | 1,179,122 |

Every difference is under a third of a point: these attacks are already caught by velocity,
device and amount features. Nothing is left for a sequence model here.

### Zero-shot (pair A): it did not help, and it was worse at level 2

On the Phase 5 arms-race windows, which neither model saw (levels 2 and 3 of campaign
`adaptive-0001`, 12 minutes each, 155,544 and 154,874 txns):

| Window | Base caught | Seq caught | Base normal flagged | Seq normal flagged |
|---|---|---|---|---|
| level 2, 10:33–10:45 | 0.51 % | 0.01 % | 0.008 % | 0.005 % |
| level 3, 11:47–11:59 | 0.00 % | 0.00 % | 0.012 % | 0.006 % |

A model trained only on level-0 labels has never been told that out-of-character use of a card
is fraud, so a richer description of the card's character does not change its answer.

### Live A/B (pair B): it did not help

Sequence model `m20261218-133644` live, baseline `m20261218-133346` in shadow on the same txns,
retrainer stopped, 13:39–13:57. Non-degraded decisions only, simulator ground truth:

| Level | Attack txns | Seq caught | Base caught | Seq blocked | Base blocked | Normal flagged, seq / base |
|---|---|---|---|---|---|---|
| 3 | 7,048 | **43.9 %** | **53.5 %** | 21.2 % | 40.3 % | 0.002 % / 0.005 % (of 97,723) |
| 4 | 6,965 | **0 %** | **0 %** | 0 % | 0 % | 0.000 % / 0.001 % (of 99,059) |

By hit number within level 3 (`phase6-hits.txt`), the sequence model was behind at every hit:
15.9 % vs 31.2 % on a card's first attack txn, 39.7 % vs 52.7 % on the second, 62.0 % vs 66.6 %
from the third. So it did not even learn "this card was just attacked" better than velocity
does.

Most of the level-3 gap is threshold choice, not ranking (`phase6-ranking.txt`). At the same
share of normal txns flagged, the two models caught 73.8 % vs 74.5 % (0.01 %), 95.8 % vs 94.5 %
(0.1 %), 97.9 % vs 96.8 % (0.2 %). The sequence model's thresholds, chosen on backfill
validation, sat further into its live score tail.

Only at level 4 did the live A/B show something the baseline lacked, and only at a rate nobody
could afford: at 1 % of normal flagged, 27.4 % caught vs 0.13 %; at 2 %, 72.0 % vs 47.3 %. At
200 TPS, 1 % of normal traffic is about 7,000 flags an hour, against a review budget of 300.
At 0.5 % and below, both caught nothing. Pair C (below) did not reproduce even this.

None of the 3,098 flagged decisions the sequence model made live between 13:38 and 13:48 had
`card_sequence` or `seq_surprise` among its top-3 SHAP reasons. They were `is_new_device`,
`mcc` and `mcc_in_top3`.

### Corrected features (pair C): it did not help

Held-out level-3 and level-4 windows above, re-scored with point-in-time features:

| | Base | Seq |
|---|---|---|
| Level 3: attack caught at its own thresholds | **73.80 %** | **68.64 %** |
| Level 3: normal flagged | 0.007 % | 0.008 % |
| Level 4: attack caught | 0 % | 0 % |
| Level 4: normal flagged | 0.004 % | 0.006 % |

Ranking only, at the same share of normal txns flagged:

| Window | Normal flagged | Base | Seq | `seq_surprise` alone |
|---|---|---|---|---|
| level 3 | 0.01 % | 76.86 % | 71.83 % | 0.00 % |
| level 3 | 0.1 % | 96.76 % | 97.32 % | 0.00 % |
| level 3 | 1 % | 99.97 % | 99.89 % | 0.20 % |
| level 4 | 0.01 % | 0.00 % | 0.00 % | 0.00 % |
| level 4 | 0.1 % | 0.00 % | 0.00 % | 0.00 % |
| level 4 | 1 % | 0.00 % | 0.39 % | 0.27 % |

`seq_surprise` medians: 6.31 nats for level-3 attack txns, 6.35 for level 4, 2.49 for normal
txns. AUC against normal: 0.884 and 0.884. It ranks attacks above most normal txns, but not
above the unusual ones. A fraud system decides in exactly that tail, so the AUC is real and
does not help.

The live A/B and the replay of the same window agree for pair B (level 3: 43.9 % vs 43.7 %
seq, 53.5 % vs 53.3 % base), which is why the pair-C replay can stand in for a second live run.

### Where it might help, and was not tested

* An attacker who behaves out of character *and* produces fraud labels. Pair B and C trained on
  levels 2 and 3, whose txns are already separable by device and velocity, so the trees never
  needed the sequence. A level-4 labelled hour in the training data would be the real test; no
  held-out level-4 traffic was left for it.
* A sequence model trained on fraud labels instead of next-txn prediction. This is a different
  model, and its labels arrive 30 minutes late (Phase 4).

## Latency

Level-4 window, 13:48–13:56, the quietest period of the A/B (nothing else running on the host).
The scorer had the sequence model; the shadow scorer had the baseline, on the same txns:

| | Sequence (scorer) | Baseline (shadow scorer) |
|---|---|---|
| Kafka read → decision, p50 | 13.04 ms | 9.29 ms |
| Kafka read → decision, p99 | 33.64 ms | 24.43 ms |
| Feast fetch, p50 | 6.53 ms | 4.89 ms |
| Feast fetch, p99 | **22.86 ms** | 14.78 ms |

Inside the 50 ms SLA, but the fetch p99 sits 2 ms under the 25 ms fetch budget. A little
Redis latency and the breaker opens (Phase 5 chaos). During the level-3 window, my own replay
job running on the same 4 CPUs at 13:42 pushed the sequence scorer's p99 to 46.2 ms and sent
9.7 % of that minute's decisions to the rules. Those rows are excluded from the A/B.

## What broke and how I fixed it

1. **`card_device` expired offline but not online (since Phase 2).** Replaying the level-4 window
   offline caught 22 % of it with the pair-B baseline; live, the same model caught 0 %.
   * **Cause.** A `card_device` row is written once, at a card's first use of a device, and
     stamped with that time. Its view had a 30-day TTL, and the backfill history is 30 days long.
     Offline, the join dropped every pair first seen more than 30 days before the txn, so
     `is_new_device` read 1. Online, Feast does not apply the TTL on reads, so Redis kept
     answering 0.
   * **Effect.** 39.1 % of level-4 attack txns read as a new device offline; none did online.
     In the backfill training set, **9.0 %** of normal rows had `is_new_device = 1`; the
     simulator's real rate is 3 %. Every model since Phase 3 learned from that polluted feature.
   * **Fix.** The view has no TTL (`timedelta(0)`): a first-seen fact does not expire. The
     training-set cache key has a schema version, so the stale cache was rebuilt. After the fix:
     0 % of level-4 attack txns and **3.04 %** of normal txns read `is_new_device = 1` offline.
   * **Result.** On the same level-3 txns the corrected baseline caught **73.8 %** vs 53.3 %,
     and flagged **0.007 %** of normal txns vs 0.051 % (pairs B and C, same training data).
   * **Acted on.** The champion was retrained on the corrected feature and promoted (last
     section).
2. **The attacker took too long to reach level 4 to measure it.** In Phase 5 it never got past
   level 3 in 100 minutes. New simulator options: `start_level` and `hold` on
   `POST /attacks/adaptive`.
3. **Two Prometheus collectors with the same name in one process.** The pusher's lag gauge
   clashed with the scorer's in the unit tests; it is now created in the pusher's constructor.
   The attacker-level gauge was only set when the attacker climbed, so a held level read 0 on
   the dashboard. It is now set at launch.
4. **Two integration tests were wrong, not the code.** The Phase 5 arms-race test took the
   latest promotion to be the arms-race one; since 13:18 it is the unattended promotion above,
   which had no adaptive traffic in shadow. It now finds the promotion that recovered the
   adaptive attack (champion 2.7 % vs challenger 98.5 % caught in shadow). The new level-hold
   test expected 80 victim cards; a level-3+ attacker switches to 2,000 as soon as it sends.
5. **torch needed network access.** download.pytorch.org and download-r2.pytorch.org were
   allowed for this environment (D13). The image does not contain torch.

## Measured elsewhere in this phase

* The Phase 5 challenger `m20261218-124313`, left in shadow at the end of Phase 5, was judged
  unattended at 13:18 and promoted:
  * net value **+$5,980** (challenger $376,904 vs champion $370,924) on 47,479 txns with 2,555
    labelled frauds;
  * fraud caught 2,527 vs 2,473; legit blocked 1,216 vs 1,199.
  
  It was champion again after the A/B.
* Offline `card_embedding`: 11,223,610 rows written in 138 s; 1.0 GB on disk. Online seed:
  300,000 cards in 52 s. The training-set join with the embedding: 56 s for the backfill window
  (491,830 rows).

## What's left

* The 1 s visibility assumed for backfill embedding rows is between the measured p50 (0.65 s)
  and p99 (1.47 s). Only sequence models use these rows, and none serves.
* The stream processor and the pusher log a Feast registry refresh on every push (Phase 2
  behaviour, now in two services). The log noise and its cost per push are not measured yet.
* Phase 4 label and cohort numbers still need re-measuring on clean data before the Phase 7
  README (from Phase 5).

## Retraining the champion on the corrected features (15:06–15:51)

The container restarted at about 15:05 and the stack was down for roughly 35 minutes. The
retrainer's usual window, the last 60 minutes of live traffic, would have been mostly downtime,
and the labelled level-3 and level-4 campaigns of 13:39–13:57 had fallen out of it. New option:
`POST /retrain {"live_until": ...}` (`make retrain UNTIL=...`) ends the live window at a chosen
time. Training, shadow and the promotion decision stay with the retrainer.

* **Trained.** `make retrain UNTIL=2026-12-18T14:00:00Z`. Challenger `m20261218-151544`: backfill
  plus live 13:00–14:00 (82,105 rows, 10,016 labelled fraud), corrected `card_device`, no sequence
  features. Trained in under 2 minutes. Test split: AP 0.9986 against ground truth.
* **Shadow, 15:15:50–15:50:47.** Fresh attacks launched as it entered shadow (so the judged
  window held fraud): adaptive level 3 and level 4, each held for 8 minutes, and 2 minutes of
  card testing.
* **Judged on labels, promoted at 15:50:47.** Net value **+$19,881** ($65,223 vs $45,342) on
  59,365 txns with 6,444 labelled frauds. Labelled fraud caught: 3,249 vs 2,354.

By ground truth, over the whole shadow period (`phase6-retrain-shadow-truth.txt`):

| | Previous champion `m20261218-124313` | New champion `m20261218-151544` |
|---|---|---|
| Adaptive level 3 (6,480 txns), caught | 49.9 % | **84.3 %** |
| Adaptive level 4 (6,507 txns), caught | 0 % | **0 %** |
| Card testing (1,847 txns), caught | 100 % | 99.9 % |
| Normal txns blocked (of 405,253) | 14 | 41 |

The labels counted 1,536 vs 1,053 "legit blocked". Most of those were fraud whose label had not
arrived yet. By ground truth the cost was 27 more good txns blocked in 35 minutes.

**Level 4 is out of reach even for a model trained on it.** The new champion trained on the
13:48–13:56 level-4 campaign and scores fresh level-4 txns far above normal ones: median 0.81,
against 0.008 for normal. But at its review threshold (0.948) it catches none, and lowering the
threshold costs more than it gains:

| Score threshold | Level 4 caught | Normal txns above the threshold |
|---|---|---|
| 0.9 | 18.4 % | 0.33 % (≈2,300 an hour at 200 TPS) |
| 0.8 | 52.8 % | 0.95 % |
| 0.5 | 75.8 % | 2.44 % |

The review budget is 300 an hour. A level-4 txn is a small online purchase on the cardholder's
own device, at a merchant they have not used before: about what 3 % of normal traffic looks
like. Every level still sends from the attacker's own IP and location, but the model has no IP
or location feature: that is the signal left to add.

