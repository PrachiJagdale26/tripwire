# Phase 4 results: delayed labels + monitoring

Run on 2026-12-18 in the same cloud dev container as Phases 1–3 (4 vCPU, 15.7 GB RAM, every service
on one host), with the Phase 3 champion `m20261218-051923` serving. All numbers below are from the
live stack between 05:00 and 06:25 UTC. They come from Postgres queries, Prometheus, and these
run logs:

| File | What |
|---|---|
| `phase4-integration.log` | 34/34 integration checks (Phases 1–4) |
| `phase4-train-after-compaction.log` | `make train` after live-file compaction (model registered, not promoted) |
| `phase4-ml-dashboard.png`, `phase4-business-dashboard.png` | dashboards after four attacks and the integration run |

## Acceptance checks

| Check | Result |
|---|---|
| `make check` (ruff + 62 unit tests) | pass |
| Labels arrive with the configured delays | chargebacks 60.1–1799.8 s after the txn (configured 1–30 sim days × 60 s); analyst verdicts ≥ 5.1 s (configured `min_review_s` 5) |
| Cohort table shows pending % falling | every flagged cohort falls monotonically. For example, 05:35: 100 % → 59.5 % (20 min) → 48.4 % (25 min) → 37.3 % (30 min) → 0 % (40 min). The test checks no cohort's pending % ever rises and none is >0 % past maturity |
| Every dashboard panel has data | SRE, ML and Business: every panel's queries run through Grafana's `/api/ds/query` and return values (`test_every_panel_returns_data`) |
| Attack launch shows an annotation on all three dashboards | pass: one org-wide annotation tagged `tripwire,attack`; each dashboard's enabled annotation query matches those tags |
| `make test-integration` | 34/34 pass in 4 m 58 s |

## Labels (all labels since the label-joiner started, excluding one test row)

| Source | Verdict | Count | Delay p5 / p50 / p95 (txn → label) |
|---|---|---|---|
| chargeback | fraud | 13,489 | 140 / 876 / 1,693 s |
| analyst | fraud | 73 | 5.2 / 98.8 / 593.5 s |
| analyst | legit | 33 | 5.1 / 14.7 / 202.8 s |

- **Ingest lag** (label time → row in Postgres) since 05:52 is p50 0.58 s / p99 45.9 s for
  chargebacks and p50 0.54 s / p99 1.9 s for analyst labels. Every minute with lag over 3 s is a
  redeploy minute (05:57, 06:09–06:11): about 50 s while the containers restarted. On its first start the label-joiner
  read the chargeback topic's history from the beginning, so the 05:51 minute shows a 1,270 s
  average. That was a one-time catch-up.
- **Analyst accuracy against ground truth:** 73 of 80 attack txns judged fraud (91 %, configured 92 %).
  All 26 normal txns that analysts reviewed were judged legit; the configured false-alarm rate is 3 %, so 0 of 26 is expected.
- **Analyst capacity:** 300 reviews/h, budget capped at a 50-review burst, highest-score item first.
  During the attack bursts the queue reached 757. 102 reviews were done in 90 minutes, all inside
  the capacity bound the integration test checks. Analysts review only REVIEW-band decisions;
  BLOCKs are automatic.

## What the cohort table shows: labels mislead until they mature

Final measurement per flagged 5-minute cohort. "Labels" columns use only what the label-joiner has
received. "True" columns use simulator ground truth, which the model and the label pipeline never
see.

| Cohort | Flagged | Pending | Precision (labels) | Recall (labels) | Precision (true) | Recall (true) | Fraud $ blocked |
|---|---|---|---|---|---|---|---|
| 05:25 | 2,147 | 0 % | 0.665 | 0.945 | 0.997 | 0.977 | $217,244 |
| 05:30 | 1,503 | 0 % | 0.695 | 0.964 | 0.999 | 0.977 | $152,396 |
| 05:35 | 3,593 | 0 % | 0.684 | 0.968 | 0.999 | 0.975 | $360,765 |
| 05:50 | 4,280 | 2.5 % | 0.685 | 0.968 | 0.999 | 0.974 | $359,438 |
| 06:00 | 3,170 | 51.8 % | 0.999 | 0.975 | 0.999 | 0.983 | $259,609 |

The label-based precision changes sharply as a cohort matures. In the 05:35 cohort it reads 1.000
for 30 minutes, because only fraud labels can arrive early: legit is never reported, it is
inferred from silence. At the 30-minute chargeback window the silence turns into "legit", and
precision falls to 0.684. True precision is 0.999. The gap is the chargeback rate: only 60 % of
card-testing and 70 % of adaptive fraud ever gets a chargeback (`chargeback.attack_prob`). So
about a third of correctly blocked fraud looks like a false positive forever. Two consequences:

- Measure a model on young cohorts and it looks perfect. Measure it on mature cohorts and it looks
  worse than it is. The dashboard therefore shows pending % next to every precision number.
- Phase 5's drift and retrain loop must not treat "no chargeback" as proof of a false positive.

False-block cost (legit customers blocked × $10) was $0–$30 per cohort.

## Training time after compaction (Phase 3 carry-over)

The stream processor merges each dataset's `live-*.parquet` files older than 60 s into one
`live-c-*.parquet` every 10 minutes. The first run merged 138 files per dataset into 6 in 10.4 s.
That run was inside the consume loop and stalled it, so compaction now runs on a background thread.

| | Phase 3 (no compaction) | Phase 4 (compacted) |
|---|---|---|
| `make train` wall time | 14 m 53 s | **10 m 10 s** |
| Feast point-in-time join | 861 s | 568 s |
| Test AP vs chargebacks / ground truth | 0.796 / 0.999 | 0.798 / 0.998 |

What remains is mostly the 6-hour backfill file. The retrained model (`m20261218-062053`) was
registered but not promoted, so the champion is unchanged.

## What broke and how it was fixed

1. **Compaction blocked the stream.** The first compaction took 10.4 s on the consume loop.
   Moved to a daemon thread. It is safe because it only touches files older than a minute, and the
   sink always writes new names.
2. **Compaction could delete files mid-training, and Feast could read its temp file.** Feast reads
   every file in the directory, and the temp file was `live-c-….tmp`. The temp file is now a
   dot-file, which Feast's scan skips. `make train` holds `data/offline/.training.lock`, and
   compaction skips while the lock is fresh (under 3 h old). Both are unit-tested.
3. **Training crashed when no labels were pending.** By 06:10 every chargeback in the backfill
   window had arrived, so the pending set was empty. Pandas made an Arrow array of type `null`, and
   `is_in` rejected it. The arrays are now typed explicitly.
4. **A Phase 2 test wrote a chargeback for a txn at epoch 0**, which showed up as a 57-year label
   delay. The test now uses a realistic timestamp, and Phase 4 checks ignore `reason = 'test'`.
5. **One analyst label sits on an ALLOW decision.** A scorer restart re-scored txns it had not
   committed (at-least-once delivery), using fresher features, and re-decided one as REVIEW. The
   decision log keeps the first decision, so Postgres says ALLOW while the analyst saw REVIEW. It is
   kept as a documented tolerance (≤ 1 %) rather than hidden.
6. **The analyst queue lives in memory.** Two redeploys (05:57, 06:10) dropped queued items before
   any reached the 15-minute SLA. Checked again without a restart: after the 06:24 attacks
   (card_testing + mule_ring, 2 min each), the analyst-sim reviewed 101 items (79 fraud, 22 legit)
   and expired 99 at the 15-minute SLA by 06:41. The queue drained to 0. So at 300 reviews/h,
   about half of a burst's REVIEW band is never looked at. That is the capacity story the
   Business dashboard shows.
7. **The cohort table showed counts as `48259.000`**: the table had a dashboard-wide 3-decimal
   setting. Ratios are now rounded in SQL and counts are plain integers.

## Decisions

- **`make up` still does not train** (Phase 3 carry-over). A fresh stack has no labels and no
  backfill, so there is nothing to train on yet. `make demo` (Phase 7) will chain
  backfill → train → up.
- **Labels never feed back into the simulator.** In reality a blocked card-testing txn is never
  charged, so it never gets a chargeback (label censoring). Here every attack txn gets a chargeback
  with its configured probability, whatever the model decided. That keeps training labels
  independent of the champion, which Phase 5's retrain loop needs for a fair comparison. It is
  worth revisiting if Phase 5 wants a more realistic feedback loop.

## Left for later phases

- PSI drift, champion vs shadow panels, and a retrain trigger: Phase 5.
- The cohort snapshot re-scans 2 hours of decisions every 30 s (p50 1.8 s, max 2.8 s here). That is
  fine at 200 TPS; at 1000 TPS it would need an index-only path or incremental counts.
