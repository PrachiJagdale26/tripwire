# Tripwire

Real-time fraud detection under live attack. A red-team simulator runs fraud campaigns against
a streaming scoring system (Kafka → Feast/Redis → LightGBM + SHAP). The system detects,
explains, degrades gracefully when its dependencies fail, and adapts when an attacker learns
to evade it, all visible in Grafana.

**Project site, with a replay of a real run:** https://prachijagdale26.github.io/tripwire/
(built from [`docs/`](docs); the replay data comes from `scripts/build_site_data.py`).

**Status: all seven phases complete.** [PLAN.md](PLAN.md) has the phase plan and the
decisions (D1–D13). [`results/`](results) holds the run logs behind every number in this
README: `phase1.md` … `phase7.md`, plus the raw JSON and logs they cite.

> **Where these numbers come from (D9).** Every run was on one cloud dev container, **not a
> laptop**: 4 vCPU (Xeon @ 2.30 GHz), 15.7 GB RAM, with all 15 containers on the same host. Each
> number below names the file it comes from. Re-run `make loadtest` or `make demo` on your own
> machine to replace them.

## Contents

1. [The storyline: `make demo`](#the-storyline-make-demo)
2. [Architecture](#architecture)
3. [Quick start](#quick-start)
4. [Redis fraud primitives](#redis-fraud-primitives)
5. [The model, and why no SMOTE](#the-model-and-why-no-smote)
6. [Measured results](#measured-results)
7. [Design decisions and trade-offs](#design-decisions-and-trade-offs)
8. [What broke and how I fixed it](#what-broke-and-how-i-fixed-it)
9. [Driving it by hand](#driving-it-by-hand)
10. [Limits and what's not done](#limits-and-whats-not-done)

## The storyline: `make demo`

```bash
make up      # first run: build, 30-day backfill, every service healthy (9 min 3 s from wiped volumes)
```

```bash
make demo    # ~10-12 minutes; prints a narrated timeline, annotates all three dashboards
```

Open Grafana (http://localhost:3000) on the ML dashboard while it runs. Nothing in the demo
is scripted to succeed. Each act waits for the system to do the thing and fails on a timeout
if it does not: the attacker must climb, the PSI alert must fire, the retrainer must train,
shadow and promote. Every number it prints is queried from Postgres or Prometheus, and the run
is saved to `results/demo-<time>.json`.

| Act | What happens | Run 3 (`phase7-demo-run3.log`) | Run 4, final code (`phase7-demo-run4.log`) |
|---|---|---|---|
| 0 | Champion set to a backfill-only model (`m20261218-161203`, never saw the adaptive attacker); demo timings switched on | | |
| 1 · normal traffic | 200 TPS scored; the scorer collects its drift baseline (60 s) | 20,214 txns, 0.099 % blocked | 27,335 txns, 0.128 % blocked |
| 2 · card testing → detection | 40 stolen cards, 25 tiny charges/s for 45 s | **97.2 %** of 1,012 caught | **93.5 %** of 1,153 caught; RedisBloom: 1,400 txns from flagged devices vs 200 in the minute before |
| 3 · adaptive attacker evades | It drops one signal each time 30 % of its txns are caught | level 0 → 2 in 60 s; caught 71 % → **3.8 %** | level 0 → 2 in 61 s; caught 72 % → **4.0 %** |
| 4 · drift alert | `FeatureDrift`: max PSI > 0.2 for 2 minutes | pending 02:05, firing 04:05; `txn_count_10m` 0.45 | pending 02:19, firing 04:19; `txn_count_10m` 0.69 |
| 5 · retrain → shadow → promote | label wait 90 s, train on backfill + last 10 min, 2-minute shadow, judged on final labels | `m20261218-165350`: **308 of 308** labelled frauds caught vs 14; +$6,102 | `m20261218-170455`: **563 of 568** vs 36; +$11,126 |
| 6 · recovery | the new champion serves | adaptive caught **5.5 % → 100 %**; normal blocked 0.025 % | adaptive caught **5.7 % → 99.9 %**; normal blocked 0 of 12,009 |
| | **total** | **9 min 58 s** | **10 min 28 s** |

All four recorded runs completed every act; [results/phase7.md](results/phase7.md) has all
four. **A fifth run started from wiped volumes** (`make clean && make up && make demo`, no
model on disk, `phase7-clean-run.log`). `make clean` took 14 s, `make up` 9 m 3 s, and
`make demo` 12 m 4 s: 60 s to train its own starting champion, then an 11 m 31 s storyline.
That is **21 m 21 s from wipe to recovery**. On that run, card testing was 71.1 % caught,
the challenger caught 609 of 610 labelled frauds vs 0, and adaptive went 0.0 % → **100 %**
caught with 0.025 % normal blocked (`demo-2026-12-18T173338Z.json`). Run 2 recovered to only 79.6 %: drift fired 9 s after the evasion began, and a 30 s label
wait left the challenger 40 s of labelled level-2 traffic. The demo label wait is now 90 s.
Act 1's blocked rate includes the minute the restarted scorer works through its backlog. In
run 4, 35 legitimate new-device txns scored 31–82 s late were blocked in that minute (0.19 %),
against ≤ 0.02 % in the minutes after. The cause is not proven.

![ML dashboard over demo run 4](results/phase7-ml-dashboard.png)

**The demo compresses the slow clocks, and says so (D6).** `docker-compose.demo.yml` overrides
six settings on five services. `make demo` switches them on and puts the normal ones back when
it ends:

| Setting | Normal | Demo | Why it matters |
|---|---|---|---|
| `simulator.seconds_per_sim_day` | 60 | 2 | chargebacks land 2–60 s after the txn instead of 1–30 min |
| `labels.maturity_s` | 1800 | 60 | "no chargeback yet" may count as legit after 60 s |
| `scorer.drift_window_s` / `drift_baseline_s` | 600 / 600 | 120 / 60 | PSI over the last 2 min against the model's first minute live |
| `retrain.label_wait_s` | 600 | 90 | wait for labels after the alert (demo chargebacks take up to 60 s) |
| `retrain.live_minutes` | 60 | 10 | train on the demo's own traffic |
| `retrain.shadow_min_s` | 2100 | 120 | shadow long enough for labels to mature |

The spec asked for 3 minutes. With a real retrain, shadow and label maturity in the loop it
cannot fit: training alone takes about 90 s. I asked, and the choice was the real loop at about
10 minutes over a faked 3-minute one. The same loop at normal timings ran end to end in
Phase 5 (drift 7 minutes after launch, promotion after a 35-minute shadow: `results/phase5.md`).

**What the demo does not show.** The drift alert went pending during card testing, before the
evasion (Act 4 prints when it went pending and when it fired). Any attack moves the PSI, so
drift says "traffic changed", not "we are being evaded". Act 5 ran because drift persisted
through the evasion, and its labels came from the evasion. The demo leaves the promoted model
as champion.

## Architecture

```mermaid
flowchart LR
  subgraph redteam[Red team]
    SIM["simulator<br/>300k cards · 200 TPS<br/>card testing · ATO · mule ring · adaptive"]
  end
  subgraph kafka["Kafka (KRaft, 6 partitions by card)"]
    TX[[transactions]]
    DEC[[decisions]]
    CB[[chargebacks]]
    AR[[analyst_reviews]]
    ATK[[attacks: ground truth]]
  end
  SIM --> TX & CB & ATK
  DEC -->|its own blocks| SIM

  TX --> SP["stream-processor<br/>exact windows"]
  CB --> SP
  SP -->|"fp:* ZSET · HLL · SET · Bloom (TTLs)"| R[("Redis Stack<br/>online store + primitives")]
  SP -->|Feast push, 200 ms batches| R
  SP -->|parquet| OFF[("offline store<br/>data/offline")]
  TX --> EP["embedding-pusher<br/>GRU state per card (numpy)"]
  EP -->|Feast push card_embedding| R

  TX --> SC["scorer (champion)<br/>fetch → LightGBM → policy → SHAP<br/>rules fallback, breaker"]
  R -->|"Feast online, 25 ms budget"| SC
  SC --> DEC
  SC -->|decision log| PG[("Postgres")]
  TX --> SH["shadow-scorer (challenger)"]
  R --> SH
  SH -->|shadow_decisions| PG

  DEC -->|REVIEW band| AN["analyst-sim<br/>300 reviews/h, noisy"]
  AN --> AR
  CB & AR & ATK --> LJ[label-joiner]
  LJ -->|labels · ground_truth · cohorts| PG

  PROM[Prometheus] -->|FeatureDrift alert| RT["retrainer<br/>labels → train → shadow → promote"]
  OFF -->|point-in-time join, txn − 1 ms| RT
  PG -->|final labels| RT
  RT -->|registry.json| MOD[("models/")]
  MOD --> SC & SH
  PROM --> G[Grafana: SRE · ML · Business]
  PG --> G
```

One Python 3.11 image runs every service; each picks its entrypoint. All 15 containers:

| Service | Role |
|---|---|
| kafka | KRaft broker, single node, topics from `config.yaml` |
| redis | Redis Stack: Feast online store (`feast:*`) and the fraud primitives (`fp:*`, RedisBloom) |
| postgres | decision log, shadow decisions, labels, ground truth (dashboards and evaluation only), cohort metrics, model events |
| init | one-shot: topics, `sql/` migrations, `feast apply`, 30-day backfill (first run ~6 min) |
| simulator | seeded population, normal traffic, attacks via `POST /attacks/{type}` (port 8001); the adaptive attacker reads `decisions` |
| stream-processor | exact sliding windows + Redis primitives → Feast pushes; parquet landing (compacted every 10 min); DLQ; chargebacks → Bloom |
| scorer | `transactions` → Feast → LightGBM → 3-band policy → SHAP top-3 reasons → `decisions` + Postgres; rules fallback tagged `degraded=true`; PSI drift; API on 8002 |
| shadow-scorer | the registry's challenger on the same txns (own consumer group): `shadow_decisions` only |
| analyst-sim | works the REVIEW queue: 300 reviews/h, highest score first, 92 % detection, 3 % false alarms |
| label-joiner | chargebacks + analyst verdicts → `labels`; attacks → `ground_truth`; cohort snapshot every 30 s |
| retrainer | drift → wait for labels → train on backfill + last 60 min live → 35-minute shadow → promote if net value is higher; API on 8003 |
| embedding-pusher | Phase 6: folds each txn into its card's 16-number GRU state, off the scoring path → Feast `card_embedding` |
| probe | synthetic Kafka / Redis / Postgres checks for the SRE dashboard |
| prometheus, grafana | scraping, alert rules (`infra/prometheus/alerts.yml`); three dashboards provisioned as code (`scripts/build_dashboards.py`) |
| redis-chaos | `chaos` profile only: TCP latency proxy between scorer and Redis |

## Quick start

Needs Docker (Compose v2), `make`, `git` and [uv](https://docs.astral.sh/uv/). The demo,
tests and training scripts also run on the host, where LightGBM needs the OpenMP runtime: on
Debian/Ubuntu (including WSL2), `sudo apt install -y libgomp1`. On Windows, run everything
inside WSL2 with Docker Desktop's WSL integration on, and give WSL at least 12 GB of memory
plus swap (`%UserProfile%\.wslconfig`: `[wsl2]`, `memory=12GB`, `swap=16GB`). With WSL's
default 8 GB, the backfill in `make up` was killed for lack of memory (exit 137).

```bash
make up            # builds the image, starts everything, waits until healthy
```

```bash
make train PROMOTE=1   # a fresh stack has no model; make demo trains one itself if needed
```

```bash
make check         # ruff + 96 unit tests
```

```bash
make test-integration  # 51 checks against the running stack
```

Grafana: http://localhost:3000 (anonymous viewer; admin login from `.env`) · Prometheus:
http://localhost:9090 · Kafka from the host: `localhost:9094`. `make up` creates `.env` from
`.env.example` on first run; change the passwords there. Behind a TLS-intercepting proxy:
`make up EXTRA_CA_CERT=/path/to/ca.crt`. Configuration is one file, `config.yaml`; every key
can be overridden with `TRIPWIRE__<SECTION>__<KEY>`. No secret lives in the repo.

## Redis fraud primitives

The stream processor keeps raw fraud primitives in Redis next to Feast's keys
(`stream/primitives.py`). The stream reads each txn's features back from them and pushes them
to Feast, so the scorer gets them in its single Feast fetch. Every key has a TTL, so stale
signals disappear on their own.

| Key | Type | What it answers | TTL | Where you see it |
|---|---|---|---|---|
| `fp:card:{card}:txns` | **sorted set**: member `txn_id\|amount`, score = event ms | exact sliding windows: count and sum in the last 1 min / 10 min / 1 h (`ZRANGEBYSCORE`, trimmed past 1 h). Exact, not bucketed: card testing's 25 charges in a minute are counted to the txn | 3,700 s | `txn_count_1m/10m/1h`, `txn_sum_*`: card testing's main signal |
| `fp:card:{card}:merch:{b}` | **HyperLogLog** per 10-minute bucket | distinct merchants in the last hour (`PFCOUNT` over 6 buckets): 12 KB per key at most, whatever the merchant count; ~0.8 % error | 4,200 s | `distinct_merchants_1h`: 35 for card testing vs 13 for a busy normal card (p95) |
| `fp:dev:{device}:cards` | **set** | cards seen on this device in 24 h: a one-hop graph feature (`SCARD`) | 86,400 s | `cards_per_device_24h`: 47 minimum on a mule-ring device vs 1 at the normal p99 |
| `fp:card:{card}:devices` | **set** | has this card used this device before? (`SADD` returns 1 for a new pair) | 30 days | `is_new_device`: account takeover's main signal |
| `fp:bf:compromised_devices` | **Bloom filter** (RedisBloom) | is this device tied to confirmed fraud? Each chargeback adds its device (`BF.MADD`); each batch of txns is checked (`BF.MEXISTS`) | 30 days, rotated not refreshed | `tripwire_compromised_device_txns_total` on the ML dashboard |

Separation figures are from `results/phase2.md`.

The Bloom filter is a **live signal, not a model feature**, on purpose. A Bloom filter has no
history, so a training row cannot ask "was this device in the filter 1 ms before the txn?".
Training would have to use the filter as it is today, which includes chargebacks that arrived
after the txn. The leak notebook measured exactly that mistake: that model looks perfect
offline (100 % caught on every attack) and loses 47 % of its net value online
([below](#the-leak-experiment)). The honest point-in-time version of the flag adds nothing the
device and velocity features did not already have (+$106/h). Normal customers hit the filter
too: a friendly-fraud dispute (0.03 % of normal txns) flags a legitimate device.

## The model, and why no SMOTE

**Features** (19, from Feast): velocity over 1 min / 10 min / 1 h, distinct merchants, cards per
device, new device, 30-day card profile (amount mean/std, top MCCs, active hours), and
on-demand transforms computed at request time (amount ratio and z-score against the profile,
hour deviation, `is_new_device`). Training joins them **at txn time − 1 ms**, the state the
scorer sees. Phase 5 replaced Feast's Dask join with our own `merge_asof` join that uses
Feast's definitions (D12). On 12,000 real txns all 19 features matched, nulls included.

**LightGBM** with:
- monotone +1 constraints on velocity, device and graph features: more activity never lowers
  the score;
- early stopping on validation average precision;
- time-ordered splits only: train, then 1 h validation, then 1 h test.

**Weights instead of resampling.** Each training row's weight combines three things:
- **sampling correction:** all positives are kept, 10 % of negatives, and those are weighted ×10;
- **balanced class weight:** total positive weight equals total negative weight;
- **fraud cost:** within positives, weight ∝ amount, floored at $25, because a validated test
  card is resold.

Thresholds come from a search on the validation hour: two cut-offs (REVIEW, BLOCK) that
maximise net value (fraud stopped − $10 per good customer blocked − $3 per review) under the
analysts' capacity of 300 reviews an hour.

**Why not SMOTE:**
1. **Fraud is not rare in this training set.** 57,686 positives in the 6-hour window, and
   with negatives sampled at 10 %, positives are 12 % of the rows (`results/phase3.md`). There
   is nothing to oversample.
2. **Interpolated rows are impossible rows.** SMOTE draws points between two frauds in feature
   space. Halfway between a card-testing row and an account takeover is a txn with 17.5
   charges a minute, `is_new_device` = 0.5 and an amount z-score nobody produced. The trees
   would learn splits on regions real traffic never visits.
3. **It breaks point in time.** Each real row is the state at one instant of one card. A
   synthetic row mixes two cards at two times: no feature store could serve it, and it
   cannot be checked against what the scorer would have seen.
4. **It breaks the cost model.** Thresholds are chosen in dollars on the real class mix and
   real amounts. Resampling changes the score distribution the thresholds are chosen on. Class
   weights give the same balance with no fake data, and amount weights do what SMOTE cannot:
   make a $900 fraud matter more than a $2 one.

**Explanations.** SHAP TreeExplainer runs only for REVIEW and BLOCK decisions. Each gets its
top 3 reasons in the decision log. Explaining every txn was the largest stage in the first
load test (24.9 ms p99 at 1000 TPS); explaining only flagged txns removed it.

**Fallback.** Each feature fetch has a 25 ms budget. After 3 misses in a row a breaker opens:
for 5 s the rules decide, reading only in-process state, never Redis (D5). If the stream
processor falls 2,000 messages behind, features count as stale, and the stricter of model and
rules decides. Every such decision is tagged `degraded=true` with its reason.

## Measured results

### Scoring latency: SLA p99 < 50 ms (`make loadtest` → `results/phase3-loadtest.json`)

Per transaction, Kafka read → decision produced, 150 s per level, champion `m20261218-051923`:

| TPS (scored/s) | p50 | p95 | **p99** | Feast fetch p50 / p99 | Max consumer lag | Scorer CPU |
|---|---|---|---|---|---|---|
| 200 (201) | 6.1 ms | 8.3 ms | **10.8 ms** | 3.3 / 5.9 ms | 14 | 23 % |
| 500 (497) | 7.8 ms | 11.5 ms | **14.7 ms** | 4.6 / 9.3 ms | 32 | 29 % |
| 1000 (997) | 11.3 ms | 14.8 ms | **18.6 ms** | 7.4 / 14.0 ms | 58 | 34 % |

Event → decision is 41 / 74 ms (p50 / p99) at 200 TPS; about 25 ms of that is the simulator
backdating events across its 50 ms tick. Later measurements, same SLA:
- **Under chaos** (`results/phase5.md`):
  - Redis +80 ms of latency: p99 7.3 ms, because the rules decide.
  - Stream processor paused: p99 43.6 ms.
  - The recovery phase after Redis chaos: p99 **61.4 ms, over budget**, during one ~10 s spike.
- **With sequence features** (`results/phase6.md`): p99 33.6 ms vs 24.4 ms for the same txns
  without them.

### Stream processing (`results/phase2.md`, `phase2-run.json`)

| Target TPS | Consumed/s | Max lag | Batch p99 | Event → features p50 / p99 | CPU |
|---|---|---|---|---|---|
| 200 | 200.4 | 8 | 7.9 ms | 69 / 233 ms | 16.8 % |
| 1000 | 998.0 | 63 | 24.6 ms | 80 / 248 ms | 22.5 % |

Event → features is dominated by the 200 ms push micro-batch (D3), not by processing.

### Model on the backfill test hour (`results/phase3.md`; champion manifests in `models/`)

AP vs ground truth 0.999; AP vs chargeback labels 0.796; 0.0028 % of normal txns blocked.
Per attack, blocked or reviewed: card testing 99.1 %, account takeover 97.8 %, mule ring
99.9 %, adaptive (not adapting yet) 99.6 %.

**Read these with care.** The simulated attacks are textbook: each is built to move specific
features, and the model finds exactly those. Near-perfect separation shows the pipeline works
end to end. It does not show the model would catch real fraud this well. The informative
numbers are the ones where it fails: the arms race, level 4, and the leak experiment.

### Labels arrive late, and label-based metrics mislead (`results/phase7-phase4-remeasure.txt`)

Re-measured in Phase 7 on clean data (txns 12:30–15:00). The Phase 4 tables were taken before
the txn-id fix and are superseded. Query: `scripts/phase4_remeasure.sql`.

| Label source | Count | Delay txn → label p5 / p50 / p95 |
|---|---|---|
| chargeback (fraud) | 20,457 | 148 / 926 / 1,714 s (configured 1–30 sim days × 60 s; observed 60.0–1,799.9 s) |
| analyst, fraud | 119 | 5.2 / 295 / 878 s |
| analyst, legit | 173 | 5.1 / 113 / 660 s |

- **Analysts vs ground truth:**
  - 117 of 123 attack txns judged fraud (95 %; configured 92 %).
  - 2 of 169 normal txns judged fraud (1.2 %; configured 3 %).
- **Chargeback rate per attack** (ground truth): card testing 59.4 %, adaptive 70.0 %, mule
  ring 90.5 %, account takeover 95.3 % (configured 60 / 70 / 90 / 95 %).

Final snapshot of the largest flagged cohort, 12:35 (5,186 flagged):

| Age | Pending | Precision (labels) | Precision (true) |
|---|---|---|---|
| 5 min | 97.7 % | 1.000 | 1.000 |
| 30 min | 46.2 % | 1.000 | 1.000 |
| 35 min (matured) | 0 % | **0.603** | 1.000 |

Label-based precision reads 1.000 while labels are pending, because only fraud labels arrive
early: legit is inferred from silence. At maturity it drops to 0.603 while true precision stays
1.000, because 40 % of card testing never gets a chargeback. No cohort's pending % rose
between snapshots (0 of all cohorts in the window). This is why the dashboards show pending %
next to every precision, and why the retrainer judges a challenger only on matured labels.

### The arms race at normal timings (`results/phase5.md`, `phase5-armsrace.log`)

- **Evasion:** the adaptive attacker reached level 2 one minute after launch. The champion
  went from 100 % caught to **under 1 %**.
- **Drift:** fired 7 minutes after launch (`txn_count_10m` PSI 0.251; attack-free PSI ≤ 0.004).
- **Retrain:** the challenger was trained on backfill plus the last hour (3,093 live
  positives).
- **Shadow (35 min):** the challenger caught **98.1 %** vs 5.8 % for the champion, flagging 10
  of 598,653 normal txns.
- **Promotion:** on labels alone, +$32,604 net value. Live catch rate afterwards: 97.1–99.2 %.

`make replay` backtested the same window in 3 minutes: the live champion's replayed decisions
agreed with its live ones on 99.99 % of 129,823 txns.

### Chaos (`make chaos` → `results/phase5-chaos.json`)

| Phase | p99 | Degraded | Card testing caught | Normal flagged |
|---|---|---|---|---|
| baseline | 35.6 ms | 0.05 % | 98.8 % | 0 of 18,360 |
| Redis +80 ms (±20) | 7.3 ms | 100 % (breaker open) | 100 % | 4 of 18,118 |
| recovery | **61.4 ms** | 0.42 % | 100 % | 0 of 17,822 |
| stream processor paused | 43.6 ms | 88.8 % (stale features) | 100 % | 8 of 18,180 |
| recovery | 29.4 ms | 6.1 % | 100 % | 0 of 18,058 |

### The leak experiment

[`notebooks/leak_experiment.ipynb`](notebooks/leak_experiment.ipynb) →
`results/phase7-leak-experiment.json`. Same txns, labels, weights and threshold search; only the
time features are read at changes. "Offline" is the test hour scored with the variant's own
features, what its training report would show. "Online" is the same model on point-in-time
features, what the scorer fetches.

| Variant (features read at) | Offline: net $/h | Online: net $/h | Gap | ATO caught off → on | Card testing off → on |
|---|---|---|---|---|---|
| `correct` (txn − 1 ms) | 1,178,806 | 1,178,806 | 0 | 98.8 → 98.8 % | 97.7 → 97.7 % |
| `leak_self` (txn time: counts itself) | 1,179,835 | 1,171,509 | −8,326 | 99.4 → 95.6 % | 98.0 → 97.6 % |
| `leak_hourly` (end of the hour) | 1,163,909 | 766,581 | **−397,328 (−34 %)** | 91.8 → 67.7 % | 55.9 → 28.6 % |
| `leak_device_flag` (+ "device has a chargeback", as of training time) | **1,180,130** | 622,149 | **−557,981 (−47 %)** | **100 → 20.1 %** | **100 → 34.0 %** |
| `device_flag_pit` (same flag, txn − 1 ms) | 1,178,912 | 1,178,912 | 0 | 99.4 → 99.4 % | 96.8 → 96.8 % |

- **The label leak looks best on paper.** It has the highest offline net value and AP against
  labels (0.814 vs 0.796), and 100 % caught on every attack.
- **It is the worst online.** Every positive row carries the flag, because the flag *is* the
  chargeback, read from the future. Online, only half of them (49.3 %) can have it.
- **The hourly snapshot breaks the operating point.** Its thresholds were chosen on features
  the scorer never sees.
- **The off-by-one join barely matters here.** The attacks are separated by wide margins.

Nothing in any training report warns about these leaks.

### Sequence embeddings: where they did not help (`results/phase6.md`)

The spec expected embeddings to beat hand-crafted velocity features on account takeover.
**They did not, anywhere it mattered**, and the sequence model is not the champion.

| Comparison | Without | With sequence features |
|---|---|---|
| Account takeover, backfill test hour | 98.75 % | 98.75 % |
| Every attack type, test hour | within 0.3 points | within 0.3 points |
| Zero-shot adaptive level 2 (models trained on level 0 only) | 0.51 % | 0.01 % |
| Live A/B, adaptive level 3, caught | 53.5 % | 43.9 % |
| Corrected features, level 3 | 73.8 % | 68.6 % |
| Level 4 (attacker replays the victim's own device) | 0 % | 0 % |
| Scoring p99 | 24.4 ms | 33.6 ms |

Account takeover is already caught at 98.75 % by `is_new_device` and the amount z-score:
there is nothing left for a sequence model to add. The representation is not empty:
`seq_surprise` alone separates the adaptive attacker from normal traffic with AUC 0.88. But it
catches 0 % at 0.01 % or 0.1 % of normal traffic flagged, because normal cards produce plenty
of out-of-character txns. The phase's most useful output was a bug it surfaced: an offline
TTL that had polluted every training set since Phase 3 ([below](#what-broke-and-how-i-fixed-it)).

**Level 4 is out of reach today.** Even a champion trained on it catches 0 % at its threshold.
Lowering the threshold to 0.8 catches 52.8 % but flags 0.95 % of normal traffic, about 6,800
an hour at 200 TPS, against an analyst budget of 300. A level-4 txn looks like 3 % of normal
traffic. The signal left to add is the attacker's IP and location, which the model does not
have.

## Design decisions and trade-offs

The full table, with what the spec said and why, is in [PLAN.md](PLAN.md#1-decisions-to-approve-first).

| # | Decision | Trade-off |
|---|---|---|
| D1 | Redis Stack (RedisBloom) holds Feast's online store and the `fp:*` primitives | one container instead of two; Feast and primitives share Redis's latency, which the chaos run exploits |
| D3 | Feast pushes micro-batched every 200 ms | keeps up at 1000 TPS (batch p99 24.6 ms); adds ≤ 200 ms of feature staleness, shown on the dashboard |
| D4 | on-demand features in Python mode, in the scorer | +0.4 ms per fetch vs several ms for pandas mode |
| D5 | the fallback reads only in-process state | under Redis chaos the rules stay fast (p99 7.3 ms); the rules see less than the model |
| D6 | the demo compresses chargebacks, maturity, drift and shadow clocks | a ~10-minute real loop instead of a 45-minute one; the timings are an override file, listed above |
| D7, D11 | backfill: 300k-card "hot population", 30 days of profile history at 1 txn/card/day, 6 hours at the live rate for training | training matches the serving rate without generating 0.5–2.6 B events |
| D12 | own point-in-time join (`merge_asof`) on Feast's definitions | Feast's Dask join was OOM-killed at 12.1 GB because its memory grows with rows per key squared. Ours: 13.7 s, 1.89 GB on the same hour. We now own the join's correctness, so it is checked against Feast and against the online fetch |
| D13 | torch trains the GRU on the host; numpy serves the same weights | no CUDA wheels in the image; a unit test pins numpy to `torch.nn.GRUCell` |
| — | promotion judged on final labels only (txns older than the 30-minute maturity) | a slow shadow (35 min) rather than a fast wrong verdict: young labels make every model look precise |
| — | drift = PSI against the model's first 10 minutes live, not its training data | training data held attacks and a different new-device rate, so training-based PSI fired with no attack running. Live-baseline PSI says "traffic changed since this model went live" |
| — | labels never feed back into the simulator (a blocked txn still gets its chargeback) | keeps labels independent of the champion, so challenger and champion compare fairly; less realistic than real label censoring |
| — | SHAP only for REVIEW and BLOCK | ALLOW decisions have no reasons in the log |

## What broke and how I fixed it

The ones that changed the design or the numbers. Each phase's file lists all of them.

1. **A 30-day TTL on a first-seen fact (Phase 6; wrong since Phase 2).**
   - *Bug:* a `card_device` row is written once, when a card first uses a device. Offline, the
     join dropped those rows after 30 days, so old devices read as new. Online, Redis kept
     answering "seen".
   - *Effect:* 9.0 % of normal training rows had `is_new_device = 1` against a real 3 %. 39 %
     of level-4 attack txns read "new device" offline and none online.
   - *Fix:* the TTL was removed and the dataset cache got a schema version.
   - *Result:* the baseline's level-3 catch went from 53.3 % to **73.8 %**, with 7× fewer normal
     txns flagged, and the champion was retrained. Found because an offline replay caught 22 %
     of a window the live scorer had caught 0 % of. (`phase6.md`)
2. **Repeated transaction ids, 19 % of all txns (Phase 5).**
   - *Bug:* the live simulator was seeded only from config, so every restart replayed the
     previous run's ids. The decision log and labels dropped the repeats silently
     (`ON CONFLICT DO NOTHING`), and a chargeback could attach to the wrong txn.
   - *Fix:* fresh entropy per run, with the population still fixed by the seed.
   - *Cost:* the first arms-race run and the Phase 4 label tables were invalidated and
     re-measured (`phase5.md`, `phase7-phase4-remeasure.txt`).
3. **Feast's offline join OOM-killed retraining (Phase 5).** Memory grew with rows per key
   squared, and attacks concentrate rows on a few devices. Replaced by our own join (D12).
4. **Live chargebacks never reached training (Phase 5).**
   - *Bug:* the backfill label file calls arrival `event_ts_ms`; the live files call it
     `chargeback_ts_ms`.
   - *Effect:* the first challenger trained on 81 live positives instead of 3,093 and caught
     0.2 % in shadow.
5. **PSI against the training hour fired with no attack running (Phase 5).** Attack-free PSI
   was 0.69. Drift now compares against the model's first 10 minutes live: attack-free PSI
   ≤ 0.005.
6. **The decision log never wrote a row (Phase 3).**
   - *Bug:* the writer thread got a method instead of its result, died on an uncaught
     exception, and the queue dropped rows silently.
   - *Fix:* the writer now survives any error, and there are drop and failure counters, a
     panel, and the `DecisionLogFailing` alert.
7. **SHAP on every txn nearly used the whole budget (Phase 3).** It was the largest stage:
   24.9 ms of a 49.5 ms p99 at 1000 TPS. Explaining only flagged txns brought the p99 to 18.6 ms.
8. **The simulator made fraud trivially easy (Phase 3).** No normal customer ever used a new
   device, so `is_new_device` alone separated fraud. Added 3 % legitimate device churn.
9. **Labels stamped up to 26 s before they were known (Phase 5).**
   - *Bug:* `received_ts DEFAULT now()` takes the *transaction start*, and the label-joiner
     left a read transaction open after each snapshot.
   - *Fix:* commit after reads, and `clock_timestamp()`.
10. **Kafka lost all topics on restart; the probe deadlocked (Phase 1).**
    - *Topics:* the image writes to `/tmp`, not the volume; fixed with `KAFKA_LOG_DIRS`.
    - *Deadlock:* confluent-kafka clients are not thread-safe; each client now has exactly one
      owner thread.
11. **The Bloom filter was write-only (Phase 7).**
    - *Bug:* chargebacks filled it from Phase 2 on, and nothing read it.
    - *Fix:* it is now a live signal with a metric and a panel, and the demo reports its hits.
      The leak notebook shows why it is not a model feature.
12. **Restart catch-up pushes p99 near the SLA.** Right after `make demo` recreates the
    scorer, its first minute ran at p99 48.7–49.8 ms while it worked through the restart
    backlog (`phase7-demo-run1.log`). The chaos script waits out this catch-up before measuring
    (`phase5.md`); the demo does not.
13. **The stream processor landed half-written parquet files (Phase 7, found on the clean run).**
    - *Bug:* each 30 s flush wrote `live-*.parquet` in place, so a reader that listed the
      folder mid-write (training, replay, a test) could open a file with no footer. The
      integration suite hit one: `Parquet magic bytes not found in footer`.
    - *Fix:* write to a dot-file and `os.replace` it, as compaction already did.

## Driving it by hand

```bash
make attack TYPE=card_testing DURATION=60   # or account_takeover, mule_ring, adaptive
```

```bash
curl -s -XPOST localhost:8001/attacks/adaptive -H 'content-type: application/json' -d '{"start_level": 4, "hold": true}'   # one evasion level, held
```

```bash
make traffic TPS=500
```

```bash
make train PROMOTE=1      # point-in-time training set, LightGBM, thresholds, registry (79 s once the dataset cache exists)
```

```bash
make retrain              # retrain now, skipping drift + label wait; UNTIL=2026-12-18T14:00:00Z ends the live window there
```

```bash
make replay FROM=2026-12-18T10:35:00Z MINUTES=10 MODEL=m20261218-104826   # backtest a model on a past window
```

```bash
make loadtest             # scoring latency per stage at 200/500/1000 TPS
```

```bash
make chaos                # Redis latency, then a paused stream processor
```

```bash
make embeddings           # train the card sequence GRU (torch CPU, on the host) and seed Feast
```

```bash
make train EMBEDDINGS=1   # LightGBM + card sequence features
```

```bash
uv sync --group notebook && uv run --env-file .env jupyter lab notebooks/   # the leak experiment
```

## Limits and what's not done

- **One host, simulated world.** Everything ran on a 4-vCPU container with simulated fraud
  built to be separable. The latency numbers are this container's; the detection numbers
  describe the simulator.
- **Round two of the arms race (level 3 after a promotion) was not re-run end to end** at
  normal timings. It was detected in Phase 5, and the retrain was OOM-killed before the D12 fix.
  The Phase 6 retrain covered level 3 (84.3 % caught) but was forced, not drift-triggered.
- **The attacker's IP and location are not features**, which is why level 4 is undetectable
  at the review budget.
- **No label censoring:** blocked fraud still gets its chargeback (see trade-offs).
- **The analyst queue and the adaptive attacker's memory are in-process** and reset when their
  containers restart.
