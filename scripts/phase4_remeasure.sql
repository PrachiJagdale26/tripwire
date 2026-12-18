-- Phase 4's label and cohort numbers, re-measured on collision-free data (Phase 5 found
-- repeated txn ids before ~10:15 UTC). Window: txns between :'t0' and :'t1'.
-- docker exec -i tripwire-postgres-1 psql -U tripwire -v t0=... -v t1=... < this file

\echo '== labels by source (txns in window): count, delay txn -> label (s) p5/p50/p95'
SELECT source, is_fraud, count(*),
       round(percentile_cont(0.05) WITHIN GROUP (ORDER BY extract(epoch FROM label_ts - txn_ts))::numeric, 1) AS p5,
       round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM label_ts - txn_ts))::numeric, 1) AS p50,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM label_ts - txn_ts))::numeric, 1) AS p95,
       round(min(extract(epoch FROM label_ts - txn_ts))::numeric, 1) AS min_s,
       round(max(extract(epoch FROM label_ts - txn_ts))::numeric, 1) AS max_s
FROM labels
WHERE txn_ts >= :'t0' AND txn_ts < :'t1' AND coalesce(reason, '') <> 'test'
GROUP BY 1, 2 ORDER BY 1, 2;

\echo '== ingest lag label -> row in Postgres (s) p50/p99'
SELECT source,
       round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM received_ts - label_ts))::numeric, 2) AS p50,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM received_ts - label_ts))::numeric, 2) AS p99,
       count(*) FILTER (WHERE received_ts < label_ts) AS received_before_label
FROM labels
WHERE txn_ts >= :'t0' AND txn_ts < :'t1' AND coalesce(reason, '') <> 'test'
GROUP BY 1 ORDER BY 1;

\echo '== analyst verdicts against ground truth'
SELECT (g.txn_id IS NOT NULL) AS is_attack, l.is_fraud AS analyst_says_fraud, count(*)
FROM labels l LEFT JOIN ground_truth g USING (txn_id)
WHERE l.source = 'analyst' AND l.txn_ts >= :'t0' AND l.txn_ts < :'t1'
GROUP BY 1, 2 ORDER BY 1, 2;

\echo '== chargeback rate per attack type (ground truth) vs configured attack_prob'
SELECT g.attack_type, count(*) AS attack_txns,
       round(100.0 * avg((l.txn_id IS NOT NULL)::int), 1) AS chargeback_pct
FROM ground_truth g
LEFT JOIN labels l ON l.txn_id = g.txn_id AND l.source = 'chargeback'
WHERE g.event_ts >= :'t0' AND g.event_ts < :'t1'
GROUP BY 1 ORDER BY 1;

\echo '== flagged cohorts in window: final snapshot (labels vs ground truth)'
SELECT DISTINCT ON (cohort_start)
       to_char(cohort_start, 'HH24:MI') AS cohort, round(age_s / 60) AS age_min, txns, flagged,
       round(flagged_pending_pct::numeric, 1) AS pending_pct,
       round(precision_flagged::numeric, 3) AS prec_labels, round(recall_labelled::numeric, 3) AS rec_labels,
       round(true_precision::numeric, 3) AS prec_true, round(true_recall::numeric, 3) AS rec_true,
       round(prevented_usd) AS prevented_usd, round(false_block_cost_usd) AS false_block_usd
FROM cohort_metrics
WHERE cohort_start >= :'t0' AND cohort_start < :'t1' AND flagged >= 200
ORDER BY cohort_start, measured_at DESC;

\echo '== pending % over age for the largest flagged cohort: must only fall'
WITH c AS (
  SELECT cohort_start FROM cohort_metrics
  WHERE cohort_start >= :'t0' AND cohort_start < :'t1'
  ORDER BY flagged DESC LIMIT 1
)
SELECT to_char(m.cohort_start, 'HH24:MI') AS cohort, round(m.age_s / 60) AS age_min,
       round(m.flagged_pending_pct::numeric, 1) AS pending_pct,
       round(m.precision_flagged::numeric, 3) AS prec_labels, round(m.true_precision::numeric, 3) AS prec_true
FROM cohort_metrics m JOIN c USING (cohort_start)
WHERE (round(m.age_s) :: int) % 300 < 30
ORDER BY m.age_s;

\echo '== cohorts whose pending % ever rose between snapshots'
SELECT count(*) FROM (
  SELECT cohort_start, flagged_pending_pct - lag(flagged_pending_pct) OVER (PARTITION BY cohort_start ORDER BY measured_at) AS d
  FROM cohort_metrics WHERE cohort_start >= :'t0' AND cohort_start < :'t1'
) x WHERE d > 0.001;
