-- Phase 6: ranking at equal false-positive rate, same txns, both models.
-- For each model: the score threshold that flags a given share of normal txns, and the
-- share of this campaign's txns above it. Separates ranking from threshold choice.
WITH j AS (
  SELECT d.score AS seq, s.score AS base, g.campaign_id
  FROM decisions d JOIN shadow_decisions s USING (txn_id)
  LEFT JOIN ground_truth g USING (txn_id)
  WHERE NOT d.degraded AND d.decided_ts >= :'from'::timestamptz AND d.decided_ts < :'to'::timestamptz
), cut AS (
  SELECT f.fpr,
         percentile_disc(1 - f.fpr) WITHIN GROUP (ORDER BY seq) AS t_seq,
         percentile_disc(1 - f.fpr) WITHIN GROUP (ORDER BY base) AS t_base
  FROM j, (VALUES (0.0001), (0.0005), (0.001), (0.002), (0.005), (0.01), (0.02)) f(fpr)
  WHERE j.campaign_id IS NULL GROUP BY f.fpr
)
SELECT j.campaign_id, c.fpr AS normal_flagged, count(*) AS txns,
       round(avg((j.seq > c.t_seq)::int), 4) AS caught_seq,
       round(avg((j.base > c.t_base)::int), 4) AS caught_base
FROM j CROSS JOIN cut c WHERE j.campaign_id IN ('adaptive-0001', 'adaptive-0002')
GROUP BY 1, 2 ORDER BY 1, 2;
