-- Phase 6: catch rate by a victim card's hit number within one adaptive campaign.
-- Hit 1 = the card's first attack txn (its state holds only its own history);
-- later hits = the state already holds this attack. psql -v from=... -v to=...
WITH a AS (
  SELECT d.txn_id, d.card_id, d.event_ts, g.campaign_id,
         d.decision AS seq, s.decision AS base,
         row_number() OVER (PARTITION BY g.campaign_id, d.card_id ORDER BY d.event_ts) AS hit
  FROM decisions d
  JOIN shadow_decisions s USING (txn_id)
  JOIN ground_truth g USING (txn_id)
  WHERE g.attack_type = 'adaptive' AND NOT d.degraded
    AND d.decided_ts >= :'from'::timestamptz AND d.decided_ts < :'to'::timestamptz
)
SELECT campaign_id,
       CASE WHEN hit = 1 THEN '1' WHEN hit = 2 THEN '2' ELSE '3+' END AS hit,
       count(*) AS txns,
       round(avg((seq <> 'ALLOW')::int), 4) AS caught_seq,
       round(avg((base <> 'ALLOW')::int), 4) AS caught_base,
       round(avg((seq = 'BLOCK')::int), 4) AS blocked_seq,
       round(avg((base = 'BLOCK')::int), 4) AS blocked_base
FROM a GROUP BY 1, 2 ORDER BY 1, 2;
