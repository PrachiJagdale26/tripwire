"""Cohort metrics: each 5-minute prediction-time cohort, re-measured as labels arrive.

A flagged (REVIEW/BLOCK) txn is *pending* until it has a label, or until the chargeback
window (`maturity_s`) has passed without one, after which "no chargeback" means legit.
Precision is over flagged txns with a final status; recall is the flagged share of the
cohort's fraud-labelled txns. Ground-truth columns show what labels cannot yet see.
"""

from __future__ import annotations

from typing import Any

import psycopg

from tripwire.common.config import Config

SNAPSHOT_SQL = """
WITH d AS (
    SELECT date_bin(make_interval(secs => %(bucket)s), dec.decided_ts, 'epoch') AS cohort,
           dec.decision, dec.amount, dec.decided_ts,
           l.is_fraud,
           g.txn_id IS NOT NULL AS is_attack
    FROM decisions dec
    LEFT JOIN resolved_labels l USING (txn_id)
    LEFT JOIN ground_truth g USING (txn_id)
    WHERE dec.decided_ts >= now() - make_interval(secs => %(horizon)s)
      AND dec.decided_ts < date_bin(make_interval(secs => %(bucket)s), now(), 'epoch')
), s AS (
    SELECT *,
           decision <> 'ALLOW' AS flagged,
           CASE WHEN is_fraud IS NOT NULL THEN is_fraud
                WHEN decided_ts < now() - make_interval(secs => %(maturity)s) THEN false
           END AS status                      -- NULL = pending
    FROM d
)
INSERT INTO cohort_metrics
SELECT cohort, now(), extract(epoch FROM now() - cohort)::real,
       count(*),
       count(*) FILTER (WHERE flagged),
       count(*) FILTER (WHERE decision = 'BLOCK'),
       100.0 * count(*) FILTER (WHERE flagged AND status IS NULL)
             / NULLIF(count(*) FILTER (WHERE flagged), 0),
       count(*) FILTER (WHERE is_fraud),
       count(*) FILTER (WHERE flagged AND status)::real
             / NULLIF(count(*) FILTER (WHERE flagged AND status IS NOT NULL), 0),
       count(*) FILTER (WHERE flagged AND is_fraud)::real
             / NULLIF(count(*) FILTER (WHERE is_fraud), 0),
       count(*) FILTER (WHERE is_attack),
       count(*) FILTER (WHERE flagged AND is_attack)::real
             / NULLIF(count(*) FILTER (WHERE is_attack), 0),
       count(*) FILTER (WHERE flagged AND is_attack)::real
             / NULLIF(count(*) FILTER (WHERE flagged), 0),
       coalesce(sum(amount) FILTER (WHERE decision = 'BLOCK' AND is_attack), 0),
       %(false_block)s * count(*) FILTER (WHERE decision = 'BLOCK' AND NOT is_attack)
FROM s GROUP BY cohort
ON CONFLICT DO NOTHING
"""


def snapshot(conn: psycopg.Connection, cfg: Config) -> int:
    params: dict[str, Any] = {
        "bucket": cfg.labels.cohort_bucket_s,
        "horizon": cfg.labels.cohort_horizon_s,
        "maturity": cfg.labels.maturity_s,
        "false_block": cfg.costs.false_block_usd,
    }
    cur = conn.execute(SNAPSHOT_SQL, params)
    conn.commit()
    return cur.rowcount
