-- Phase 4: labels, ground truth (evaluation only) and cohort metric snapshots.

-- Every label from every source; a txn can have one per source.
CREATE TABLE IF NOT EXISTS labels (
    txn_id       text NOT NULL,
    source       text NOT NULL CHECK (source IN ('chargeback', 'analyst')),
    is_fraud     boolean NOT NULL,
    reason       text,                    -- chargeback reason / analyst note
    txn_ts       timestamptz NOT NULL,
    label_ts     timestamptz NOT NULL,    -- when the label became known
    received_ts  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (txn_id, source)
);
CREATE INDEX IF NOT EXISTS labels_label_ts ON labels (label_ts);

-- One label per txn: any fraud label wins (a chargeback outranks an analyst "legit").
CREATE OR REPLACE VIEW resolved_labels AS
SELECT txn_id, bool_or(is_fraud) AS is_fraud, min(label_ts) AS first_label_ts,
       array_agg(source ORDER BY source) AS sources
FROM labels GROUP BY txn_id;

-- Simulator ground truth, copied from the `attacks` topic. Dashboards and evaluation
-- read it; no model, feature or label path does.
CREATE TABLE IF NOT EXISTS ground_truth (
    txn_id       text PRIMARY KEY,
    campaign_id  text NOT NULL,
    attack_type  text NOT NULL,
    event_ts     timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS ground_truth_event_ts ON ground_truth (event_ts);

-- Snapshots of each prediction-time cohort, re-measured as labels arrive.
CREATE TABLE IF NOT EXISTS cohort_metrics (
    cohort_start          timestamptz NOT NULL,
    measured_at           timestamptz NOT NULL,
    age_s                 real NOT NULL,
    txns                  integer NOT NULL,
    flagged               integer NOT NULL,   -- REVIEW + BLOCK
    blocked               integer NOT NULL,
    flagged_pending_pct   real,               -- flagged with no label, still inside maturity
    labelled_fraud        integer NOT NULL,   -- any txn in the cohort
    precision_flagged     real,               -- among flagged with a final status
    recall_labelled       real,               -- flagged share of fraud-labelled txns
    true_attacks          integer NOT NULL,   -- ground truth
    true_recall           real,
    true_precision        real,
    prevented_usd         real NOT NULL,      -- blocked, ground-truth fraud, amount
    false_block_cost_usd  real NOT NULL,      -- blocked, ground-truth normal, x false_block_usd
    PRIMARY KEY (cohort_start, measured_at)
);
