-- Phase 5: degraded reasons, shadow (challenger) decisions, replay backtests.
ALTER TABLE decisions ADD COLUMN IF NOT EXISTS degraded_reason text;

-- The challenger scores the same txns in its own consumer group; logged, never acted on.
CREATE TABLE IF NOT EXISTS shadow_decisions (LIKE decisions INCLUDING DEFAULTS);
ALTER TABLE shadow_decisions DROP CONSTRAINT IF EXISTS shadow_decisions_pkey;
ALTER TABLE shadow_decisions ADD PRIMARY KEY (txn_id, model_version);
CREATE INDEX IF NOT EXISTS shadow_decisions_decided_ts ON shadow_decisions (decided_ts);

-- `make replay`: re-score past txns with a chosen model on point-in-time features.
CREATE TABLE IF NOT EXISTS backtest_runs (
    run_id         text PRIMARY KEY,
    model_version  text NOT NULL,
    from_ts        timestamptz NOT NULL,
    to_ts          timestamptz NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    rows           integer,
    summary        jsonb
);
CREATE TABLE IF NOT EXISTS backtest (
    run_id         text NOT NULL REFERENCES backtest_runs ON DELETE CASCADE,
    txn_id         text NOT NULL,
    event_ts       timestamptz NOT NULL,
    amount         numeric(12, 2) NOT NULL,
    score          real NOT NULL,
    decision       text NOT NULL,
    PRIMARY KEY (run_id, txn_id)
);

-- Promotion decisions made by the retrainer (champion vs challenger on labelled txns).
CREATE TABLE IF NOT EXISTS model_events (
    at             timestamptz NOT NULL DEFAULT now(),
    event          text NOT NULL,      -- drift | retrain_started | challenger | promoted | rejected
    model_version  text,
    detail         jsonb NOT NULL DEFAULT '{}'
);
