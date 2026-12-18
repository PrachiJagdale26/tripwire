-- Phase 3: decision log. One row per scored txn (at-least-once input; txn_id dedupes).
CREATE TABLE IF NOT EXISTS decisions (
    txn_id            text PRIMARY KEY,
    card_id           text NOT NULL,
    device_id         text NOT NULL,
    merchant_id       text NOT NULL,
    amount            numeric(12, 2) NOT NULL,
    score             real NOT NULL,
    decision          text NOT NULL CHECK (decision IN ('ALLOW', 'REVIEW', 'BLOCK')),
    model_version     text NOT NULL,
    review_threshold  real NOT NULL,
    block_threshold   real NOT NULL,
    reasons           jsonb NOT NULL,
    degraded          boolean NOT NULL DEFAULT false,
    event_ts          timestamptz NOT NULL,   -- txn time (simulator)
    consumed_ts       timestamptz NOT NULL,   -- scorer read it from Kafka
    decided_ts        timestamptz NOT NULL,   -- decision produced
    logged_ts         timestamptz NOT NULL DEFAULT now(),
    latency_ms        real NOT NULL           -- consumed -> decided
);
CREATE INDEX IF NOT EXISTS decisions_decided_ts ON decisions (decided_ts);
CREATE INDEX IF NOT EXISTS decisions_model_decision ON decisions (model_version, decision);
