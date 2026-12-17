-- Phase 1: schema bootstrap. Decision log and label tables arrive in Phases 3–4.
CREATE TABLE IF NOT EXISTS service_heartbeat (
    service     text PRIMARY KEY,
    last_seen   timestamptz NOT NULL DEFAULT now()
);
