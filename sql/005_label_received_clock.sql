-- received_ts = when the row was written. now() is the transaction's start time, so a row
-- written late in a long transaction looked received before its label time (results/phase5.md).
ALTER TABLE labels ALTER COLUMN received_ts SET DEFAULT clock_timestamp();
