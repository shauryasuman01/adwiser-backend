BEGIN;

CREATE TABLE sync_checkpoint (
    stream TEXT PRIMARY KEY,
    covered_until TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMIT;
