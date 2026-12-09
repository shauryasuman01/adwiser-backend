BEGIN;

DROP TABLE schedule_version;

DELETE FROM sync_checkpoint
WHERE stream = 'schedule_snapshot';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM sync_checkpoint) THEN
        DROP TABLE sync_checkpoint;
    END IF;
END;
$$;

COMMIT;
