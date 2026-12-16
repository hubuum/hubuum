SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE tasks ADD COLUMN acknowledged_at TIMESTAMP;
ALTER TABLE tasks
    ADD CONSTRAINT tasks_acknowledged_terminal CHECK (
        acknowledged_at IS NULL OR (
            isfinite(acknowledged_at) AND finished_at IS NOT NULL
            AND status IN ('succeeded', 'failed', 'partially_succeeded', 'cancelled')
        )
    ) NOT VALID;
ALTER TABLE tasks VALIDATE CONSTRAINT tasks_acknowledged_terminal;

-- A review is independent of the task lifecycle. Keep even updated_at intact
-- on a review-only write, while preserving the trigger for other changes.
CREATE OR REPLACE FUNCTION update_task_modified_column()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.acknowledged_at IS DISTINCT FROM OLD.acknowledged_at THEN
        NEW.updated_at = OLD.updated_at;
    ELSE
        NEW.updated_at = clock_timestamp() AT TIME ZONE 'UTC';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
