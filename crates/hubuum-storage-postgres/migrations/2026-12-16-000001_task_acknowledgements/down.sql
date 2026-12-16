CREATE OR REPLACE FUNCTION update_task_modified_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = clock_timestamp() AT TIME ZONE 'UTC';
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

ALTER TABLE tasks DROP COLUMN acknowledged_at;
