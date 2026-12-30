-- Only in the driver's disposable, single-login database. Each mark commits
-- with the transaction it describes. Unlogged rows survive physical cleanup
-- of the task and contain no payloads, credentials, keys or principal IDs.
BEGIN;
CREATE SCHEMA task_probe;
CREATE UNLOGGED TABLE task_probe.marks (
    phase text NOT NULL,
    task integer,
    started timestamptz,
    ended timestamptz,
    capacity_wait_us bigint,
    kind text
);

CREATE FUNCTION task_probe.transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO task_probe.marks VALUES ('prepared', NEW.id, transaction_timestamp(), NULL, NULL, NEW.kind);
    ELSIF TG_OP = 'DELETE' THEN
        INSERT INTO task_probe.marks VALUES ('purged', OLD.id, OLD.detail_expires_at AT TIME ZONE 'UTC');
    ELSIF OLD.receipt_checkpoint IS NULL AND NEW.receipt_checkpoint IS NOT NULL THEN
        INSERT INTO task_probe.marks VALUES ('ready', NEW.id, transaction_timestamp());
    ELSIF OLD.lease_token IS NULL AND NEW.lease_token IS NOT NULL THEN
        INSERT INTO task_probe.marks VALUES ('lease', NEW.id, NULL, clock_timestamp());
    ELSIF OLD.finished_at IS NULL AND NEW.finished_at IS NOT NULL THEN
        INSERT INTO task_probe.marks VALUES (NEW.status, NEW.id, NULL, clock_timestamp());
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER observe_transition AFTER INSERT OR UPDATE OF receipt_checkpoint, lease_token, finished_at OR DELETE
    ON public.tasks FOR EACH ROW EXECUTE FUNCTION task_probe.transition();

CREATE FUNCTION task_probe.retired() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO task_probe.marks VALUES ('retired', NULL, OLD.expires_at);
    RETURN NULL;
END $$;
CREATE TRIGGER observe_retirement AFTER DELETE ON hubuum_control.task_receipts
    FOR EACH ROW EXECUTE FUNCTION task_probe.retired();

-- Keep the exact production function bodies and locks. Time the call, then
-- write one mark. A claim's lock, selection and execution fence share an xid.
ALTER FUNCTION public.hubuum_task_retention_lock() SET SCHEMA task_probe;
CREATE FUNCTION public.hubuum_task_retention_lock() RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE t timestamptz := clock_timestamp(); result jsonb;
BEGIN
    result := task_probe.hubuum_task_retention_lock();
    INSERT INTO task_probe.marks VALUES ('lock', NULL, t, clock_timestamp());
    RETURN result;
END $$;

ALTER FUNCTION public.hubuum_task_admission_lock() SET SCHEMA task_probe;
CREATE FUNCTION public.hubuum_task_admission_lock() RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE t timestamptz := clock_timestamp(); result jsonb;
BEGIN
    result := task_probe.hubuum_task_admission_lock();
    INSERT INTO task_probe.marks VALUES ('activation_lock', NULL, t, clock_timestamp());
    RETURN result;
END $$;

ALTER FUNCTION public.hubuum_schedule_task(uuid, text[], bigint) SET SCHEMA task_probe;
CREATE FUNCTION public.hubuum_schedule_task(worker uuid, supported text[], lease_ms bigint)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE t timestamptz := clock_timestamp(); chosen integer; finished timestamptz;
BEGIN
    chosen := task_probe.hubuum_schedule_task(worker, supported, lease_ms);
    finished := clock_timestamp();
    INSERT INTO task_probe.marks VALUES ('selection', chosen, t, finished,
        (SELECT last_lock_wait_us FROM hubuum_control.task_workers WHERE worker_identity = worker));
    RETURN chosen;
END $$;

ALTER FUNCTION public.hubuum_record_task_execution_claim(integer, uuid) SET SCHEMA task_probe;
CREATE FUNCTION public.hubuum_record_task_execution_claim(task integer, token uuid)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE t timestamptz := clock_timestamp(); result jsonb;
BEGIN
    result := task_probe.hubuum_record_task_execution_claim(task, token);
    INSERT INTO task_probe.marks VALUES ('fence', task, t, clock_timestamp());
    RETURN result;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_retention_lock(),
    public.hubuum_task_admission_lock(),
    public.hubuum_schedule_task(uuid, text[], bigint),
    public.hubuum_record_task_execution_claim(integer, uuid) FROM PUBLIC;

CREATE VIEW task_probe.timeline AS
    SELECT phase, task, kind, xmin::text AS xid,
        (extract(epoch FROM started) * 1000000)::bigint AS start_us,
        (extract(epoch FROM ended) * 1000000)::bigint AS end_us,
        (extract(epoch FROM pg_xact_commit_timestamp(xmin)) * 1000000)::bigint AS commit_us,
        capacity_wait_us
    FROM task_probe.marks;
COMMIT;
