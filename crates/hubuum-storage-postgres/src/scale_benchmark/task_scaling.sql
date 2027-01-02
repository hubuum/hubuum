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
    kind text,
    task_entries bigint,
    task_blocks bigint,
    worker_identity uuid,
    initial_capacity_start_us bigint,
    initial_capacity_end_us bigint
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

-- Keep the transaction start in 'prepared' for the producer clock. The
-- statement trigger also covers capacity accounting in AFTER ROW triggers.
CREATE FUNCTION task_probe.task_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO task_probe.marks (phase, started, ended)
    VALUES ('task_insert', statement_timestamp(), clock_timestamp());
    RETURN NULL;
END $$;
CREATE TRIGGER observe_task_insert AFTER INSERT ON public.tasks
    FOR EACH STATEMENT EXECUTE FUNCTION task_probe.task_insert();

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

-- The same probe also runs against images predating these lock modes.
-- Settlements serialize with other writers, but ordinary claims can overlap.
DO $probe$
DECLARE lock_name text; phase_name text;
BEGIN
    FOR lock_name, phase_name IN VALUES
        ('hubuum_task_claim_lock', 'claim_lock'),
        ('hubuum_task_settlement_lock', 'lock')
    LOOP
        IF to_regprocedure(format('public.%I()', lock_name)) IS NULL THEN CONTINUE; END IF;
        EXECUTE format('ALTER FUNCTION public.%I() SET SCHEMA task_probe', lock_name);
        EXECUTE format($wrapper$
            CREATE FUNCTION public.%1$I() RETURNS jsonb LANGUAGE plpgsql AS $body$
            DECLARE t timestamptz := clock_timestamp(); result jsonb;
            BEGIN
                result := task_probe.%1$I();
                INSERT INTO task_probe.marks VALUES (%2$L, NULL, t, clock_timestamp());
                RETURN result;
            END $body$
        $wrapper$, lock_name, phase_name);
        EXECUTE format('REVOKE ALL ON FUNCTION public.%I() FROM PUBLIC', lock_name);
    END LOOP;
END $probe$;

-- Use the same transaction-local work counters as the scheduler benchmark.
-- Include both the idle check and the queue-head search. Blocks include hits.
CREATE VIEW task_probe.scheduler_work AS
    SELECT sum(pg_stat_get_xact_tuples_returned(relation))::bigint AS entries,
           sum(pg_stat_get_xact_blocks_fetched(relation))::bigint AS blocks
    FROM (
        SELECT 'public.tasks'::regclass::oid AS relation
        UNION ALL SELECT indexrelid FROM pg_index WHERE indrelid='public.tasks'::regclass
    ) inputs;

-- The scheduler takes capacity again. Its own wait counter misses contention
-- on the first call. Remember that call only in this transaction, without
-- inserting a second mark under the lock. A reused connection can see ''.
ALTER FUNCTION public.hubuum_task_capacity_lock() SET SCHEMA task_probe;
CREATE FUNCTION public.hubuum_task_capacity_lock() RETURNS void LANGUAGE plpgsql AS $$
DECLARE started timestamptz; finished timestamptz;
BEGIN
    IF nullif(current_setting('task_probe.first_capacity', true), '') IS NOT NULL THEN
        PERFORM task_probe.hubuum_task_capacity_lock();
        RETURN;
    END IF;
    started := clock_timestamp();
    PERFORM task_probe.hubuum_task_capacity_lock();
    finished := clock_timestamp();
    PERFORM set_config('task_probe.first_capacity', ARRAY[
        (extract(epoch FROM started) * 1000000)::bigint,
        (extract(epoch FROM finished) * 1000000)::bigint
    ]::text, true);
END $$;

ALTER FUNCTION public.hubuum_schedule_task(uuid, text[], bigint) SET SCHEMA task_probe;
CREATE FUNCTION public.hubuum_schedule_task(worker uuid, supported text[], lease_ms bigint)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE t timestamptz; chosen integer; finished timestamptz; initial task_probe.scheduler_work;
    -- Sample before entering the scheduler so a nested call cannot fill a missing first call.
    capacity bigint[] := nullif(current_setting('task_probe.first_capacity', true), '')::bigint[];
BEGIN
    SELECT * INTO STRICT initial FROM task_probe.scheduler_work;
    t := clock_timestamp();
    chosen := task_probe.hubuum_schedule_task(worker, supported, lease_ms);
    finished := clock_timestamp();
    INSERT INTO task_probe.marks (phase, task, started, ended, capacity_wait_us,
        task_entries, task_blocks, worker_identity, initial_capacity_start_us, initial_capacity_end_us)
    SELECT 'selection', chosen, t, finished,
        (SELECT last_lock_wait_us FROM hubuum_control.task_workers WHERE worker_identity = worker),
        entries-initial.entries, blocks-initial.blocks, worker, capacity[1], capacity[2]
        FROM task_probe.scheduler_work;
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
    public.hubuum_task_capacity_lock(),
    public.hubuum_schedule_task(uuid, text[], bigint),
    public.hubuum_record_task_execution_claim(integer, uuid) FROM PUBLIC;

CREATE VIEW task_probe.timeline AS
    SELECT phase, task, kind, xmin::text AS xid,
        (extract(epoch FROM started) * 1000000)::bigint AS start_us,
        (extract(epoch FROM ended) * 1000000)::bigint AS end_us,
        (extract(epoch FROM pg_xact_commit_timestamp(xmin)) * 1000000)::bigint AS commit_us,
        capacity_wait_us, initial_capacity_start_us, initial_capacity_end_us, task_entries, task_blocks,
        -- Name slots only within this capture. Keep the actual worker IDs in the probe.
        CASE WHEN worker_identity IS NOT NULL THEN
            dense_rank() OVER (ORDER BY worker_identity NULLS LAST)
        END AS worker_slot
    FROM task_probe.marks;
COMMIT;
