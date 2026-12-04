SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- Physical obligations survive withdrawal and expiry of their last consumer.
ALTER TABLE hubuum_control.history_archive_captures
    ADD COLUMN retrieval_withdrawn boolean NOT NULL DEFAULT false;
CREATE TABLE hubuum_control.archive_retrieval_attempts (
    id uuid PRIMARY KEY,
    physical_identity bytea NOT NULL UNIQUE CHECK (octet_length(physical_identity) = 32),
    location jsonb NOT NULL CHECK (jsonb_typeof(location) = 'object'),
    ordinal integer NOT NULL CHECK (ordinal BETWEEN 0 AND 65535),
    block_bytes integer NOT NULL CHECK (block_bytes BETWEEN 1 AND 1048576),
    ticket bytea NOT NULL CHECK (octet_length(ticket) BETWEEN 1 AND 8192),
    incarnation uuid NOT NULL,
    deletion_revision bigint NOT NULL CHECK (deletion_revision >= 0),
    admitted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    due_at timestamptz DEFAULT clock_timestamp(),
    poll_count integer NOT NULL DEFAULT 0 CHECK (poll_count BETWEEN 0 AND 672),
    poll_worker uuid, poll_token uuid, poll_until timestamptz,
    observation text CHECK (observation IN ('archived','restoring','direct','temporary','missing','corrupt','unavailable')),
    observed_at timestamptz, readable_until timestamptz,
    CHECK ((poll_token IS NULL) = (poll_worker IS NULL) AND (poll_token IS NULL) = (poll_until IS NULL)),
    CHECK ((observation IS NULL) = (observed_at IS NULL)),
    CHECK ((observation IS NOT DISTINCT FROM 'temporary') = (readable_until IS NOT NULL))
);
CREATE INDEX archive_retrieval_due ON hubuum_control.archive_retrieval_attempts(incarnation,deletion_revision,due_at,id)
    WHERE due_at IS NOT NULL AND poll_count < 672; -- hubuum-compat: bounded-transactional-index
CREATE TABLE hubuum_control.archive_retrieval_consumers (
    capture_id uuid NOT NULL,
    ordinal integer NOT NULL,
    principal uuid NOT NULL,
    attempt_id uuid NOT NULL REFERENCES hubuum_control.archive_retrieval_attempts(id),
    PRIMARY KEY (capture_id, ordinal)
);
CREATE INDEX archive_retrieval_attempt_consumers ON hubuum_control.archive_retrieval_consumers(attempt_id); -- hubuum-compat: bounded-transactional-index
CREATE TABLE hubuum_control.archive_retrieval_capacity (
    id integer PRIMARY KEY CHECK (id = 1),
    attempts integer NOT NULL CHECK (attempts BETWEEN 0 AND 1024),
    consumers integer NOT NULL CHECK (consumers BETWEEN 0 AND 65536),
    reserved_bytes bigint NOT NULL CHECK (reserved_bytes BETWEEN 0 AND 1073741824)
);
INSERT INTO hubuum_control.archive_retrieval_capacity VALUES (1,0,0,0);
REVOKE ALL ON hubuum_control.archive_retrieval_attempts, hubuum_control.archive_retrieval_consumers,
    hubuum_control.archive_retrieval_capacity FROM PUBLIC;

CREATE FUNCTION hubuum_control.detach_archive_retrieval_consumers() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $detach$
DECLARE detached integer;
BEGIN
    DELETE FROM hubuum_control.archive_retrieval_consumers WHERE capture_id=OLD.id;
    GET DIAGNOSTICS detached = ROW_COUNT;
    IF detached > 0 THEN
        UPDATE hubuum_control.archive_retrieval_capacity SET consumers=consumers-detached WHERE id=1;
    END IF;
    RETURN NULL;
END $detach$;
REVOKE ALL ON FUNCTION hubuum_control.detach_archive_retrieval_consumers() FROM PUBLIC;
CREATE TRIGGER detach_withdrawn_archive_retrieval AFTER UPDATE OF retrieval_withdrawn
    ON hubuum_control.history_archive_captures FOR EACH ROW
    WHEN (NEW.retrieval_withdrawn AND NOT OLD.retrieval_withdrawn)
    EXECUTE FUNCTION hubuum_control.detach_archive_retrieval_consumers();
CREATE TRIGGER detach_reclaimed_archive_retrieval AFTER DELETE
    ON hubuum_control.history_archive_captures FOR EACH ROW WHEN (NOT OLD.retrieval_withdrawn)
    EXECUTE FUNCTION hubuum_control.detach_archive_retrieval_consumers();

-- Task control, timeouts and account deactivation all withdraw the exact consumer.
CREATE FUNCTION hubuum_control.withdraw_cancelled_archive_task() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $cancel$
BEGIN
    UPDATE hubuum_control.history_archive_captures c SET retrieval_withdrawn=true
        WHERE c.id=(NEW.logical_identity #>> '{subject,identity,identity}')::uuid
          AND (c.material->>'task_id')::integer=NEW.id AND NOT c.retrieval_withdrawn;
    RETURN NULL;
END $cancel$;
REVOKE ALL ON FUNCTION hubuum_control.withdraw_cancelled_archive_task() FROM PUBLIC;
CREATE TRIGGER withdraw_cancelled_archive_task AFTER UPDATE OF cancel_requested_at,status ON public.tasks
    FOR EACH ROW WHEN (NEW.kind='archive_query' AND
        ((OLD.cancel_requested_at IS NULL AND NEW.cancel_requested_at IS NOT NULL) OR
         (OLD.status IS DISTINCT FROM NEW.status AND NEW.status='cancelled')))
    EXECUTE FUNCTION hubuum_control.withdraw_cancelled_archive_task();

-- Both attachment and withdrawal use the capture's original execution authority.
CREATE FUNCTION hubuum_control.archive_retrieval_owned_capture(
    capture uuid, actor uuid, parent uuid, parent_token uuid, child uuid, child_token uuid,
    runtime uuid, runtime_token uuid) RETURNS jsonb
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $owned$
DECLARE original jsonb; image uuid; deletion bigint;
BEGIN
    IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN RETURN NULL; END IF;
    SELECT c.material INTO original FROM hubuum_control.history_archive_captures c WHERE c.id=capture AND c.principal=actor;
    IF NOT FOUND OR (original->>'runtime')::uuid IS DISTINCT FROM runtime
        OR (original #>> '{execution,parent}')::uuid IS DISTINCT FROM parent
        OR (original #>> '{execution,child}')::uuid IS DISTINCT FROM child THEN RETURN NULL; END IF;
    image := (original #>> '{fence,incarnation}')::uuid;
    deletion := (original #>> '{fence,revision}')::bigint;
    IF public.hubuum_archive_history_entry(runtime,runtime_token,image,deletion) IS NOT TRUE THEN RETURN NULL; END IF;
    IF public.hubuum_history_producer_execution(parent,child,child_token) IS NOT TRUE THEN RETURN NULL; END IF;
    IF public.hubuum_history_publication_execution(parent,parent_token,image,deletion,
            (original #>> '{execution,history,authority_revision}')::bigint,
            (original #>> '{execution,generation}')::bigint,'archive_read') IS NOT TRUE THEN RETURN NULL; END IF;
    RETURN original;
END $owned$;
REVOKE ALL ON FUNCTION hubuum_control.archive_retrieval_owned_capture(uuid,uuid,uuid,uuid,uuid,uuid,uuid,uuid) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_withdraw_retrieval(
    capture uuid, actor uuid, parent uuid, parent_token uuid, child uuid, child_token uuid,
    runtime uuid, runtime_token uuid) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $withdraw$
DECLARE original jsonb; withdrawn boolean;
BEGIN
    original := hubuum_control.archive_retrieval_owned_capture(capture,actor,parent,parent_token,child,child_token,runtime,runtime_token);
    IF original IS NULL THEN RETURN false; END IF;
    SELECT c.retrieval_withdrawn INTO withdrawn FROM hubuum_control.history_archive_captures c
        WHERE c.id=capture AND c.principal=actor AND c.material-'reserved_read_bytes'=original-'reserved_read_bytes' FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    IF NOT withdrawn THEN
        UPDATE hubuum_control.history_archive_captures SET retrieval_withdrawn=true WHERE id=capture;
    END IF;
    RETURN true;
END $withdraw$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_withdraw_retrieval(uuid,uuid,uuid,uuid,uuid,uuid,uuid,uuid) FROM PUBLIC;

-- No result means that the original capture or binding changed. A row with
-- a null attempt is a bounded capacity rejection. The new flag grants dispatch
-- to the first committed caller only. A retry must observe the stored intent.
CREATE FUNCTION public.hubuum_history_archive_reserve_retrieval(
    capture uuid, actor uuid, location jsonb, slot integer, physical bytea, size_bytes integer, ticket bytea,
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid)
RETURNS TABLE(attempt_id uuid, created boolean)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reserve$
DECLARE
    original jsonb; image uuid; deletion bigint; subject uuid; cutoff timestamptz;
    existing hubuum_control.archive_retrieval_attempts%ROWTYPE;
    consumer hubuum_control.archive_retrieval_consumers%ROWTYPE;
    capacity hubuum_control.archive_retrieval_capacity%ROWTYPE;
BEGIN
    IF octet_length(physical) <> 32 OR physical = decode(repeat('00',32),'hex')
        OR slot NOT BETWEEN 0 AND 65535 OR size_bytes NOT BETWEEN 1 AND 1048576
        OR octet_length(ticket) NOT BETWEEN 1 AND 8192 THEN RETURN; END IF;
    original := hubuum_control.archive_retrieval_owned_capture(capture,actor,parent,parent_token,child,child_token,runtime,runtime_token);
    IF original IS NULL OR original #> '{archive,location}' IS DISTINCT FROM location
        OR original->>'coverage' IS DISTINCT FROM 'complete' THEN RETURN; END IF;
    image := (original #>> '{fence,incarnation}')::uuid;
    deletion := (original #>> '{fence,revision}')::bigint;
    subject := (original #>> '{selection,resource}')::uuid;
    cutoff := LEAST((original->>'available_until')::timestamptz,
                    (original #>> '{execution,deadline}')::timestamptz);
    IF public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN; END IF;

    PERFORM 1 FROM hubuum_control.history_archive_captures c WHERE c.id=capture AND c.principal=actor
        AND NOT c.retrieval_withdrawn AND c.material-'reserved_read_bytes'=original-'reserved_read_bytes' FOR SHARE;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT * INTO STRICT capacity FROM hubuum_control.archive_retrieval_capacity WHERE id=1 FOR UPDATE;
    IF cutoff IS NULL OR cutoff <= clock_timestamp() THEN RETURN; END IF;
    SELECT a.* INTO existing FROM hubuum_control.archive_retrieval_attempts a WHERE a.physical_identity=physical;
    IF existing.id IS NOT NULL AND (existing.location <> location OR existing.ordinal <> slot
        OR existing.ticket <> ticket OR existing.block_bytes <> size_bytes
        OR existing.incarnation <> image OR existing.deletion_revision <> deletion) THEN RETURN; END IF;

    SELECT c.* INTO consumer FROM hubuum_control.archive_retrieval_consumers c
        WHERE c.capture_id=capture AND c.ordinal=slot;
    IF FOUND THEN
        IF consumer.principal=actor AND consumer.attempt_id=existing.id THEN
            RETURN QUERY SELECT existing.id,false;
        END IF;
        RETURN;
    END IF;
    IF capacity.consumers >= 65536 OR (existing.id IS NULL AND
        (capacity.attempts >= 1024 OR capacity.reserved_bytes + size_bytes > 1073741824)) THEN
        RETURN QUERY SELECT NULL::uuid,false;
        RETURN;
    END IF;

    created := existing.id IS NULL;
    IF created THEN
        attempt_id := gen_random_uuid();
        INSERT INTO hubuum_control.archive_retrieval_attempts
            (id,physical_identity,location,ordinal,block_bytes,ticket,incarnation,deletion_revision)
            VALUES(attempt_id,physical,location,slot,size_bytes,ticket,image,deletion);
    ELSE
        attempt_id := existing.id;
    END IF;
    INSERT INTO hubuum_control.archive_retrieval_consumers VALUES(capture,slot,actor,attempt_id);
    UPDATE hubuum_control.archive_retrieval_capacity SET consumers=consumers+1,
        attempts=attempts+created::integer,
        reserved_bytes=reserved_bytes+CASE WHEN created THEN size_bytes ELSE 0 END WHERE id=1;
    RETURN NEXT;
END $reserve$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reserve_retrieval(uuid,uuid,jsonb,integer,bytea,integer,bytea,uuid,uuid,uuid,uuid,uuid,uuid) FROM PUBLIC;

-- A replacement API/worker process registers its own archive execution. No
-- consumer session or expired original producer can lend it authority.
CREATE FUNCTION hubuum_control.archive_retrieval_poll_worker(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $worker$
BEGIN
    IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN RETURN false; END IF;
    IF public.hubuum_archive_history_entry(runtime,runtime_token,image,deletion) IS NOT TRUE THEN RETURN false; END IF;
    IF public.hubuum_history_producer_execution(parent,child,child_token) IS NOT TRUE THEN RETURN false; END IF;
    IF public.hubuum_history_publication_execution(parent,parent_token,image,deletion,history,generation,'archive_read') IS NOT TRUE THEN RETURN false; END IF;
    RETURN EXISTS (SELECT 1 FROM hubuum_control.history_publication_owners p WHERE p.id=parent AND p.runtime_id=runtime);
END $worker$;
REVOKE ALL ON FUNCTION hubuum_control.archive_retrieval_poll_worker(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint) FROM PUBLIC;

-- A rejected archive task rolls back its queue row and source pin together.
-- Commit the same bounded expiry cleanup separately so the next caller can progress.
CREATE FUNCTION public.hubuum_history_archive_reclaim_expired_captures(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz)
RETURNS void LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reclaim$
BEGIN
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive execution unavailable' USING ERRCODE='55000';
    END IF;
    PERFORM 1 FROM hubuum_control.history_archive_capture_capacity WHERE id=1 FOR UPDATE;
    IF deadline <= clock_timestamp() THEN RAISE EXCEPTION 'Archive execution expired' USING ERRCODE='55000'; END IF;
    WITH expired AS (
        SELECT id FROM hubuum_control.history_archive_captures
        WHERE expires_at <= clock_timestamp() AND NOT publication_claimed ORDER BY expires_at,id LIMIT 16 FOR UPDATE
    ), removed AS (
        DELETE FROM hubuum_control.history_archive_captures c USING expired WHERE c.id=expired.id RETURNING c.bytes
    )
    UPDATE hubuum_control.history_archive_capture_capacity
        SET captures=captures-(SELECT count(*)::integer FROM removed),
            bytes=bytes-(SELECT COALESCE(sum(bytes),0) FROM removed) WHERE id=1;
END $reclaim$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reclaim_expired_captures(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_claim_retrieval_poll(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz)
RETURNS TABLE(attempt_id uuid, lease_token uuid, location jsonb, ordinal integer,
              physical_identity bytea, block_bytes integer, ticket bytea)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $claim$
DECLARE selected uuid; observed timestamptz;
BEGIN
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive observation worker unavailable' USING ERRCODE='55000';
    END IF;
    observed := clock_timestamp();
    IF deadline <= observed THEN RAISE EXCEPTION 'Archive observation worker expired' USING ERRCODE='55000'; END IF;
    SELECT a.id INTO selected FROM hubuum_control.archive_retrieval_attempts a
        WHERE a.incarnation=image AND a.deletion_revision=deletion AND a.due_at <= observed AND a.poll_count < 672
            AND (a.poll_until IS NULL OR a.poll_until <= observed)
        ORDER BY a.due_at,a.id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF FOUND THEN
        RETURN QUERY UPDATE hubuum_control.archive_retrieval_attempts a SET
            poll_worker=child,poll_token=gen_random_uuid(),poll_until=observed+interval '2 minutes',poll_count=poll_count+1
            WHERE a.id=selected RETURNING a.id,a.poll_token,a.location,a.ordinal,a.physical_identity,a.block_bytes,a.ticket;
    END IF;
END $claim$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_claim_retrieval_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_record_retrieval_observation(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz,
    attempt uuid, token uuid, physical bytea, reference jsonb, slot integer, size_bytes integer, expected_ticket bytea,
    outcome text, temporary_until timestamptz) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $record$
DECLARE recorded timestamptz;
BEGIN
    IF outcome IS NULL OR outcome NOT IN ('archived','restoring','direct','temporary','missing','corrupt','unavailable')
        OR (outcome='temporary') <> (temporary_until IS NOT NULL)
        OR (temporary_until IS NOT NULL AND NOT isfinite(temporary_until)) OR deadline IS NULL THEN RETURN false; END IF;
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN RETURN false; END IF;
    PERFORM 1 FROM hubuum_control.archive_retrieval_attempts a WHERE a.id=attempt AND a.poll_token=token AND a.poll_worker=child
        AND a.incarnation=image AND a.deletion_revision=deletion AND a.physical_identity=physical AND a.location=reference
        AND a.ordinal=slot AND a.block_bytes=size_bytes AND a.ticket=expected_ticket FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    recorded := clock_timestamp();
    UPDATE hubuum_control.archive_retrieval_attempts SET observation=outcome,observed_at=recorded,
        readable_until=temporary_until,poll_worker=NULL,poll_token=NULL,poll_until=NULL,
        due_at=CASE WHEN outcome IN ('direct','missing','corrupt') OR poll_count>=672 THEN NULL
                    WHEN temporary_until>recorded THEN temporary_until ELSE recorded+interval '15 minutes' END
        WHERE id=attempt AND poll_until>recorded AND deadline>recorded;
    RETURN FOUND;
END $record$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_record_retrieval_observation(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,bytea,jsonb,integer,integer,bytea,text,timestamptz) FROM PUBLIC;

-- Reopen an existing attachment with a fresh registered reader. Never replace
-- the original producer or its cumulative read reservation.
CREATE FUNCTION public.hubuum_history_archive_resume_retrieval(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz,
    capture uuid, actor uuid, access_mode text)
RETURNS TABLE(material jsonb, observations jsonb, observed_at timestamptz, budget_limited boolean, withdrawn boolean, task_collection integer)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $resume$
DECLARE original jsonb; cutoff timestamptz; can_read boolean; bindings_match boolean; consumed bigint; checked_at timestamptz;
    task_number integer; task_resource text;
BEGIN
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive reader is unavailable' USING ERRCODE='55000';
    END IF;
    IF access_mode NOT IN ('inspect','reserve_read','withdraw') THEN
        RAISE EXCEPTION 'Invalid archive retrieval access mode' USING ERRCODE='22023';
    END IF;
    -- Pin the task row before its capture, using the existing stable-identity index.
    SELECT t.id,(t.discovery_metadata #>> '{data,target,collection_id}')::integer,
        t.logical_identity #>> '{references,/discovery_metadata/data/target/collection_id,reference,identity}'
        INTO task_number,task_collection,task_resource
        FROM public.tasks t WHERE t.logical_identity #>> '{subject,identity,identity}'=capture::text
          AND t.kind='archive_query' AND t.discovery_metadata #>> '{data,target,type}'='collection'
          AND t.logical_identity #>> '{references,/submitted_by,reference,identity}'=actor::text
          AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL AND t.status NOT IN ('failed','cancelled')
          AND public.hubuum_task_admission_allowed(t.id) AND public.hubuum_task_outputs_visible(t.id)
        FOR SHARE OF t;
    SELECT c.material,c.expires_at,c.retrieval_withdrawn INTO original,cutoff,withdrawn
        FROM hubuum_control.history_archive_captures c
        WHERE c.id=capture AND c.principal=actor AND
          (CASE WHEN c.material ? 'task_id' THEN (c.material->>'task_id')::integer=task_number
              AND c.material #>> '{selection,resource}'=task_resource AND task_collection IS NOT NULL
           ELSE task_number IS NULL AND (c.retrieval_withdrawn OR EXISTS (
              SELECT 1 FROM hubuum_control.archive_retrieval_consumers sub WHERE sub.capture_id=c.id)) END)
        FOR UPDATE OF c;
    IF NOT FOUND THEN RETURN; END IF;
    checked_at := clock_timestamp();
    IF deadline <= checked_at OR (original #>> '{fence,incarnation}')::uuid IS DISTINCT FROM image
        OR (original #>> '{fence,revision}')::bigint IS DISTINCT FROM deletion
        OR (original #>> '{execution,history,authority_revision}')::bigint IS DISTINCT FROM history
        OR (original #>> '{execution,generation}')::bigint IS DISTINCT FROM generation
        OR public.hubuum_history_archive_resource_available((original #>> '{selection,resource}')::uuid) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive source unavailable' USING ERRCODE='55000';
    END IF;
    observed_at := checked_at;
    material := original;
    budget_limited := false;
    IF withdrawn THEN
        observations := '[]'::jsonb;
        RETURN NEXT;
        RETURN;
    END IF;
    -- At most two groups per observation kind, regardless of block count.
    SELECT jsonb_agg(jsonb_build_object('kind',g.kind,'until',g.until,'exhausted',g.exhausted)),
        bool_and(CASE g.kind WHEN 'direct' THEN true WHEN 'temporary' THEN g.until>checked_at ELSE false END),
        bool_and(g.bindings_match) INTO observations,can_read,bindings_match FROM (
            SELECT a.observation AS kind,min(a.readable_until) AS until,
                bool_and(a.incarnation=image AND a.deletion_revision=deletion AND a.ordinal=c.ordinal
                    AND a.location=(original #> '{archive,location}') AND c.principal=actor) AS bindings_match,
                (a.poll_count>=672 AND (a.poll_until IS NULL OR a.poll_until<=checked_at)) AS exhausted
            FROM hubuum_control.archive_retrieval_consumers c
            JOIN hubuum_control.archive_retrieval_attempts a ON a.id=c.attempt_id
            WHERE c.capture_id=capture
            GROUP BY a.observation,(a.poll_count>=672 AND (a.poll_until IS NULL OR a.poll_until<=checked_at))
        ) g;
    IF observations IS NULL THEN
        IF task_number IS NULL THEN RETURN; END IF;
        observations := '[]'::jsonb;
        can_read := original->>'coverage'='complete' AND jsonb_typeof(original->'archive')='object';
    ELSIF bindings_match IS NOT TRUE THEN RAISE EXCEPTION 'Archive retrieval subscription changed' USING ERRCODE='55000'; END IF;
    IF access_mode='withdraw' THEN
        UPDATE hubuum_control.history_archive_captures SET retrieval_withdrawn=true WHERE id=capture;
        withdrawn := true;
        observations := '[]'::jsonb;
    ELSIF access_mode='reserve_read' AND can_read AND checked_at<cutoff THEN
        consumed := (original->>'reserved_read_bytes')::bigint;
        IF consumed+16777216>67108864 THEN budget_limited := true;
        ELSE
            UPDATE hubuum_control.history_archive_captures c
                SET material=jsonb_set(original,'{reserved_read_bytes}',to_jsonb(consumed+16777216))
                WHERE c.id=capture RETURNING c.material INTO material;
        END IF;
    END IF;
    RETURN NEXT;
END $resume$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_resume_retrieval(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,text) FROM PUBLIC;

-- Archive query task vocabulary.

SELECT singleton FROM hubuum_control.task_policy WHERE singleton FOR UPDATE;

SELECT public.hubuum_validate_task_policy(policy) FROM hubuum_control.task_policy WHERE singleton;

ALTER TABLE public.tasks DROP CONSTRAINT tasks_kind_check; -- hubuum-compat: widen-enum-check
ALTER TABLE public.tasks ADD CONSTRAINT tasks_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query')) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT tasks_kind_check;
ALTER TABLE hubuum_control.task_accounting DROP CONSTRAINT task_accounting_kind_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE hubuum_control.task_accounting ADD CONSTRAINT task_accounting_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query')) NOT VALID;
ALTER TABLE hubuum_control.task_accounting VALIDATE CONSTRAINT task_accounting_kind_check;

ALTER TABLE public.tasks DROP CONSTRAINT tasks_wait_shape; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE public.tasks ADD CONSTRAINT tasks_wait_shape CHECK (
    (status = 'waiting') = (wait_token IS NOT NULL)
    AND (wait_token IS NULL OR wait_token <> '00000000-0000-0000-0000-000000000000'::UUID)
    AND (status <> 'waiting' OR task_checkpoint IS NOT NULL)
    AND (task_checkpoint IS NULL OR (
        kind IN ('export','backup','history_expiry','archive_query')
        AND status IN ('queued','validating','running','waiting')
        AND attempt_count > 0 AND started_at IS NOT NULL AND finished_at IS NULL
        AND execution_deadline_at IS NOT NULL
        AND import_effects_committed_at IS NULL AND remote_dispatched_at IS NULL
        AND octet_length(task_checkpoint) BETWEEN 1 AND 65536
        AND jsonb_typeof(task_checkpoint::JSONB) = 'object'
        AND jsonb_typeof(task_checkpoint::JSONB->'format') = 'string'
        AND (task_checkpoint::JSONB->>'format') ~ '^[a-z0-9][a-z0-9._-]{0,63}$'
        AND jsonb_typeof(task_checkpoint::JSONB->'version') = 'number'
        AND (task_checkpoint::JSONB->>'version') ~ '^[1-9][0-9]*$'
        AND (task_checkpoint::JSONB->>'version')::NUMERIC <= 4294967295
        AND jsonb_typeof(task_checkpoint::JSONB->'data') = 'object'
        AND (task_checkpoint::JSONB - ARRAY['format','version','data']) = '{}'::JSONB
    ) IS TRUE)
    AND (status <> 'waiting' OR (lease_token IS NULL AND lease_expires_at IS NULL))
) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT tasks_wait_shape;

CREATE OR REPLACE FUNCTION hubuum_validate_task_admission_policy(candidate JSONB) RETURNS VOID
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
DECLARE scope JSONB; member JSONB; key TEXT; kinds TEXT[];
BEGIN
    IF jsonb_typeof(candidate) IS DISTINCT FROM 'object'
       OR (SELECT count(*) FROM jsonb_object_keys(candidate)) <> 6 THEN
        RAISE EXCEPTION 'Invalid task policy shape';
    END IF;
    FOR scope IN
        SELECT candidate->name FROM unnest(ARRAY['deployment','principal','collection','internal']) AS names(name)
        UNION ALL SELECT value->'capacity' FROM jsonb_array_elements(candidate->'kinds')
    LOOP
        IF jsonb_typeof(scope) IS DISTINCT FROM 'object'
           OR (SELECT count(*) FROM jsonb_object_keys(scope)) <> 3 THEN
            RAISE EXCEPTION 'Invalid task policy scope';
        END IF;
        FOREACH key IN ARRAY ARRAY['outstanding','executing','resident_bytes'] LOOP
            IF jsonb_typeof(scope->key) IS DISTINCT FROM 'number'
               OR (scope->>key) !~ '^[1-9][0-9]*$' OR (scope->>key)::NUMERIC > 9223372036854775807 THEN
                RAISE EXCEPTION 'Invalid task policy capacity';
            END IF;
        END LOOP;
    END LOOP;
    IF jsonb_array_length(candidate->'kinds') IS DISTINCT FROM 9 THEN
        RAISE EXCEPTION 'Task policy must contain every task kind';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(candidate->'kinds');
    IF kinds IS DISTINCT FROM ARRAY['archive_query','backup','export','history_expiry','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
        RAISE EXCEPTION 'Task policy must contain every task kind exactly once';
    END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(candidate->'kinds') LOOP
        IF (SELECT count(*) FROM jsonb_object_keys(member)) <> 3
           OR jsonb_typeof(member->'principal_outstanding') IS DISTINCT FROM 'number'
           OR (member->>'principal_outstanding') !~ '^[1-9][0-9]*$'
           OR (member->>'principal_outstanding')::NUMERIC > 9223372036854775807 THEN
            RAISE EXCEPTION 'Invalid per-principal kind capacity';
        END IF;
    END LOOP;
    IF jsonb_typeof(candidate->'cumulative_input_bytes_per_task') IS DISTINCT FROM 'number'
       OR (candidate->>'cumulative_input_bytes_per_task') !~ '^[1-9][0-9]*$'
       OR (candidate->>'cumulative_input_bytes_per_task')::NUMERIC > 9223372036854775807 THEN
        RAISE EXCEPTION 'Invalid cumulative task byte capacity';
    END IF;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_validate_task_policy(candidate JSONB) RETURNS VOID
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
DECLARE s JSONB; member JSONB; key TEXT; kinds TEXT[]; slots INTEGER; reserved INTEGER;
BEGIN
    PERFORM public.hubuum_validate_task_admission_policy(candidate - 'scheduling');
    s := candidate->'scheduling';
    IF jsonb_typeof(s) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(s)) <> 5 THEN
        RAISE EXCEPTION 'Invalid scheduling policy shape';
    END IF;
    FOREACH key IN ARRAY ARRAY['execution_slots','internal_reserved_slots','promotion_interval','overdue_seconds'] LOOP
        IF jsonb_typeof(s->key) IS DISTINCT FROM 'number' OR (s->>key) !~ '^[1-9][0-9]*$'
            OR (s->>key)::NUMERIC > 604800 THEN RAISE EXCEPTION 'Invalid scheduling limit'; END IF;
    END LOOP;
    slots := (s->>'execution_slots')::INTEGER;
    reserved := (s->>'internal_reserved_slots')::INTEGER;
    IF slots > 1024 OR reserved > slots OR (slots > 1 AND reserved = slots)
        OR (s->>'promotion_interval')::INTEGER NOT BETWEEN 2 AND 1024 THEN
        RAISE EXCEPTION 'Scheduling reservation must leave ordinary capacity; one slot uses shared mode';
    END IF;
    IF jsonb_typeof(s->'weights') IS DISTINCT FROM 'array' OR jsonb_array_length(s->'weights') <> 9 THEN
        RAISE EXCEPTION 'Every task kind requires a scheduling weight';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(s->'weights');
    IF kinds IS DISTINCT FROM ARRAY['archive_query','backup','export','history_expiry','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
        RAISE EXCEPTION 'Scheduling weights must contain every kind exactly once';
    END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(s->'weights') LOOP
        IF jsonb_typeof(member) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(member)) <> 2
            OR jsonb_typeof(member->'weight') IS DISTINCT FROM 'number' OR (member->>'weight') !~ '^[1-9][0-9]*$'
            OR (member->>'weight')::NUMERIC > 32 THEN RAISE EXCEPTION 'Scheduling weight must be between 1 and 32'; END IF;
    END LOOP;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_task_scheduling_snapshot() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    WITH policy AS MATERIALIZED (SELECT policy->'scheduling' AS settings,generation FROM hubuum_control.task_policy WHERE singleton),
    live AS MATERIALIZED (SELECT w.* FROM hubuum_control.task_workers w JOIN policy p USING(generation) WHERE expires_at > clock_timestamp()),
    pool AS (SELECT least(count(*),(SELECT (settings->>'execution_slots')::BIGINT FROM policy)) AS slots,
        count(*) FILTER (WHERE kinds && ARRAY['reindex','schema_validation','history_expiry']) AS internal,
        count(*) FILTER (WHERE kinds && ARRAY['import','export','backup','remote_call','schema_profiling','archive_query']) AS ordinary FROM live),
    mode AS (SELECT CASE
        WHEN (settings->>'execution_slots')::INTEGER=1 THEN 'single_slot'
        WHEN slots <= (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_workers'
        WHEN internal < (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_internal_workers'
        WHEN ordinary=0 THEN 'no_ordinary_workers' END AS reason FROM pool CROSS JOIN policy)
    SELECT jsonb_build_object(
        'mode',CASE WHEN reason IS NULL THEN jsonb_build_object('mode','reserved') ELSE jsonb_build_object('mode','shared','reason',reason) END,
        'eligible_slots',slots,'internal_capable_slots',internal,
        'unsupported_kinds',(SELECT coalesce(jsonb_agg(kind),'[]') FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query']) kind
            WHERE NOT EXISTS (SELECT 1 FROM live WHERE kind=ANY(kinds))),
        'successful_claims',s.successful_claims,'promoted_claims',s.promoted_claims,'ordinary_position',s.ordinary_position)
    FROM hubuum_control.task_scheduler s CROSS JOIN pool CROSS JOIN mode WHERE singleton
$function$;

CREATE OR REPLACE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 9
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query'] THEN
        RAISE EXCEPTION 'Invalid worker registration';
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    lock_wait := (extract(epoch FROM clock_timestamp()-started)*1000000)::BIGINT;
    SELECT * INTO STRICT p FROM hubuum_control.task_policy WHERE singleton;
    SELECT * INTO STRICT s FROM hubuum_control.task_scheduler WHERE singleton;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_workers w JOIN hubuum_control.task_accounting a
        ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.worker_identity=worker) THEN RETURN NULL; END IF;
    DELETE FROM hubuum_control.task_workers w WHERE (expires_at <= clock_timestamp() OR generation <> p.generation)
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation);
    INSERT INTO hubuum_control.task_workers(worker_identity,kinds,expires_at,generation,last_lock_wait_us)
        VALUES(worker,supported,clock_timestamp()+lease_ms*interval '1 millisecond',p.generation,
            lock_wait)
        ON CONFLICT(worker_identity) DO UPDATE SET kinds=EXCLUDED.kinds,expires_at=EXCLUDED.expires_at,generation=EXCLUDED.generation,
            task_identity=NULL,lease_token=NULL,last_lock_wait_us=EXCLUDED.last_lock_wait_us;
    -- Register idle workers before returning so reserved capacity still reflects
    -- the live worker population. Read one supported head in tasks_scheduler_queue
    -- order. Unordered EXISTS can scan the heap past an arbitrarily long
    -- prefix of terminal tasks or unsupported kinds.
    IF (SELECT t.id FROM public.tasks t WHERE t.status='queued' AND t.kind=ANY(supported)
        ORDER BY t.kind, coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            '00000000-0000-0000-0000-000000000000'::UUID), t.created_at, t.id LIMIT 1) IS NULL THEN
        RETURN NULL;
    END IF;
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation','history_expiry'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation','history_expiry'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query']) WITH ORDINALITY AS kinds(kind,ordinal)
        JOIN jsonb_array_elements(settings->'weights') w ON w->>'kind'=kind
        CROSS JOIN LATERAL generate_series(1,(w->>'weight')::INTEGER) weight_slot;
    pos := s.ordinary_position % cardinality(rotation);
    promote := s.successful_claims+1-s.last_promoted_at >= (settings->>'promotion_interval')::BIGINT;
    overdue_before := (clock_timestamp() AT TIME ZONE 'UTC')-(settings->>'overdue_seconds')::INTEGER*interval '1 second';
    IF promote THEN
        -- The existing status/created_at index proves absence cheaply. A due
        -- promotion must not force every ordinary poll to inspect all heads
        -- while the queue is still young. Eligibility is checked below.
        SELECT coalesce(min(created_at)<=overdue_before,FALSE) INTO promote
            FROM public.tasks WHERE status='queued';
    END IF;
    WITH occupied AS MATERIALIZED (
        SELECT * FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL
    ), totals AS (SELECT count(*) FILTER (WHERE internal) AS internal,
        count(*) FILTER (WHERE NOT internal) AS ordinary FROM occupied),
    principals AS (SELECT principal_identity,count(*) AS used FROM occupied WHERE NOT internal GROUP BY principal_identity),
    kinds AS (SELECT kind,count(*) AS used FROM occupied GROUP BY kind),
    collections AS (SELECT identity FROM occupied CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE NOT internal GROUP BY identity HAVING count(*) >= (p.policy #>> '{collection,executing}')::BIGINT),
    distances AS (SELECT kind,min((ordinal-1-pos+cardinality(rotation)) % cardinality(rotation)) AS distance
        FROM unnest(rotation) WITH ORDINALITY AS kinds(kind,ordinal) GROUP BY kind),
    groups AS NOT MATERIALIZED (
        SELECT service.*,d.distance,
            CASE WHEN promote THEN 0 ELSE d.distance END AS lane_distance,
            CASE WHEN promote THEN 0 ELSE service.last_served END AS lane_served
        FROM hubuum_control.task_principal_service service
        JOIN distances d USING(kind) CROSS JOIN totals
        LEFT JOIN principals ON principals.principal_identity=service.principal_identity
        LEFT JOIN kinds ON kinds.kind=service.kind
        JOIN jsonb_array_elements(p.policy->'kinds') limits ON limits->>'kind'=service.kind
        WHERE service.kind=ANY(supported)
        AND coalesce(kinds.used,0) < (limits #>> '{capacity,executing}')::BIGINT
        AND ((service.kind IN ('reindex','schema_validation','history_expiry') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation','history_expiry') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND hubuum_control.task_row_admission_allowed(t)
                -- A kind advertisement never authorizes reinterpreting a future
                -- payload or checkpoint. Rust validates its complete binding
                -- before this claim transaction can commit.
                AND (t.kind<>'history_expiry' OR (
                    ((t.request_payload->'version'='1'::JSONB
                        AND t.request_payload->>'action'='expire_configured_hot_history'
                        AND NOT t.request_payload ? 'recovery')
                     OR (t.request_payload->'version'='2'::JSONB
                        AND t.request_payload->>'action'='resume_retained_batch'
                        AND jsonb_typeof(t.request_payload->'recovery')='object'))
                    AND (t.task_checkpoint IS NULL OR (
                        t.task_checkpoint::JSONB->>'format'='hubuum.history_expiry'
                        AND t.task_checkpoint::JSONB->'version'='1'::JSONB))))
                AND coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
                    '00000000-0000-0000-0000-000000000000'::UUID)=g.principal_identity
                -- Keep eligibility as a per-row lookup so LIMIT can stop the
                -- ordered queue index. A join can sort the entire backlog first.
                AND (SELECT a.identity_resolved AND a.lease_token IS NULL
                    AND a.cumulative_input_bytes::NUMERIC+a.resident_input_bytes <= (p.policy->>'cumulative_input_bytes_per_task')::BIGINT
                    AND (a.internal OR NOT EXISTS (SELECT 1 FROM collections c WHERE c.identity=ANY(a.collection_identities)))
                    FROM hubuum_control.task_accounting a WHERE a.task_id=t.id AND a.generation=p.generation)
            ORDER BY t.created_at,t.id FOR UPDATE OF t SKIP LOCKED LIMIT 1
        ) candidate
    CROSS JOIN LATERAL (SELECT promote AND candidate.created_at <= overdue_before AS promoted) promotion
    -- Preserve the sorted group prefix so ordinary claims can stop after the
    -- first eligible service-history tie. Promotion compares every queue head
    -- by age instead: both prefix keys are zero on those turns.
    ORDER BY g.lane_distance,g.lane_served,promotion.promoted DESC,
        CASE WHEN promotion.promoted THEN candidate.created_at END,CASE WHEN promotion.promoted THEN candidate.id END,
        g.distance,g.last_served,candidate.created_at,candidate.id LIMIT 1;
    IF NOT FOUND THEN RETURN NULL; END IF;
    UPDATE hubuum_control.task_scheduler SET successful_claims=successful_claims+1,
        promoted_claims=promoted_claims+CASE WHEN selected.promoted THEN 1 ELSE 0 END,
        last_promoted_at=CASE WHEN selected.promoted THEN successful_claims+1 ELSE last_promoted_at END,
        ordinary_position=CASE WHEN selected.promoted THEN ordinary_position ELSE (pos+selected.distance+1) % cardinality(rotation) END WHERE singleton;
    INSERT INTO hubuum_control.task_principal_service VALUES(selected.kind,selected.principal,s.successful_claims+1)
        ON CONFLICT(kind,principal_identity) DO UPDATE SET last_served=EXCLUDED.last_served;
    UPDATE hubuum_control.task_workers SET last_claim_sequence=s.successful_claims+1,last_claim_promoted=selected.promoted,
        task_identity=(SELECT task_identity FROM hubuum_control.task_accounting WHERE task_id=selected.id AND generation=p.generation)
        WHERE worker_identity=worker;
    RETURN selected.id;
END
$function$;

CREATE OR REPLACE FUNCTION valid_task_discovery(metadata jsonb, task_kind text) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE data jsonb := metadata->'data';
DECLARE target jsonb := data->'target';
DECLARE output jsonb := data->'output';
DECLARE allowed text[];
DECLARE field text;
DECLARE scalar text;
BEGIN
    IF metadata IS NULL THEN RETURN true; END IF;
    IF jsonb_typeof(metadata) IS DISTINCT FROM 'object' OR metadata->'version' IS DISTINCT FROM '1'::jsonb
       OR (metadata - ARRAY['version','data']) <> '{}'::jsonb OR jsonb_typeof(data) IS DISTINCT FROM 'object'
       OR data->>'kind' IS DISTINCT FROM task_kind THEN RETURN false; END IF;
    allowed := CASE task_kind
        WHEN 'archive_query' THEN ARRAY['kind','target','output']
        WHEN 'history_expiry' THEN ARRAY['kind','recovery_batch','admission_scope']
        WHEN 'import' THEN ARRAY['kind','dry_run','atomicity','collision_policy','permission_policy','has_failed_items']
        WHEN 'export' THEN ARRAY['kind','scope_kind','target','template_id','missing_data_policy','max_items','max_output_bytes','warning_count','truncated','output']
        WHEN 'backup' THEN ARRAY['kind','include_history','output']
        WHEN 'schema_profiling' THEN ARRAY['kind','class_id','output']
        WHEN 'schema_validation' THEN ARRAY['kind','class_id','schema_revision','work_kind']
        WHEN 'reindex' THEN ARRAY['kind','class_id','computation_revision']
        WHEN 'remote_call' THEN ARRAY['kind','remote_target_id','target']
        ELSE NULL END;
    IF allowed IS NULL OR (data - allowed) <> '{}'::jsonb THEN RETURN false; END IF;
    IF data->>'recovery_batch' IS NOT NULL AND (
        jsonb_typeof(data->'recovery_batch') <> 'string'
        OR data->>'recovery_batch' !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
        OR data->>'recovery_batch' = '00000000-0000-0000-0000-000000000000'
    ) THEN RETURN false; END IF;
    IF data->>'admission_scope' IS NOT NULL THEN
        IF jsonb_typeof(data->'admission_scope') <> 'object'
           OR ((data->'admission_scope') - ARRAY['family','scope']) <> '{}'::jsonb
           OR jsonb_typeof(data #> '{admission_scope,family}') IS DISTINCT FROM 'string'
           OR data #>> '{admission_scope,family}' NOT IN ('collection','class','object','class_relation','object_relation','export_template','remote_target','computed_definitions','class_schema')
           OR jsonb_typeof(data #> '{admission_scope,scope}') IS DISTINCT FROM 'object'
        THEN RETURN false; END IF;
        target := data #> '{admission_scope,scope}';
        IF target->>'kind' = 'deployment' THEN
            IF target - 'kind' <> '{}'::jsonb THEN RETURN false; END IF;
        ELSIF target->>'kind' IN ('collection','class') THEN
            IF target - ARRAY['kind','identity'] <> '{}'::jsonb
               OR jsonb_typeof(target->'identity') IS DISTINCT FROM 'string'
               OR target->>'identity' !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
               OR target->>'identity' = '00000000-0000-0000-0000-000000000000'
               OR (target->>'kind' = 'class' AND data #>> '{admission_scope,family}' = 'collection')
            THEN RETURN false; END IF;
        ELSE RETURN false; END IF;
        target := data->'target';
    END IF;
    FOREACH field IN ARRAY ARRAY['dry_run','has_failed_items','truncated','include_history'] LOOP
        IF data->>field IS NOT NULL AND jsonb_typeof(data->field) <> 'boolean' THEN RETURN false; END IF;
    END LOOP;
    FOREACH field IN ARRAY ARRAY['class_id','remote_target_id','template_id','schema_revision','computation_revision','max_items','max_output_bytes','warning_count'] LOOP
        scalar := data->>field;
        IF scalar IS NOT NULL THEN
            IF jsonb_typeof(data->field) <> 'number' OR scalar !~ '^[0-9]+$' THEN RETURN false; END IF;
            IF scalar::numeric < (CASE WHEN field IN ('warning_count','computation_revision') THEN 0 ELSE 1 END) THEN RETURN false; END IF;
            IF field IN ('class_id','remote_target_id','template_id','warning_count') AND scalar::numeric > 2147483647 THEN RETURN false; END IF;
            IF field IN ('schema_revision','computation_revision') AND scalar::numeric > 9223372036854775807 THEN RETURN false; END IF;
            IF field IN ('max_items','max_output_bytes') AND scalar::numeric > 18446744073709551615 THEN RETURN false; END IF;
        END IF;
    END LOOP;
    IF (data->>'schema_revision' IS NOT NULL OR data->>'computation_revision' IS NOT NULL) AND data->>'class_id' IS NULL THEN RETURN false; END IF;
    IF data->>'atomicity' IS NOT NULL AND data->>'atomicity' NOT IN ('strict','best_effort') THEN RETURN false; END IF;
    IF data->>'collision_policy' IS NOT NULL AND data->>'collision_policy' NOT IN ('abort','overwrite') THEN RETURN false; END IF;
    IF data->>'permission_policy' IS NOT NULL AND data->>'permission_policy' NOT IN ('abort','continue') THEN RETURN false; END IF;
    IF data->>'missing_data_policy' IS NOT NULL AND data->>'missing_data_policy' NOT IN ('strict','null','omit') THEN RETURN false; END IF;
    IF data->>'work_kind' IS NOT NULL AND data->>'work_kind' NOT IN ('impact','revalidation') THEN RETURN false; END IF;
    IF data->>'scope_kind' IS NOT NULL AND data->>'scope_kind' NOT IN ('collections','classes','objects_in_class','class_relations','object_relations','related_objects') THEN RETURN false; END IF;
    IF target IS NOT NULL AND target <> 'null'::jsonb THEN
        IF jsonb_typeof(target) <> 'object' THEN RETURN false; END IF;
        allowed := CASE target->>'type'
            WHEN 'collection' THEN ARRAY['type','collection_id']
            WHEN 'class' THEN ARRAY['type','class_id']
            WHEN 'object' THEN ARRAY['type','class_id','object_id']
            WHEN 'class_relation' THEN ARRAY['type','relation_id']
            WHEN 'object_relation' THEN ARRAY['type','relation_id'] ELSE NULL END;
        IF allowed IS NULL OR target - allowed <> '{}'::jsonb THEN RETURN false; END IF;
        FOREACH field IN ARRAY allowed LOOP
            IF field = 'type' THEN CONTINUE; END IF;
            scalar := target->>field;
            IF target->>'type' = 'object' AND field = 'class_id' AND scalar IS NULL THEN CONTINUE; END IF;
            IF scalar IS NULL OR jsonb_typeof(target->field) <> 'number' OR scalar !~ '^[1-9][0-9]*$' OR scalar::numeric > 2147483647 THEN RETURN false; END IF;
        END LOOP;
        IF task_kind='archive_query' AND target->>'type' IS DISTINCT FROM 'collection' THEN RETURN false; END IF;
        IF task_kind = 'export' AND (
            (data->>'scope_kind' = 'objects_in_class' AND target->>'type' = 'class') OR
            (data->>'scope_kind' = 'related_objects' AND target->>'type' = 'object' AND target->>'class_id' IS NOT NULL)
        ) IS NOT TRUE THEN RETURN false; END IF;
    END IF;
    IF output IS NOT NULL THEN
        IF jsonb_typeof(output) <> 'object' OR output->>'state' IS NULL THEN RETURN false; END IF;
        IF output->>'state' = 'produced' THEN
            IF output - ARRAY['state','expires_at'] <> '{}'::jsonb OR jsonb_typeof(output->'expires_at') IS DISTINCT FROM 'string'
                OR output->>'expires_at' !~ '(Z|[+-][0-9]{2}:[0-9]{2})$' THEN RETURN false; END IF;
            PERFORM (output->>'expires_at')::timestamptz;
        ELSIF output->>'state' NOT IN ('unknown','not_produced') OR output - 'state' <> '{}'::jsonb THEN RETURN false;
        END IF;
    END IF;
    RETURN true;
EXCEPTION WHEN OTHERS THEN RETURN false;
END;
$$;

UPDATE hubuum_control.task_policy SET revision=revision+1,
    policy=jsonb_set(jsonb_set(policy,'{kinds}',policy->'kinds' ||
        (SELECT jsonb_build_array(entry || '{"kind":"archive_query"}'::jsonb)
         FROM jsonb_array_elements(policy->'kinds') entry WHERE entry->>'kind'='export')),
        '{scheduling,weights}',(policy #> '{scheduling,weights}') ||
        (SELECT jsonb_build_array(entry || '{"kind":"archive_query"}'::jsonb)
         FROM jsonb_array_elements(policy #> '{scheduling,weights}') entry WHERE entry->>'kind'='export'))
WHERE singleton;

SELECT public.hubuum_validate_task_policy(policy) FROM hubuum_control.task_policy WHERE singleton;
