SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

-- Admission serializes the capacity and catalog reviews. The unique index also
-- preserves single ownership if overlapping requests reach the tasks table.
CREATE UNIQUE INDEX tasks_warm_migration_catalog_active ON public.tasks
    ((request_payload #>> '{selection,window,resource}'))
    WHERE kind='history_expiry' AND request_payload->>'action'='migrate_warm_history'
      AND status IN ('queued','validating','running','waiting'); -- hubuum-compat: bounded-transactional-index

-- Offline construction on retained, payload-free authority. Neither ordinary
-- event retention nor deleting a current resource updates these identities.
CREATE INDEX expiry_member_audit_resource ON hubuum_control.history_expiry_members (resource_uuid,version_uuid) INCLUDE (intent_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX expiry_member_audit_version ON hubuum_control.history_expiry_members (version_uuid) INCLUDE (intent_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX erasure_member_audit_version ON hubuum_control.erasure_audit_members (version_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX movement_member_audit_resource ON hubuum_control.archive_movement_audit (resource_uuid,version_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX movement_member_audit_version ON hubuum_control.archive_movement_audit (version_uuid); -- hubuum-compat: bounded-transactional-index

-- Same domain, UUID bytes, version and variant as history_lifecycle::audit::event_identity.
CREATE FUNCTION hubuum_control.history_audit_identity(operation UUID, name TEXT) RETURNS UUID
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $$
    WITH raw AS (SELECT substr(sha256(convert_to('hubuum.history-policy.audit.v1','UTF8') ||
         decode('00','hex') || uuid_send(operation) || convert_to(name,'UTF8')),1,16) AS b)
    SELECT encode(set_byte(set_byte(b,6,(get_byte(b,6) & 15) | 128),8,(get_byte(b,8) & 63) | 128),'hex')::uuid FROM raw
$$;
REVOKE ALL ON FUNCTION hubuum_control.history_audit_identity(UUID,TEXT) FROM PUBLIC;

-- The application intersects these identities with its ordinary event
-- visibility, projection, pagination and retention in the same snapshot.
CREATE FUNCTION public.hubuum_lifecycle_member_events(
    resource UUID, version UUID, visible INTEGER[], include_system BOOLEAN)
RETURNS TABLE(event_uuid UUID)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    WITH scope AS MATERIALIZED (
        SELECT c.logical_identity #>> '{subject,identity,identity}' AS collection
        FROM public.collections c WHERE c.id=ANY(visible)
    ), selected_batches AS MATERIALIZED (
        SELECT DISTINCT m.intent_uuid FROM hubuum_control.history_expiry_members m
        WHERE (resource IS NOT NULL OR version IS NOT NULL)
          AND (resource IS NULL OR m.resource_uuid=resource) AND (version IS NULL OR m.version_uuid=version)
    ), intents AS MATERIALIZED (
        SELECT b.intent_uuid AS batch, i AS intent
        FROM hubuum_control.history_lifecycle_control c
        CROSS JOIN LATERAL jsonb_array_elements(c.material #> '{authority,expiry}') i
        JOIN selected_batches b ON b.intent_uuid=(i #>> '{manifest,identity}')::uuid
        WHERE c.id=1
    ), members AS MATERIALIZED (
        SELECT DISTINCT i.batch, a->>'collection' AS collection, m #>> '{target,resource}' AS r, m #>> '{target,version}' AS v
        FROM intents i
        CROSS JOIN LATERAL jsonb_array_elements(i.intent #> '{manifest,members}') m
        CROSS JOIN LATERAL jsonb_array_elements(m->'attributions') a
        WHERE include_system OR EXISTS (SELECT 1 FROM scope s WHERE s.collection=a->>'collection')
    ), affected AS MATERIALIZED (
        SELECT DISTINCT m.batch,m.collection,
               hubuum_control.history_audit_identity(m.batch,'operation:' || m.collection) AS operation
        FROM members m WHERE (resource IS NULL OR m.r=resource::text) AND (version IS NULL OR m.v=version::text)
    ), batch_events AS (
        SELECT a.operation,n.name
        FROM affected a JOIN intents i USING (batch)
        CROSS JOIN (VALUES ('lifecycle.erasure.requested'),('lifecycle.erasure.access_restricted'),
                           ('lifecycle.erasure.blocked')) n(name)
        WHERE n.name <> 'lifecycle.erasure.blocked' OR jsonb_typeof(i.intent->'cancellation')='object'
    ), removals AS (
        SELECT a.operation,m.r,m.v FROM intents i
        CROSS JOIN LATERAL jsonb_array_elements(i.intent->'removals') receipt
        JOIN members m ON m.batch=i.batch AND m.r=receipt #>> '{target,resource}' AND m.v=receipt #>> '{target,version}'
        JOIN affected a ON a.batch=m.batch AND a.collection=m.collection
        WHERE i.intent->>'membership_encoding' IS NULL
           OR ((resource IS NULL OR m.r=resource::text) AND (version IS NULL OR m.v=version::text))
    )
    SELECT e.event_uuid FROM hubuum_control.erasure_audit_members e
        WHERE include_system AND (resource IS NOT NULL OR version IS NOT NULL)
          AND (resource IS NULL OR e.resource_uuid=resource) AND (version IS NULL OR e.version_uuid=version)
    UNION ALL
    SELECT m.event_id FROM hubuum_control.archive_movement_audit m JOIN scope s ON s.collection=m.resource_uuid::text
        WHERE m.event_id IS NOT NULL AND (resource IS NOT NULL OR version IS NOT NULL)
          AND (resource IS NULL OR m.resource_uuid=resource) AND (version IS NULL OR m.version_uuid=version)
    UNION ALL
    SELECT hubuum_control.history_audit_identity(b.operation,b.name) FROM batch_events b
    UNION ALL
    SELECT hubuum_control.history_audit_identity(
        hubuum_control.history_audit_identity(r.operation,'removed:' || r.r || ':' || r.v),
        'lifecycle.erasure.copy_removed') FROM removals r
$$;
REVOKE ALL ON FUNCTION public.hubuum_lifecycle_member_events(UUID,UUID,INTEGER[],BOOLEAN) FROM PUBLIC;

-- Bound a grouped request before PostgreSQL evaluates user filters or touches
-- large object values. The fixed charge covers scalar IDs, timestamps and
-- field framing. Text and JSONB are measured before physical TOAST compression.
LOCK TABLE public.hubuumobject IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE hubuum_control.object_aggregate_sizes (
    object_id integer PRIMARY KEY REFERENCES public.hubuumobject(id) ON DELETE CASCADE,
    source_bytes bigint NOT NULL CHECK (source_bytes >= 256)
);
REVOKE ALL ON hubuum_control.object_aggregate_sizes FROM PUBLIC;

CREATE FUNCTION hubuum_control.object_aggregate_size(n text, description text, data jsonb)
RETURNS bigint LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog AS $$
    SELECT 256::bigint + octet_length(to_json(n)::text) + octet_length(to_json(description)::text)
           + octet_length(data::text)
$$;
REVOKE ALL ON FUNCTION hubuum_control.object_aggregate_size(text,text,jsonb) FROM PUBLIC;

INSERT INTO hubuum_control.object_aggregate_sizes(object_id,source_bytes)
    SELECT id,hubuum_control.object_aggregate_size(name,description,data) FROM public.hubuumobject;

CREATE FUNCTION hubuum_control.record_object_aggregate_size() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO hubuum_control.object_aggregate_sizes(object_id,source_bytes)
        VALUES (NEW.id,hubuum_control.object_aggregate_size(NEW.name,NEW.description,NEW.data))
        ON CONFLICT (object_id) DO UPDATE SET source_bytes=EXCLUDED.source_bytes;
    RETURN NULL;
END
$$;
REVOKE ALL ON FUNCTION hubuum_control.record_object_aggregate_size() FROM PUBLIC;
CREATE TRIGGER record_object_aggregate_size AFTER INSERT OR UPDATE OF name,description,data
    ON public.hubuumobject FOR EACH ROW EXECUTE FUNCTION hubuum_control.record_object_aggregate_size();

-- The caller builds the bounded ID subquery using the same class, collection
-- and token scope as the grouped query, in the same repeatable-read snapshot.
CREATE FUNCTION public.hubuum_aggregate_source_work(ids integer[], OUT candidates integer, OUT source_bytes bigint)
RETURNS record LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT cardinality(ids), CASE WHEN cardinality(ids) <= 10000 THEN (
        SELECT CASE WHEN count(*)=cardinality(ids) THEN coalesce(sum(s.source_bytes),0)::bigint END
        FROM hubuum_control.object_aggregate_sizes s WHERE s.object_id=ANY(ids)
    ) END
$$;
REVOKE ALL ON FUNCTION public.hubuum_aggregate_source_work(integer[]) FROM PUBLIC;

-- Measure variable-width event fields at write time. Dispatch bookkeeping
-- never changes these fields. Retention removes the measurement with its row.
LOCK TABLE public.events IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE hubuum_control.audit_event_sizes (
    event_seq bigint PRIMARY KEY REFERENCES public.events(id) ON DELETE CASCADE,
    base_bytes bigint NOT NULL CHECK(base_bytes >= 0),
    snapshot_bytes bigint NOT NULL CHECK(snapshot_bytes >= 0)
);
REVOKE ALL ON hubuum_control.audit_event_sizes FROM PUBLIC;

CREATE FUNCTION hubuum_control.audit_event_sizes(e public.events)
RETURNS TABLE(base_bytes bigint, snapshot_bytes bigint)
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog AS $$
    SELECT 256::bigint + octet_length(e.entity_type) + octet_length(e.action)
           + octet_length(e.actor_kind) + octet_length(e.summary)
           + coalesce(octet_length(e.entity_name),0) + coalesce(octet_length(e.correlation_id),0)
           + coalesce(octet_length(e.trace_id),0) + coalesce(octet_length(e.trace_span_id),0)
           + octet_length(e.metadata::text) + coalesce(octet_length(e.logical_identity::text),0),
           coalesce(octet_length(e.before::text),0)::bigint + coalesce(octet_length(e.after::text),0)
$$;
REVOKE ALL ON FUNCTION hubuum_control.audit_event_sizes(public.events) FROM PUBLIC;

INSERT INTO hubuum_control.audit_event_sizes(event_seq,base_bytes,snapshot_bytes)
    SELECT e.id,s.base_bytes,s.snapshot_bytes FROM public.events e
    CROSS JOIN LATERAL hubuum_control.audit_event_sizes(e) s;

CREATE FUNCTION hubuum_control.capture_audit_event_sizes() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO hubuum_control.audit_event_sizes(event_seq,base_bytes,snapshot_bytes)
        SELECT NEW.id,s.base_bytes,s.snapshot_bytes FROM hubuum_control.audit_event_sizes(NEW) s
        ON CONFLICT (event_seq) DO UPDATE SET base_bytes=EXCLUDED.base_bytes, snapshot_bytes=EXCLUDED.snapshot_bytes;
    RETURN NULL;
END
$$;
REVOKE ALL ON FUNCTION hubuum_control.capture_audit_event_sizes() FROM PUBLIC;
CREATE TRIGGER capture_audit_event_sizes AFTER INSERT OR UPDATE OF
    entity_type,action,actor_kind,summary,entity_name,correlation_id,trace_id,trace_span_id,metadata,logical_identity,before,after
    ON public.events FOR EACH ROW EXECUTE FUNCTION hubuum_control.capture_audit_event_sizes();

CREATE FUNCTION public.hubuum_audit_event_source_bytes(seq bigint, include_snapshots boolean) RETURNS bigint
LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT base_bytes + CASE WHEN include_snapshots THEN snapshot_bytes ELSE 0 END
        FROM hubuum_control.audit_event_sizes WHERE event_seq=seq
$$;
REVOKE ALL ON FUNCTION public.hubuum_audit_event_source_bytes(bigint,boolean) FROM PUBLIC;

-- Older dispatch grants lack a provable owner and remain fully charged.
ALTER TABLE hubuum_control.archive_retrieval_attempts
    ADD COLUMN dispatch_owner uuid,
    ADD COLUMN dispatch_confirmed boolean NOT NULL DEFAULT false,
    ADD COLUMN latest_copy_until timestamptz,
    ADD COLUMN release_ready boolean NOT NULL DEFAULT false;
ALTER TABLE hubuum_control.archive_retrieval_capacity
    ADD COLUMN released_attempts bigint NOT NULL DEFAULT 0,
    ADD COLUMN released_bytes bigint NOT NULL DEFAULT 0;

CREATE FUNCTION public.hubuum_history_archive_reserve_dispatch(
    capture uuid, actor uuid, location jsonb, slot integer, physical bytea, size_bytes integer, ticket bytea,
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid)
RETURNS TABLE(attempt_id uuid, created boolean)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reserve$
DECLARE reservation record;
BEGIN
    SELECT * INTO reservation FROM public.hubuum_history_archive_reserve_retrieval(
        capture,actor,location,slot,physical,size_bytes,ticket,parent,parent_token,child,child_token,runtime,runtime_token);
    IF NOT FOUND THEN RETURN; END IF;
    IF reservation.created THEN
        UPDATE hubuum_control.archive_retrieval_attempts SET dispatch_owner=child WHERE id=reservation.attempt_id;
    END IF;
    RETURN QUERY SELECT reservation.attempt_id,reservation.created;
END $reserve$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reserve_dispatch(uuid,uuid,jsonb,integer,bytea,integer,bytea,uuid,uuid,uuid,uuid,uuid,uuid) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_confirm_dispatch(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz,
    attempt uuid, physical bytea, reference jsonb, slot integer, size_bytes integer, expected_ticket bytea,
    outcome text, temporary_until timestamptz)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $confirm$
DECLARE existing boolean;
BEGIN
    IF outcome IS NULL OR outcome NOT IN ('archived','restoring','direct','temporary')
        OR (outcome='temporary') <> (temporary_until IS NOT NULL)
        OR (temporary_until IS NOT NULL AND NOT isfinite(temporary_until)) OR deadline IS NULL
        OR hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE
        THEN RETURN false; END IF;
    SELECT a.dispatch_confirmed INTO existing FROM hubuum_control.archive_retrieval_attempts a
        WHERE a.id=attempt AND a.dispatch_owner=child AND a.incarnation=image AND a.deletion_revision=deletion
        AND a.physical_identity=physical AND a.location=reference AND a.ordinal=slot
        AND a.block_bytes=size_bytes AND a.ticket=expected_ticket FOR UPDATE;
    IF NOT FOUND OR deadline<=clock_timestamp() THEN RETURN false; END IF;
    IF NOT existing THEN
        -- Invalidate any observation begun while the one-shot dispatch grant was outstanding.
        UPDATE hubuum_control.archive_retrieval_attempts SET dispatch_confirmed=true,
            latest_copy_until=temporary_until, poll_worker=NULL,poll_token=NULL,poll_until=NULL,
            observation=NULL,observed_at=NULL,readable_until=NULL,due_at=clock_timestamp() WHERE id=attempt;
    END IF;
    RETURN true;
END $confirm$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_confirm_dispatch(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,bytea,jsonb,integer,integer,bytea,text,timestamptz) FROM PUBLIC;

CREATE FUNCTION hubuum_control.record_archive_retrieval_settlement() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $record$
BEGIN
    IF NEW.dispatch_confirmed AND NEW.observation IS NOT NULL THEN
        IF NEW.observation='temporary' THEN
            NEW.latest_copy_until := greatest(OLD.latest_copy_until,NEW.readable_until);
        ELSIF NEW.observation='direct' THEN
            NEW.release_ready := true;
        ELSIF NEW.observation='archived' AND NEW.latest_copy_until <= NEW.observed_at THEN
            NEW.release_ready := true;
            -- Attached consumers keep their original temporary-copy expiry.
            NEW.observation := 'temporary';
            NEW.readable_until := NEW.latest_copy_until;
            NEW.due_at := NULL;
        END IF;
    END IF;
    RETURN NEW;
END $record$;
REVOKE ALL ON FUNCTION hubuum_control.record_archive_retrieval_settlement() FROM PUBLIC;
CREATE TRIGGER record_archive_retrieval_settlement BEFORE UPDATE OF observation ON hubuum_control.archive_retrieval_attempts
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.record_archive_retrieval_settlement();

CREATE FUNCTION hubuum_control.release_confirmed_retrievals(
    image uuid, deletion bigint, destination uuid, deadline timestamptz)
RETURNS void LANGUAGE plpgsql VOLATILE STRICT SET search_path=pg_catalog AS $release$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.archive_retrieval_attempts a WHERE a.release_ready
            AND a.incarnation=image AND a.deletion_revision=deletion AND a.location #>> '{identity,destination}'=destination::text) THEN
        -- Admissions acquire this same row before adding an attempt or consumer.
        PERFORM 1 FROM hubuum_control.archive_retrieval_capacity WHERE id=1 FOR UPDATE;
        IF deadline<=clock_timestamp() THEN RAISE EXCEPTION 'Archive observation worker expired' USING ERRCODE='55000'; END IF;
        WITH ready AS (
            SELECT a.id FROM hubuum_control.archive_retrieval_attempts a
                WHERE a.release_ready AND a.incarnation=image AND a.deletion_revision=deletion
                AND a.location #>> '{identity,destination}'=destination::text
                AND NOT EXISTS (SELECT 1 FROM hubuum_control.archive_retrieval_consumers c WHERE c.attempt_id=a.id)
                ORDER BY a.id LIMIT 16 FOR UPDATE
        ), removed AS (
            DELETE FROM hubuum_control.archive_retrieval_attempts a USING ready r WHERE r.id=a.id RETURNING a.block_bytes
        ), totals AS (
            SELECT count(*)::integer AS n,coalesce(sum(r.block_bytes),0) AS bytes FROM removed r
        )
        UPDATE hubuum_control.archive_retrieval_capacity c SET attempts=c.attempts-t.n,reserved_bytes=c.reserved_bytes-t.bytes,
            released_attempts=c.released_attempts+t.n,released_bytes=c.released_bytes+t.bytes FROM totals t WHERE c.id=1 AND t.n>0;
    END IF;
END $release$;
REVOKE ALL ON FUNCTION hubuum_control.release_confirmed_retrievals(uuid,bigint,uuid,timestamptz) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_reconcile_destination_poll(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz, destination uuid)
RETURNS TABLE(attempt_id uuid, lease_token uuid, location jsonb, ordinal integer,
              physical_identity bytea, block_bytes integer, ticket bytea)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reap$
BEGIN
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive observation worker unavailable' USING ERRCODE='55000';
    END IF;
    PERFORM hubuum_control.release_confirmed_retrievals(image,deletion,destination,deadline);
    RETURN QUERY SELECT * FROM public.hubuum_history_archive_claim_destination_poll(
        parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation,deadline,destination);
END $reap$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reconcile_destination_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid) FROM PUBLIC;

-- This record outlives the task and any individual producer. The packed assignment
-- retains the original frame descriptors, authorization evidence and policy clocks.
CREATE TABLE hubuum_control.history_warm_migration_attempts (
    run uuid PRIMARY KEY,
    resource uuid NOT NULL UNIQUE,
    source uuid NOT NULL,
    replacement uuid NOT NULL CHECK (replacement <> source),
    versions uuid[] NOT NULL CHECK (cardinality(versions) BETWEEN 1 AND 1000),
    assignment bytea NOT NULL CHECK (octet_length(assignment) BETWEEN 1 AND 16777216),
    intent bytea NOT NULL CHECK (octet_length(intent) BETWEEN 1 AND 262144),
    intent_digest bytea GENERATED ALWAYS AS (sha256(intent)) STORED,
    task_deadline timestamptz NOT NULL,
    published_generation bigint,
    published_reference jsonb,
    CHECK ((published_reference IS NULL) = (published_generation IS NULL)),
    publication uuid NOT NULL,
    producer uuid NOT NULL
);

CREATE FUNCTION public.hubuum_history_archive_reserve_migration(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, execution_deadline timestamptz,
    task integer, lease uuid, original_run uuid, original_deadline timestamptz, cutoff timestamptz,
    assignment_bytes bytea, intent_bytes bytea) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reserve$
DECLARE
    work jsonb; encoded jsonb; owner_resource uuid; original_versions uuid[]; commitment bytea;
    prior hubuum_control.history_warm_migration_attempts%ROWTYPE;
BEGIN
    IF octet_length(assignment_bytes) NOT BETWEEN 1 AND 16777216
        OR octet_length(intent_bytes) NOT BETWEEN 1 AND 262144
        OR cutoff > least(original_deadline,execution_deadline)
        OR cutoff <= clock_timestamp()
        OR hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE
        THEN RETURN false; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    IF NOT EXISTS (SELECT FROM public.system_maintenance WHERE id=1 AND state='normal')
        OR public.hubuum_deletion_execution_allowed() IS NOT TRUE THEN RETURN false; END IF;
    work := convert_from(assignment_bytes,'UTF8')::jsonb;
    encoded := convert_from(intent_bytes,'UTF8')::jsonb;
    owner_resource := (work #>> '{selection,window,resource}')::uuid;
    commitment := sha256(convert_to('hubuum/warm-migration-assignment/v1','UTF8')
        || decode('00','hex') || assignment_bytes);
    IF work->'version' IS DISTINCT FROM '4'::jsonb OR work->>'action' IS DISTINCT FROM 'migrate_warm_history'
        OR work #>> '{history,incarnation}' IS DISTINCT FROM image::text
        OR work #>> '{history,deletion_revision}' IS DISTINCT FROM deletion::text
        OR work #>> '{history,authority_revision}' IS DISTINCT FROM history::text
        OR work #>> '{output,image}' IS DISTINCT FROM image::text
        OR (work->>'recheck_at')::timestamptz < cutoff
        OR encoded->'protocol' IS DISTINCT FROM '2'::jsonb
        OR jsonb_typeof(encoded->'filesystem') IS DISTINCT FROM 'object'
        OR encoded->'identity' IS DISTINCT FROM work #> '{output,location}'
        OR encoded #>> '{identity,destination}' IS DISTINCT FROM work #>> '{selection,replacement}'
        OR encoded->'incarnation' IS DISTINCT FROM to_jsonb(ARRAY(SELECT get_byte(uuid_send(image),i) FROM generate_series(0,15) i))
        OR encoded->'operation' IS DISTINCT FROM to_jsonb(ARRAY(SELECT get_byte(uuid_send((encoded #>> '{identity,attempt}')::uuid),i) FROM generate_series(0,15) i))
        OR encoded->'request_commitment' IS DISTINCT FROM to_jsonb(ARRAY(SELECT get_byte(commitment,i) FROM generate_series(0,31) i))
        THEN RETURN false; END IF;
    PERFORM 1 FROM public.tasks t JOIN hubuum_control.task_execution_claims q
        ON q.task_id=t.id AND q.lease_token=t.lease_token
        WHERE t.id=task AND t.lease_token=lease AND q.incarnation=image AND q.revision=deletion
        AND t.logical_identity #>> '{subject,identity,identity}'=original_run::text
        AND t.kind='history_expiry' AND t.status IN ('validating','running')
        AND t.request_payload=work AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL
        AND t.execution_deadline_at AT TIME ZONE 'UTC'=original_deadline
        AND t.lease_expires_at > clock_timestamp() AT TIME ZONE 'UTC' FOR SHARE OF t NOWAIT;
    IF NOT FOUND THEN RETURN false; END IF;
    PERFORM 1 FROM hubuum_control.history_archive_catalogs c WHERE c.resource=owner_resource
        AND c.generation=(work->>'catalog_generation')::bigint FOR SHARE NOWAIT;
    IF NOT FOUND THEN RETURN false; END IF;
    SELECT * INTO prior FROM hubuum_control.history_warm_migration_attempts WHERE resource=owner_resource FOR UPDATE;
    IF FOUND THEN
        IF prior.published_generation IS NOT NULL OR prior.run<>original_run OR prior.assignment<>assignment_bytes OR prior.intent<>intent_bytes
            OR prior.task_deadline<>original_deadline THEN RETURN false; END IF;
        IF (prior.publication,prior.producer)<>(parent,child)
            AND EXISTS (SELECT 1 FROM hubuum_control.history_publication_producers p
                WHERE p.publication_id=prior.publication AND p.id=prior.producer AND NOT p.retired)
            THEN RETURN false; END IF;
        UPDATE hubuum_control.history_warm_migration_attempts SET publication=parent, producer=child
            WHERE run=original_run;
    ELSE
        IF (SELECT count(*)>=256 OR COALESCE(sum(octet_length(assignment)+octet_length(intent)),0)
            + octet_length(assignment_bytes)+octet_length(intent_bytes)>1073741824
            FROM hubuum_control.history_warm_migration_attempts) THEN RETURN false; END IF;
        SELECT array_agg((m #>> '{source,identity,version}')::uuid ORDER BY i) INTO original_versions
            FROM jsonb_array_elements(work->'members') WITH ORDINALITY AS members(m,i);
        INSERT INTO hubuum_control.history_warm_migration_attempts
            (run,resource,source,replacement,versions,assignment,intent,task_deadline,publication,producer)
            VALUES(original_run,owner_resource,(work #>> '{selection,source}')::uuid,
                (work #>> '{selection,replacement}')::uuid,original_versions,assignment_bytes,
                intent_bytes,original_deadline,parent,child);
    END IF;
    IF cutoff <= clock_timestamp() OR NOT EXISTS (SELECT 1 FROM public.tasks t
        WHERE t.id=task AND t.lease_expires_at > clock_timestamp() AT TIME ZONE 'UTC') THEN
        RAISE EXCEPTION 'Migration execution expired before reservation' USING ERRCODE='55000';
    END IF;
    RETURN true;
END $reserve$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reserve_migration(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,integer,uuid,uuid,timestamptz,timestamptz,bytea,bytea) FROM PUBLIC;

-- A retention purge can remove the old task before its output is reconciled.
-- Preserve that original run's exclusive right to the collection across a restart.
CREATE FUNCTION hubuum_control.check_migration_owner() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $owner$
BEGIN
    IF EXISTS (SELECT FROM hubuum_control.history_warm_migration_attempts m
        WHERE m.resource=(NEW.request_payload #>> '{selection,window,resource}')::uuid
        AND (NEW.logical_identity #>> '{subject,identity,identity}' IS DISTINCT FROM m.run::text
          OR NEW.request_payload IS DISTINCT FROM convert_from(m.assignment,'UTF8')::jsonb)) THEN
        RAISE EXCEPTION 'An unsettled migration still owns this collection' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END $owner$;
REVOKE ALL ON FUNCTION hubuum_control.check_migration_owner() FROM PUBLIC;
CREATE TRIGGER check_migration_owner BEFORE INSERT OR UPDATE OF status,kind,request_payload,logical_identity ON public.tasks
    FOR EACH ROW WHEN (NEW.kind='history_expiry' AND NEW.status IN ('queued','validating','running','waiting')
        AND NEW.request_payload->>'action'='migrate_warm_history')
    EXECUTE FUNCTION hubuum_control.check_migration_owner();

-- Older polls leave the migration source unset and retain their original eligibility.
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
                        AND t.task_checkpoint::JSONB->'version'='1'::JSONB)))
                    OR (t.kind='history_expiry'
                        AND t.request_payload->'version'='4'::JSONB
                        AND t.request_payload->>'action'='migrate_warm_history'
                        AND nullif(current_setting('hubuum.history_warm_migration_source', TRUE),'')=(t.request_payload #>> '{selection,source}')
                        AND nullif(current_setting('hubuum.history_warm_archive_destination', TRUE),'')=(t.request_payload #>> '{selection,replacement}')
                        AND (t.task_checkpoint IS NULL OR (
                            t.task_checkpoint::JSONB->>'format'='hubuum.warm_migration_published'
                            AND t.task_checkpoint::JSONB->'version'='1'::JSONB)))
                    OR (t.kind='history_expiry'
                        AND nullif(current_setting('hubuum.history_warm_archive_destination', TRUE),'')=(t.request_payload #>> '{sample,destination}')
                        AND t.request_payload->'version'='3'::JSONB
                        AND t.request_payload->>'action'='archive_selected_warm_history'
                        AND (t.task_checkpoint IS NULL OR (
                            t.task_checkpoint::JSONB->>'format'='hubuum.history_archive_published'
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

-- Bind the current reader location to the immutable hot-row retirement. Erasure
-- of that separately protected authorization row also removes its successor.
CREATE TABLE hubuum_control.history_archive_migrated_custody (
    resource uuid NOT NULL, version uuid NOT NULL,
    receipt jsonb NOT NULL CHECK (octet_length(receipt::text)<=4096),
    PRIMARY KEY(resource,version),
    FOREIGN KEY(resource,version) REFERENCES hubuum_control.history_archive_retired_sources(resource_uuid,version_uuid) ON DELETE CASCADE
);
REVOKE ALL ON hubuum_control.history_archive_migrated_custody FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_finish_migration(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, epoch bigint, execution_deadline timestamptz,
    task integer, lease uuid, original_run uuid, cutoff timestamptz, digest bytea,
    response bytea, reference jsonb, checkpoint text) RETURNS bigint
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $finish$
DECLARE
    held hubuum_control.history_warm_migration_attempts%ROWTYPE;
    work jsonb; selected jsonb; previous jsonb; version_id uuid; origin_record record; new_custody jsonb;
    requested bigint; recorded integer; original_checkpoint text;
BEGIN
    IF cutoff<=clock_timestamp() OR cutoff>execution_deadline OR octet_length(response)<>32
        OR octet_length(digest)<>32 OR octet_length(checkpoint)>8192
        OR hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,epoch) IS NOT TRUE
        THEN RETURN NULL; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT * INTO held FROM hubuum_control.history_warm_migration_attempts m
        WHERE m.run=original_run AND m.publication=parent AND m.producer=child
        AND m.intent_digest=digest AND m.task_deadline>=cutoff FOR UPDATE;
    IF NOT FOUND THEN RETURN NULL; END IF;
    work:=convert_from(held.assignment,'UTF8')::jsonb;
    requested:=(work->>'catalog_generation')::bigint+1;
    SELECT t.task_checkpoint INTO original_checkpoint FROM public.tasks t JOIN hubuum_control.task_execution_claims q
        ON q.task_id=t.id AND q.lease_token=t.lease_token
        WHERE t.id=task AND t.lease_token=lease AND q.incarnation=image AND q.revision=deletion
        AND t.logical_identity #>> '{subject,identity,identity}'=original_run::text
        AND t.kind='history_expiry' AND t.status IN ('validating','running')
        AND t.request_payload=work AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL
        AND t.execution_deadline_at AT TIME ZONE 'UTC'=held.task_deadline
        AND t.lease_expires_at > clock_timestamp() AT TIME ZONE 'UTC' FOR SHARE OF t NOWAIT;
    IF NOT FOUND OR work #>> '{history,incarnation}' IS DISTINCT FROM image::text
        OR work #>> '{history,deletion_revision}' IS DISTINCT FROM deletion::text
        OR work #>> '{history,authority_revision}' IS DISTINCT FROM history::text
        OR cutoff>(work->>'recheck_at')::timestamptz
        OR checkpoint::jsonb IS DISTINCT FROM jsonb_build_object('format','hubuum.warm_migration_published','version',1,
            'data',jsonb_build_object('review',work->'review','source_generation',work->'catalog_generation',
                'location',work #> '{output,location}','members',cardinality(held.versions)))
        OR reference->'identity' IS DISTINCT FROM work #> '{output,location}'
        OR jsonb_typeof(reference->'manifest_digest') IS DISTINCT FROM 'array'
        OR jsonb_array_length(reference->'manifest_digest') IS DISTINCT FROM 32
        OR work #> '{output,publication_commitment}' IS DISTINCT FROM
            to_jsonb(ARRAY(SELECT get_byte(sha256(response),i) FROM generate_series(0,31) i))
        THEN RETURN NULL; END IF;
    IF held.published_generation IS NOT NULL THEN
        IF held.published_reference=reference AND held.published_generation=requested
            AND original_checkpoint::jsonb=checkpoint::jsonb THEN RETURN requested; END IF;
        RETURN NULL;
    END IF;
    -- The complete adapter validates every descriptor against the old catalog
    -- under its lock, writes the new packed or JSON catalog, and retains each
    -- displacement. Only a change in this same transaction may take custody.
    IF original_checkpoint IS NOT NULL OR NOT EXISTS (
        SELECT FROM hubuum_control.history_archive_catalogs c WHERE c.resource=held.resource
          AND c.generation=requested AND c.xmin=pg_current_xact_id()::xid)
        OR NOT EXISTS (SELECT FROM public.system_maintenance WHERE id=1 AND state='normal')
        OR public.hubuum_deletion_execution_allowed() IS NOT TRUE THEN RETURN NULL; END IF;
    FOR selected IN SELECT member->'source' FROM jsonb_array_elements(work->'members') AS m(member) LOOP
        version_id:=(selected #>> '{identity,version}')::uuid;
        previous:=selected->'location';
        IF NOT EXISTS (SELECT FROM hubuum_control.history_archive_reclaimed_pins p
            WHERE p.resource=held.resource AND p.version=version_id AND p.destination=held.source
              AND p.artifact=(previous #>> '{identity,artifact}')::uuid
              AND p.attempt=(previous #>> '{identity,attempt}')::uuid
              AND p.object_version=(previous #>> '{identity,version}')::uuid
              AND previous->'manifest_digest'=to_jsonb(ARRAY(SELECT get_byte(p.manifest_digest,i) FROM generate_series(0,31) i)))
            THEN RAISE EXCEPTION 'Migration lost an original physical location' USING ERRCODE='55000'; END IF;
        SELECT s.publication_id, s.material, h.record,
            jsonb_build_object('identity', h.record #> '{manifest,location}', 'manifest_digest', h.record->'verified_digest') AS original,
            prior.receipt INTO origin_record
            FROM hubuum_control.history_archive_retired_sources s
            JOIN hubuum_control.history_archive_reconciled_handoffs h USING(publication_id)
            LEFT JOIN hubuum_control.history_archive_migrated_custody prior ON prior.resource=s.resource_uuid AND prior.version=s.version_uuid
            WHERE s.resource_uuid=held.resource AND s.version_uuid=version_id FOR SHARE OF s;
        IF FOUND THEN
            IF (origin_record.material->>'image')::uuid IS DISTINCT FROM image
                OR origin_record.material #> '{primary,authorization,identity}' IS DISTINCT FROM selected->'identity'
                OR origin_record.material #> '{primary,payload_digest}' IS DISTINCT FROM selected->'payload_digest'
                OR (origin_record.material #>> '{primary,valid_from}')::timestamptz IS DISTINCT FROM (selected->>'valid_from')::timestamptz
                OR (origin_record.material #>> '{primary,valid_to}')::timestamptz IS DISTINCT FROM (selected->>'valid_to')::timestamptz
                OR coalesce(origin_record.receipt->'location',origin_record.original) IS DISTINCT FROM previous
                OR (origin_record.receipt IS NOT NULL AND (origin_record.receipt->'original' IS DISTINCT FROM origin_record.original
                    OR (origin_record.receipt->>'generation')::bigint>=requested))
                THEN RAISE EXCEPTION 'Retired archive source differs from its original handoff' USING ERRCODE='55000'; END IF;
            new_custody:=jsonb_build_object('publication',origin_record.publication_id, 'identity',selected->'identity',
                'original',origin_record.original,'location',reference,'generation',requested,'run',original_run);
            INSERT INTO hubuum_control.history_archive_migrated_custody(resource,version,receipt) VALUES(held.resource,version_id,new_custody)
                ON CONFLICT (resource,version) DO UPDATE SET receipt=EXCLUDED.receipt;
        END IF;
    END LOOP;
    UPDATE hubuum_control.history_warm_migration_attempts SET published_reference=reference,published_generation=requested WHERE run=original_run;
    UPDATE public.tasks t SET task_checkpoint=checkpoint WHERE t.id=task AND t.lease_token=lease AND t.cancel_requested_at IS NULL
        AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC' AND clock_timestamp()<cutoff;
    GET DIAGNOSTICS recorded=ROW_COUNT;
    IF recorded<>1 THEN RAISE EXCEPTION 'Migration lease expired during catalog handoff' USING ERRCODE='55000'; END IF;
    RETURN requested;
END $finish$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_finish_migration(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,integer,uuid,uuid,timestamptz,bytea,bytea,jsonb,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_history_archive_retired_source(
    subject uuid, version uuid, registration uuid, ownership uuid, image uuid, revision bigint
) RETURNS TABLE(source jsonb, handoff jsonb)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE
        OR public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN; END IF;
    RETURN QUERY
    SELECT s.material, jsonb_build_object(
        'publication', h.publication_id, 'identity', h.record #> '{manifest,identity}',
        'valid_from', h.record #> '{manifest,valid_from}', 'valid_to', h.record #> '{manifest,valid_to}',
        'generation', h.record->'generation', 'authorization_digest', h.record #> '{manifest,authorization_digest}',
        'location', jsonb_build_object('identity',h.record #> '{manifest,location}','manifest_digest',h.record->'verified_digest')
    ) || CASE WHEN m.receipt IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('migration',m.receipt) END
    FROM hubuum_control.history_archive_retired_sources s
    JOIN hubuum_control.history_archive_source_retirements t USING(publication_id,removal_xid)
    JOIN hubuum_control.history_archive_reconciled_handoffs h USING(publication_id)
    LEFT JOIN hubuum_control.history_archive_migrated_custody m ON m.resource=s.resource_uuid AND m.version=s.version_uuid
    JOIN public.collections c ON c.id=(s.material #>> '{primary,authorization,collection}')::integer
        AND c.logical_identity #>> '{subject,identity,identity}'=subject::text
    WHERE s.resource_uuid=subject AND s.version_uuid=hubuum_history_archive_retired_source.version AND (s.material->>'image')::uuid=image
      AND h.record #> '{manifest,identity}' = s.material #> '{primary,authorization,identity}'
      AND (h.record->>'generation')::numeric = (h.record #>> '{manifest,generation}')::numeric + 1
      AND (
          (h.live_receipt IS NOT NULL AND h.record->>'live_producer' = h.record #>> '{manifest,execution,child}')
          OR (h.live_receipt IS NULL AND h.record #>> '{recovery,incarnation}' <> h.record #>> '{manifest,execution,history,incarnation}')
      )
      AND NOT EXISTS (
          SELECT 1 FROM public.collections_history v
          WHERE v.logical_identity #>> '{subject,identity,identity}'=subject::text AND (
              v.logical_identity #>> '{subject,version}'=hubuum_history_archive_retired_source.version::text OR (
                  v.valid_from < (s.material #>> '{primary,valid_to}')::timestamptz AND
                  (v.valid_to IS NULL OR (s.material #>> '{primary,valid_from}')::timestamptz < v.valid_to))));
END
$function$;

-- A new worker can recover the original clock before any new execution
-- admission. Only the worker that actually claimed this task can read the
-- receipt, including when the restored queue predates its first attempt.
CREATE FUNCTION public.hubuum_history_warm_migration_continuation(task_number integer, worker_lease uuid)
RETURNS TABLE(deadline timestamptz, generation bigint, reference jsonb)
LANGUAGE sql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $resume$
    SELECT m.task_deadline,m.published_generation,m.published_reference
    FROM public.tasks t JOIN hubuum_control.history_warm_migration_attempts m
        ON m.run=(t.logical_identity #>> '{subject,identity,identity}')::uuid
        AND convert_from(m.assignment,'UTF8')::jsonb=t.request_payload
    WHERE t.id=task_number AND t.kind='history_expiry' AND t.status='validating'
        AND t.lease_token=worker_lease AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
        AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL;
$resume$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_migration_continuation(integer,uuid) FROM PUBLIC;
