SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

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
