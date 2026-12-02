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
RETURNS TABLE(material jsonb, observations jsonb, observed_at timestamptz, budget_limited boolean, withdrawn boolean)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $resume$
DECLARE original jsonb; cutoff timestamptz; can_read boolean; bindings_match boolean; consumed bigint; checked_at timestamptz;
BEGIN
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive reader is unavailable' USING ERRCODE='55000';
    END IF;
    IF access_mode NOT IN ('inspect','reserve_read','withdraw') THEN
        RAISE EXCEPTION 'Invalid archive retrieval access mode' USING ERRCODE='22023';
    END IF;
    SELECT c.material,c.expires_at,c.retrieval_withdrawn INTO original,cutoff,withdrawn
        FROM hubuum_control.history_archive_captures c
        WHERE c.id=capture AND c.principal=actor AND (c.retrieval_withdrawn OR EXISTS (
            SELECT 1 FROM hubuum_control.archive_retrieval_consumers sub WHERE sub.capture_id=c.id))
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
    IF observations IS NULL THEN RETURN; END IF;
    IF bindings_match IS NOT TRUE THEN RAISE EXCEPTION 'Archive retrieval subscription changed' USING ERRCODE='55000'; END IF;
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
