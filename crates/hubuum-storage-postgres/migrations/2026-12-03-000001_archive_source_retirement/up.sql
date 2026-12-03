SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';

-- Existing owners predate this upgrade. Existing handoffs predate every
-- stamped admission, so only unstamped owners can still predate their cutover.
ALTER TABLE hubuum_control.history_publication_owners ADD COLUMN admitted_revision bigint;
ALTER TABLE hubuum_control.history_archive_reconciled_handoffs ADD COLUMN reader_cutoff bigint;

CREATE FUNCTION hubuum_control.stamp_history_reader_admission()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
BEGIN
    -- Ordinary admission has already incremented and locked this counter.
    SELECT admission_revision INTO STRICT NEW.admitted_revision
        FROM hubuum_control.history_publication_control WHERE id=1 FOR SHARE;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.stamp_history_reader_admission() FROM PUBLIC;
CREATE TRIGGER stamp_history_reader_admission BEFORE INSERT ON hubuum_control.history_publication_owners
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.stamp_history_reader_admission();

CREATE FUNCTION hubuum_control.stamp_archive_reader_cutoff()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
BEGIN
    -- A producer already owns its handoff locks. Retry on concurrent admission
    -- instead of waiting in reverse order. Mutating the counter also prevents a
    -- repeatable-read snapshot from entering later with a pre-handoff catalog.
    PERFORM 1 FROM hubuum_control.history_publication_control WHERE id=1 FOR UPDATE NOWAIT;
    UPDATE hubuum_control.history_publication_control SET admission_revision=admission_revision+1
        WHERE id=1 RETURNING admission_revision INTO STRICT NEW.reader_cutoff;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.stamp_archive_reader_cutoff() FROM PUBLIC;
CREATE TRIGGER stamp_archive_reader_cutoff BEFORE INSERT ON hubuum_control.history_archive_reconciled_handoffs
    FOR EACH ROW WHEN (NEW.record #>> '{manifest,movement}' IS NOT NULL)
    EXECUTE FUNCTION hubuum_control.stamp_archive_reader_cutoff();

-- The staged projection supplies the cutoff checked again by the native DELETE.
-- Bind it to the original worker's evidence even for an older runtime.
CREATE FUNCTION hubuum_control.guard_archive_retirement_window()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
DECLARE
    handoff jsonb;
    task_deadline timestamptz;
    cutoff timestamptz;
    reader_cutoff bigint;
    reviewed timestamptz := (NEW.material->>'selected_at')::timestamptz;
    recheck timestamptz := (NEW.material->>'recheck_at')::timestamptz;
BEGIN
    SELECT h.record, h.reader_cutoff INTO STRICT handoff, reader_cutoff
        FROM hubuum_control.history_archive_reconciled_handoffs h
        WHERE h.publication_id = NEW.publication_id;
    IF handoff #>> '{manifest,movement}' IS NULL THEN RETURN NEW; END IF;

    task_deadline := (handoff #>> '{manifest,movement,task_deadline}')::timestamptz;
    cutoff := least(task_deadline, (handoff #>> '{manifest,execution,deadline}')::timestamptz,
                    (handoff #>> '{manifest,available_until}')::timestamptz);
    IF task_deadline IS NULL OR handoff #>> '{manifest,available_until}' IS NULL
        OR (reviewed >= (handoff->>'reconciled_at')::timestamptz
            AND reviewed < recheck AND recheck <= cutoff AND clock_timestamp() < recheck) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive retirement requires a current review within the original movement window'
            USING ERRCODE = '55000';
    END IF;
    IF public.hubuum_history_producers_fenced(
        (handoff #>> '{manifest,execution,history,incarnation}')::uuid,
        (handoff #>> '{manifest,execution,history,deletion_revision}')::bigint) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive retirement requires an online history-aware fleet' USING ERRCODE = '55000';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.history_publication_owners
        WHERE admitted_revision IS NULL OR admitted_revision <= reader_cutoff) THEN
        RAISE EXCEPTION 'Archive retirement is waiting for readers admitted before handoff' USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.guard_archive_retirement_window() FROM PUBLIC;
CREATE TRIGGER guard_archive_retirement_window BEFORE INSERT ON hubuum_control.history_archive_retired_sources
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.guard_archive_retirement_window();

-- The queue is restorable independently of the physical removal receipt.
-- Verify both under the current worker lease before reporting completion.
CREATE FUNCTION public.hubuum_history_warm_source_retired(task_number integer, worker_lease uuid)
RETURNS boolean LANGUAGE sql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT EXISTS (
        SELECT 1 FROM public.tasks t
        JOIN hubuum_control.history_archive_reconciled_handoffs h
          ON h.record #>> '{manifest,movement,run}' = t.logical_identity #>> '{subject,identity,identity}'
         AND h.record #>> '{manifest,movement,task}' = t.id::text
         AND h.record #> '{manifest,movement,assignment}' = t.request_payload
        JOIN hubuum_control.history_archive_source_retirements r ON r.publication_id=h.publication_id
        WHERE t.id=task_number AND t.kind='history_expiry' AND t.status IN ('validating','running')
          AND t.request_payload->>'action'='archive_selected_warm_history'
          AND t.request_payload->'version'='3'::jsonb AND t.deleted_at IS NULL
          AND t.cancel_requested_at IS NULL AND t.lease_token=worker_lease
          AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
          AND t.execution_deadline_at>clock_timestamp() AT TIME ZONE 'UTC'
          AND r.resource_uuid::text=t.request_payload #>> '{sample,target,resource}'
          AND r.version_uuid::text=t.request_payload #>> '{sample,target,version}'
          AND r.policy=t.request_payload #> '{sample,policy}'
          AND NOT EXISTS (SELECT 1 FROM public.collections_history v
              WHERE v.logical_identity #>> '{subject,identity,identity}'=r.resource_uuid::text
                AND v.logical_identity #>> '{subject,version}'=r.version_uuid::text)
    );
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_source_retired(integer,uuid) FROM PUBLIC;

-- A wait clock belongs to its token. A credential change can refresh updated_at
-- without restarting the wait. Existing movements start from their last update.
ALTER TABLE public.tasks DROP CONSTRAINT archive_wait_original_capture; -- hubuum-compat: reviewed-offline-drop
CREATE TRIGGER clock_warm_archive_wait BEFORE INSERT OR UPDATE OF kind,status,wait_token
    ON public.tasks FOR EACH ROW WHEN (NEW.kind='history_expiry' AND
        (NEW.status <> 'waiting' OR NEW.request_payload->>'action'='archive_selected_warm_history'))
    EXECUTE FUNCTION hubuum_control.clock_archive_task_wait();
UPDATE public.tasks SET archive_wait_started_at=updated_at WHERE kind='history_expiry'
    AND status='waiting' AND request_payload->>'action'='archive_selected_warm_history';
ALTER TABLE public.tasks ADD CONSTRAINT archive_wait_original_capture CHECK (
    ((status='waiting' AND (kind='archive_query' OR (kind='history_expiry' AND
        coalesce(request_payload->>'action'='archive_selected_warm_history',false)))) =
        (archive_wait_started_at IS NOT NULL))
    AND (kind<>'archive_query' OR task_checkpoint IS NULL OR
    ((logical_identity #>> '{subject,identity,identity}') IS NOT NULL AND task_checkpoint::jsonb =
      jsonb_build_object('format','hubuum.archive_retrieval','version',1,'data',
        jsonb_build_object('capture',logical_identity #>> '{subject,identity,identity}'))))
) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT archive_wait_original_capture;
CREATE INDEX tasks_due_warm_archive_waits ON public.tasks
    ((request_payload #>> '{sample,destination}'),archive_wait_started_at,id)
    WHERE kind='history_expiry' AND status='waiting' AND deleted_at IS NULL
      AND request_payload->>'action'='archive_selected_warm_history'; -- hubuum-compat: bounded-transactional-index

-- A replacement worker can check retained bytes at its assigned filesystem.
-- Offline recovery identity and producer ownership stay inside protected storage.
CREATE FUNCTION public.hubuum_history_warm_retirement_publication(
    task_number integer, worker_lease uuid, registration uuid, ownership uuid, image uuid, revision bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE publication jsonb;
BEGIN
    IF public.hubuum_application_execution_allowed(registration,ownership,image,revision) IS NOT TRUE
        OR public.hubuum_history_read_authority(registration,ownership,FALSE) IS DISTINCT FROM 1
        OR public.hubuum_task_execution_claim_allowed(task_number,worker_lease) IS NOT TRUE THEN
        RETURN NULL;
    END IF;
    SELECT h.record - 'isolation' INTO STRICT publication
      FROM public.tasks t JOIN hubuum_control.history_archive_reconciled_handoffs h
        ON h.record #>> '{manifest,movement,run}'=t.logical_identity #>> '{subject,identity,identity}'
       AND h.record #>> '{manifest,movement,task}'=t.id::text
       AND h.record #> '{manifest,movement,assignment}'=t.request_payload
     WHERE t.id=task_number AND t.kind='history_expiry' AND t.status IN ('validating','running')
       AND t.lease_token=worker_lease AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL
       AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
       AND t.execution_deadline_at>clock_timestamp() AT TIME ZONE 'UTC'
       AND t.request_payload->>'action'='archive_selected_warm_history'
       AND t.task_checkpoint::jsonb = jsonb_build_object(
           'format','hubuum.history_archive_published','version',1,'data',jsonb_build_object(
               'target',t.request_payload #> '{sample,target}', 'location',t.request_payload->'location',
               'policy',t.request_payload #> '{sample,policy}'))
       AND (h.record #>> '{manifest,movement,task_deadline}')::timestamptz>clock_timestamp()
       AND (h.record #>> '{manifest,execution,deadline}')::timestamptz>clock_timestamp()
       AND (h.record #>> '{manifest,available_until}')::timestamptz>clock_timestamp()
       AND h.record #>> '{manifest,execution,history,incarnation}'=image::text
       AND public.hubuum_history_archive_resource_available((h.record #>> '{manifest,identity,resource}')::uuid)
       AND NOT EXISTS (SELECT 1 FROM hubuum_control.history_publication_owners p
            WHERE p.admitted_revision IS NULL OR p.admitted_revision <= h.reader_cutoff)
     LIMIT 2;
    RETURN publication;
EXCEPTION WHEN NO_DATA_FOUND THEN RETURN NULL;
END $function$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_retirement_publication(integer,uuid,uuid,uuid,uuid,bigint) FROM PUBLIC;

-- The worker reopens the immutable file outside this transaction. Bind its
-- original issuer response and canonical row to the leased handoff before
-- touching either the protected read projection or the physical source.
CREATE FUNCTION public.hubuum_history_retire_warm_source(
    task_number integer, worker_lease uuid, registration uuid, ownership uuid, image uuid, revision bigint,
    provider_response bytea, captured_row bytea, projection jsonb)
RETURNS boolean LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE handoff jsonb; manifest jsonb; original json; payload jsonb; source public.collections_history%ROWTYPE;
    resource uuid; version_id uuid; publication uuid; payload_hash bytea; issuer_hash bytea; source_hash bytea;
BEGIN
    IF octet_length(provider_response)<>32 OR octet_length(captured_row)>4194304
        OR octet_length(projection::text)>8192 THEN RETURN FALSE; END IF;
    -- Serialize cancellation, lease replacement and completion through the same task row.
    PERFORM 1 FROM public.tasks t WHERE t.id=task_number AND t.lease_token=worker_lease FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    handoff := public.hubuum_history_warm_retirement_publication(task_number,worker_lease,registration,ownership,image,revision);
    IF handoff IS NULL THEN RETURN FALSE; END IF;
    manifest := handoff->'manifest';
    issuer_hash := sha256(provider_response);
    source_hash := sha256(captured_row);
    IF manifest->'live_publication_commitment' IS DISTINCT FROM
            (SELECT jsonb_agg(get_byte(issuer_hash,i) ORDER BY i) FROM generate_series(0,31) i)
        OR manifest->'source_digest' IS DISTINCT FROM
            (SELECT jsonb_agg(get_byte(source_hash,i) ORDER BY i) FROM generate_series(0,31) i)
        THEN RETURN FALSE; END IF;
    resource := (manifest #>> '{identity,resource}')::uuid;
    version_id := (manifest #>> '{identity,version}')::uuid;
    publication := (manifest #>> '{execution,parent}')::uuid;
    original := convert_from(captured_row,'UTF8')::json;
    payload := (original->'payload')::jsonb;
    -- json preserves the original canonical payload spelling for the Rust digest.
    payload_hash := sha256(convert_to((original->'payload')::text,'UTF8'));
    SELECT h.* INTO STRICT source FROM public.collections_history h
      WHERE h.logical_identity #>> '{subject,identity,identity}'=resource::text
        AND h.logical_identity #>> '{subject,version}'=version_id::text FOR UPDATE;
    IF source.op='D' OR source.valid_to IS NULL
        OR source.valid_from IS DISTINCT FROM (original->>'valid_from')::timestamptz
        OR source.valid_to IS DISTINCT FROM (original->>'valid_to')::timestamptz
        OR source.id IS DISTINCT FROM (payload->>'id')::integer OR source.name IS DISTINCT FROM payload->>'name'
        OR source.description IS DISTINCT FROM payload->>'description'
        OR source.parent_collection_id IS DISTINCT FROM (payload->>'parent_collection_id')::integer
        OR source.revision IS DISTINCT FROM (payload->>'revision')::bigint
        OR source.logical_identity IS DISTINCT FROM payload->'logical_identity'
        OR source.created_at IS DISTINCT FROM ((payload->>'created_at')::timestamptz AT TIME ZONE 'UTC')
        OR source.updated_at IS DISTINCT FROM ((payload->>'updated_at')::timestamptz AT TIME ZONE 'UTC')
        OR projection #> '{primary,payload_digest}' IS DISTINCT FROM
            (SELECT jsonb_agg(get_byte(payload_hash,i) ORDER BY i) FROM generate_series(0,31) i)
        THEN RETURN FALSE; END IF;
    -- The adapter decoded the locked catalog and checked the source descriptor.
    -- The stage and DELETE triggers recheck its generation, policy, dependency,
    -- reader cutoff, original assignment, authorization and source attribution.
    INSERT INTO hubuum_control.history_archive_retired_sources
        (resource_uuid,version_uuid,publication_id,material,history_id)
        VALUES(resource,version_id,publication,projection,source.history_id);
    DELETE FROM public.collections_history WHERE history_id=source.history_id;
    IF NOT FOUND OR public.hubuum_history_warm_source_retired(task_number,worker_lease) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive source retirement lost its worker or receipt' USING ERRCODE='55000';
    END IF;
    RETURN TRUE;
END $function$;
REVOKE ALL ON FUNCTION public.hubuum_history_retire_warm_source(integer,uuid,uuid,uuid,uuid,bigint,bytea,bytea,jsonb) FROM PUBLIC;

-- A worker leases tickets only for the immutable destination it can observe.
CREATE INDEX archive_retrieval_destination_due ON hubuum_control.archive_retrieval_attempts
    (incarnation,deletion_revision,(location #>> '{identity,destination}'),due_at,id)
    WHERE due_at IS NOT NULL AND poll_count < 672; -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION public.hubuum_history_archive_claim_destination_poll(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz, destination uuid)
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
        WHERE a.incarnation=image AND a.deletion_revision=deletion AND a.location #>> '{identity,destination}' = destination::text
            AND a.due_at <= observed AND a.poll_count < 672
            AND (a.poll_until IS NULL OR a.poll_until <= observed)
        ORDER BY a.due_at,a.id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF FOUND THEN
        RETURN QUERY UPDATE hubuum_control.archive_retrieval_attempts a SET
            poll_worker=child,poll_token=gen_random_uuid(),poll_until=observed+interval '2 minutes',poll_count=poll_count+1
            WHERE a.id=selected RETURNING a.id,a.poll_token,a.location,a.ordinal,a.physical_identity,a.block_bytes,a.ticket;
    END IF;
END $claim$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_claim_destination_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid) FROM PUBLIC;
