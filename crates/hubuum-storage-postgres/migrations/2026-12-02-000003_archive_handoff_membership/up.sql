SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
CREATE INDEX history_archive_handoff_membership
    ON hubuum_control.history_archive_reconciled_handoffs
    (((record #>> '{manifest,identity,resource}')::uuid), ((record #>> '{manifest,identity,version}')::uuid),
     ((record->>'generation')::bigint) DESC, publication_id DESC); -- hubuum-compat: bounded-transactional-index

-- A restored queue row may predate its first claim. Its real next claim can
-- recover the settled assignment without creating another artifact attempt.
CREATE INDEX history_archive_handoff_task ON hubuum_control.history_archive_reconciled_handoffs
    ((record #>> '{manifest,movement,run}')) WHERE record #>> '{manifest,movement,run}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION public.hubuum_history_warm_claim_deadline(task_number integer, worker_lease uuid)
RETURNS timestamptz LANGUAGE sql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT min(least(coalesce((h.record #>> '{manifest,movement,task_deadline}')::timestamptz,
                              (h.record #>> '{manifest,captured_at}')::timestamptz),
                     (h.record #>> '{manifest,execution,deadline}')::timestamptz,
                     (h.record #>> '{manifest,available_until}')::timestamptz))
    FROM public.tasks t JOIN hubuum_control.history_archive_reconciled_handoffs h
        ON h.record #>> '{manifest,movement,run}'=t.logical_identity #>> '{subject,identity,identity}'
       AND h.record #>> '{manifest,movement,task}'=t.id::text
       AND h.record #> '{manifest,movement,assignment}'=t.request_payload
    WHERE t.id=task_number AND t.kind='history_expiry' AND t.status='validating'
      AND t.lease_token=worker_lease AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
      AND t.cancel_requested_at IS NULL AND h.record #>> '{manifest,execution,deadline}' IS NOT NULL;
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_claim_deadline(integer,uuid) FROM PUBLIC;

-- Record physical removal without retaining a collection name or payload.
CREATE TABLE hubuum_control.history_archive_source_retirements (
    publication_id UUID PRIMARY KEY REFERENCES hubuum_control.history_archive_reconciled_handoffs,
    resource_uuid UUID NOT NULL,
    version_uuid UUID NOT NULL,
    removal_xid XID8 NOT NULL,
    policy JSONB NOT NULL,
    retired_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(publication_id, removal_xid)
);
REVOKE ALL ON hubuum_control.history_archive_source_retirements FROM PUBLIC;
-- Built on the new, empty receipt table before the trigger can insert rows.
CREATE INDEX history_archive_latest_source_retirement
    ON hubuum_control.history_archive_source_retirements(resource_uuid, version_uuid, retired_at DESC, publication_id DESC); -- hubuum-compat: bounded-transactional-index

-- Erase original authorization and mutation attribution together.
CREATE TABLE hubuum_control.history_archive_retired_sources (
    resource_uuid UUID NOT NULL,
    version_uuid UUID NOT NULL,
    publication_id UUID NOT NULL UNIQUE,
    history_id BIGINT NOT NULL,
    op VARCHAR NOT NULL,
    actor_kind TEXT,
    actor_id INTEGER,
    initiator_user_id INTEGER,
    task_id INTEGER,
    removal_xid XID8 NOT NULL,
    material JSONB NOT NULL,
    UNIQUE(history_id, removal_xid),
    FOREIGN KEY(publication_id, removal_xid)
        REFERENCES hubuum_control.history_archive_source_retirements(publication_id, removal_xid)
        DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (resource_uuid, version_uuid),
    CHECK (jsonb_typeof(material) = 'object' AND octet_length(material::text) <= 8192
        AND (material->>'publication')::uuid IS NOT DISTINCT FROM publication_id
        AND (material #>> '{primary,authorization,identity,resource}')::uuid IS NOT DISTINCT FROM resource_uuid
        AND (material #>> '{primary,authorization,identity,version}')::uuid IS NOT DISTINCT FROM version_uuid)
);
REVOKE ALL ON hubuum_control.history_archive_retired_sources FROM PUBLIC;

CREATE FUNCTION hubuum_control.stage_collection_archive_removal()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
DECLARE manifest JSONB; history_fence JSONB; policy JSONB; reference JSONB; assignment JSONB;
    original_cutoff TIMESTAMPTZ;
BEGIN
    IF TG_OP='UPDATE' THEN RAISE EXCEPTION 'Retired archive source is immutable'; END IF;
    SELECT h.record->'manifest' INTO STRICT manifest
      FROM hubuum_control.history_archive_reconciled_handoffs h WHERE h.publication_id=NEW.publication_id;
    history_fence := manifest #> '{execution,history}';
    -- Pin the same lock order used by lifecycle policy, hold and expiry commits.
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1
        AND material->>'revision'=history_fence->>'deletion_revision' FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive removal deletion authority changed'; END IF;
    PERFORM 1 FROM hubuum_control.application_control WHERE id=1
        AND incarnation=(history_fence->>'incarnation')::uuid FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive removal application incarnation changed'; END IF;
    reference := NEW.material->'policy';
    assignment := manifest #> '{movement,assignment}';
    IF assignment IS NOT NULL THEN
        original_cutoff := (assignment->>'recheck_at')::timestamptz;
        IF assignment #> '{sample,policy}' IS DISTINCT FROM reference
            OR assignment->'fence' IS DISTINCT FROM history_fence
            OR assignment->'location' IS DISTINCT FROM manifest->'location'
            OR assignment #> '{sample,target}' IS DISTINCT FROM manifest->'identity'
            OR ((NEW.material->>'selected_at')::timestamptz >= (assignment->>'selected_at')::timestamptz) IS NOT TRUE
            OR (original_cutoff IS NOT NULL AND
                ((NEW.material->>'recheck_at')::timestamptz <= original_cutoff) IS NOT TRUE) THEN
            RAISE EXCEPTION 'Archive removal differs from the original movement assignment';
        END IF;
    END IF;
    SELECT (c.material #> '{authority,policies}')->((reference->>'revision')::integer - 1)
        INTO policy FROM hubuum_control.history_lifecycle_control c WHERE id=1
        AND authority_revision=(history_fence->>'authority_revision')::bigint FOR SHARE;
    IF NOT FOUND OR policy IS NULL OR policy->>'revision' IS DISTINCT FROM reference->>'revision'
        OR policy #>> '{proposal,family}' IS DISTINCT FROM 'collection'
        OR reference #>> '{key,family}' IS DISTINCT FROM 'collection'
        OR policy #> '{proposal,scope}' IS DISTINCT FROM reference #> '{key,scope}'
        OR (reference #> '{key,scope}' IN (jsonb_build_object('kind','deployment'),
            jsonb_build_object('kind','collection','identity',NEW.resource_uuid))) IS NOT TRUE
        OR policy #>> '{proposal,warm_archive,kind}' IS DISTINCT FROM 'archive'
        OR policy #>> '{proposal,warm_archive,destination}' IS DISTINCT FROM manifest #>> '{location,destination}'
        OR public.hubuum_history_archive_resource_available(NEW.resource_uuid) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive removal lifecycle authority changed';
    END IF;
    PERFORM 1 FROM hubuum_control.history_archive_catalogs WHERE resource=NEW.resource_uuid
        AND generation=(NEW.material->>'catalog_generation')::bigint FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive removal catalog changed'; END IF;
    -- Read attribution from the native row. The confirmation trigger compares it
    -- with the row actually removed, including legacy NULLs.
    SELECT h.op, h.actor_kind, h.actor_id, h.initiator_user_id, h.task_id
      INTO STRICT NEW.op, NEW.actor_kind, NEW.actor_id, NEW.initiator_user_id, NEW.task_id
      FROM public.collections_history h WHERE h.history_id=NEW.history_id;
    NEW.removal_xid := pg_current_xact_id();
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.stage_collection_archive_removal() FROM PUBLIC;
CREATE TRIGGER stage_collection_archive_removal BEFORE INSERT OR UPDATE ON hubuum_control.history_archive_retired_sources
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.stage_collection_archive_removal();

-- Only a removal of the exact, pre-staged row in this transaction confirms
-- custody. Ordinary expiry/restore deletes perform one indexed lookup. They
-- cannot create a retirement, even if a matching catalog entry exists.
CREATE FUNCTION hubuum_control.confirm_collection_archive_removal()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE staged hubuum_control.history_archive_retired_sources%ROWTYPE;
BEGIN
    SELECT * INTO staged FROM hubuum_control.history_archive_retired_sources
        WHERE history_id=OLD.history_id AND removal_xid=pg_current_xact_id();
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF OLD.valid_to IS NULL OR OLD.op='D'
        OR staged.resource_uuid::text IS DISTINCT FROM OLD.logical_identity #>> '{subject,identity,identity}'
        OR staged.version_uuid::text IS DISTINCT FROM OLD.logical_identity #>> '{subject,version}'
        OR OLD.id IS DISTINCT FROM (staged.material #>> '{primary,authorization,collection}')::integer
        OR OLD.name IS DISTINCT FROM staged.material #>> '{primary,authorization,name}'
        OR OLD.valid_from IS DISTINCT FROM (staged.material #>> '{primary,valid_from}')::timestamptz
        OR OLD.valid_to IS DISTINCT FROM (staged.material #>> '{primary,valid_to}')::timestamptz THEN
        RAISE EXCEPTION 'Removed history differs from the staged archive source';
    END IF;
    IF (staged.op, staged.actor_kind, staged.actor_id, staged.initiator_user_id, staged.task_id)
        IS DISTINCT FROM (OLD.op, OLD.actor_kind, OLD.actor_id, OLD.initiator_user_id, OLD.task_id) THEN
        RAISE EXCEPTION 'History mutation attribution changed before archive removal';
    END IF;
    IF (clock_timestamp() >= (staged.material->>'selected_at')::timestamptz) IS NOT TRUE
        OR clock_timestamp() >= (staged.material->>'recheck_at')::timestamptz
        OR public.hubuum_history_expiry_dependency('collection',OLD.logical_identity) IS NOT FALSE THEN
        RAISE EXCEPTION 'Archive removal requires a new retention or dependency review';
    END IF;
    INSERT INTO hubuum_control.history_archive_source_retirements(publication_id,resource_uuid,version_uuid,removal_xid,policy)
        SELECT h.publication_id, staged.resource_uuid, staged.version_uuid, staged.removal_xid, staged.material->'policy' FROM hubuum_control.history_archive_reconciled_handoffs h
        WHERE h.publication_id=staged.publication_id
          AND h.record #> '{manifest,identity}' = staged.material #> '{primary,authorization,identity}'
          AND (h.record #>> '{manifest,valid_from}')::timestamptz=OLD.valid_from
          AND (h.record #>> '{manifest,valid_to}')::timestamptz=OLD.valid_to
          AND h.record #>> '{manifest,execution,history,incarnation}'=staged.material->>'image';
    IF NOT FOUND THEN RAISE EXCEPTION 'Removed history differs from the settled handoff'; END IF;
    RETURN NULL;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.confirm_collection_archive_removal() FROM PUBLIC;
CREATE TRIGGER confirm_collection_archive_removal AFTER DELETE ON public.collections_history
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.confirm_collection_archive_removal();

CREATE FUNCTION public.hubuum_history_archive_retired_source(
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
    ) FROM hubuum_control.history_archive_retired_sources s
    JOIN hubuum_control.history_archive_source_retirements t USING(publication_id,removal_xid)
    JOIN hubuum_control.history_archive_reconciled_handoffs h USING(publication_id)
    JOIN public.collections c ON c.id=(s.material #>> '{primary,authorization,collection}')::integer
        AND c.logical_identity #>> '{subject,identity,identity}'=subject::text
    WHERE s.resource_uuid=subject AND s.version_uuid=version AND (s.material->>'image')::uuid=image
      AND h.record #> '{manifest,identity}' = s.material #> '{primary,authorization,identity}'
      AND (h.record->>'generation')::numeric = (h.record #>> '{manifest,generation}')::numeric + 1
      AND (
          (h.live_receipt IS NOT NULL AND h.record->>'live_producer' = h.record #>> '{manifest,execution,child}')
          OR (h.live_receipt IS NULL AND h.record #>> '{recovery,incarnation}' <> h.record #>> '{manifest,execution,history,incarnation}')
      )
      AND NOT EXISTS (
          SELECT 1 FROM public.collections_history v
          WHERE v.logical_identity #>> '{subject,identity,identity}'=subject::text AND (
              v.logical_identity #>> '{subject,version}'=version::text OR (
                  v.valid_from < (s.material #>> '{primary,valid_to}')::timestamptz AND
                  (v.valid_to IS NULL OR (s.material #>> '{primary,valid_from}')::timestamptz < v.valid_to))));
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_retired_source(uuid,uuid,uuid,uuid,uuid,bigint) FROM PUBLIC;

-- Traversal positions are disposable hints. Membership is rechecked at task
-- admission. An allocation ID never establishes that all older rows committed.
CREATE TABLE hubuum_control.history_warm_scan (
    destination UUID PRIMARY KEY, image UUID NOT NULL,
    after_id BIGINT NOT NULL CHECK (after_id >= 0),
    through_id BIGINT NOT NULL CHECK (after_id <= through_id)
);
REVOKE ALL ON hubuum_control.history_warm_scan FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_warm_scan_page(
    dest uuid, page_size integer, registration uuid, ownership uuid, image_id uuid, revision bigint
) RETURNS SETOF bigint
LANGUAGE plpgsql VOLATILE STRICT ROWS 4 SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE cursor_row hubuum_control.history_warm_scan; positions bigint[];
BEGIN
    IF page_size NOT BETWEEN 1 AND 4 THEN RAISE EXCEPTION 'Invalid warm archive page size'; END IF;
    IF public.hubuum_application_execution_allowed(registration,ownership,image_id,revision) IS NOT TRUE
        OR public.hubuum_history_read_authority(registration,ownership,FALSE) IS DISTINCT FROM 1 THEN
        RAISE EXCEPTION 'Warm archive discovery requires a current online runtime' USING ERRCODE='55000';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM hubuum_control.history_lifecycle_control c,
        LATERAL jsonb_array_elements(c.material #> '{authority,policies}') p
        WHERE p #>> '{proposal,warm_archive,destination}'=dest::text) THEN RETURN; END IF;

    -- Serialize replicas sharing this destination. Reset the traversal after
    -- image replacement even when the new history has lower allocated IDs.
    INSERT INTO hubuum_control.history_warm_scan AS s VALUES(dest,image_id,0,0)
        ON CONFLICT(destination) DO UPDATE SET image=EXCLUDED.image,
            after_id=CASE WHEN s.image=EXCLUDED.image THEN s.after_id ELSE 0 END,
            through_id=CASE WHEN s.image=EXCLUDED.image THEN s.through_id ELSE 0 END
        RETURNING * INTO cursor_row;
    IF cursor_row.through_id=0 THEN
        SELECT coalesce(max(h.history_id),0) INTO cursor_row.through_id FROM public.collections_history h;
    END IF;
    SELECT array_agg(page.history_id ORDER BY page.history_id) INTO positions
        FROM (SELECT h.history_id FROM public.collections_history h
              WHERE h.history_id>cursor_row.after_id AND h.history_id<=cursor_row.through_id
              ORDER BY h.history_id LIMIT page_size) page;
    IF positions IS NULL OR cardinality(positions)<page_size OR positions[cardinality(positions)]=cursor_row.through_id THEN
        DELETE FROM hubuum_control.history_warm_scan WHERE destination=dest;
    ELSE
        UPDATE hubuum_control.history_warm_scan SET after_id=positions[cardinality(positions)], through_id=cursor_row.through_id
            WHERE destination=dest;
    END IF;
    RETURN QUERY SELECT unnest(positions);
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_scan_page(uuid,integer,uuid,uuid,uuid,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_history_archive_capture_save(replacement jsonb, expected_work bigint,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE target uuid := (replacement->>'id')::uuid; encoded integer := octet_length(replacement::text)+64;
    counter hubuum_control.history_archive_capture_capacity%ROWTYPE; expired record;
BEGIN
    IF NOT public.hubuum_archive_history_entry(registration,ownership,image,revision)
        OR (replacement #>> '{fence,incarnation}')::uuid<>image OR (replacement #>> '{fence,revision}')::bigint<>revision
        OR (replacement->>'runtime')::uuid<>registration THEN RETURN FALSE; END IF;
    IF expected_work IS NOT NULL THEN
        UPDATE hubuum_control.history_archive_captures SET material=replacement
            WHERE id=target AND principal=(replacement->>'principal')::uuid AND expires_at>clock_timestamp()
            AND material-'reserved_read_bytes'=replacement-'reserved_read_bytes'
            AND (material->>'reserved_read_bytes')::bigint=expected_work
            AND (replacement->>'reserved_read_bytes')::bigint>=expected_work;
        RETURN FOUND;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||(replacement #>> '{selection,resource}'),0));
    IF COALESCE((SELECT generation FROM hubuum_control.history_archive_catalogs WHERE resource=(replacement #>> '{selection,resource}')::uuid),0)
        <>(replacement->>'generation')::bigint THEN RETURN FALSE; END IF;
    SELECT * INTO STRICT counter FROM hubuum_control.history_archive_capture_capacity WHERE id=1 FOR UPDATE;
    -- Select the batch once. Rescanning a locking subquery during DELETE can
    -- select more expired captures as earlier rows disappear.
    FOR expired IN
        WITH batch AS MATERIALIZED (
            SELECT id FROM hubuum_control.history_archive_captures
            WHERE expires_at <= clock_timestamp() AND NOT publication_claimed
            ORDER BY expires_at, id LIMIT 16 FOR UPDATE
        )
        DELETE FROM hubuum_control.history_archive_captures c USING batch
        WHERE c.id=batch.id RETURNING c.bytes
    LOOP
        counter.captures := counter.captures-1; counter.bytes := counter.bytes-expired.bytes;
    END LOOP;
    IF encoded>5242880 OR counter.captures>=1024 OR counter.bytes+encoded>1073741824 THEN
        UPDATE hubuum_control.history_archive_capture_capacity SET captures=counter.captures,bytes=counter.bytes WHERE id=1;
        RETURN FALSE;
    END IF;
    INSERT INTO hubuum_control.history_archive_captures(id,principal,expires_at,material,bytes)
        VALUES(target,(replacement->>'principal')::uuid,(replacement->>'available_until')::timestamptz,replacement,encoded);
    UPDATE hubuum_control.history_archive_capture_capacity SET captures=counter.captures+1,bytes=counter.bytes+encoded WHERE id=1;
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_capture_save(jsonb,bigint,uuid,uuid,uuid,bigint) FROM PUBLIC;

-- A movement capture remembers its original task lease for live writes. The
-- commitment is local to one capture and stays out of manifests and audit data.
ALTER TABLE hubuum_control.history_archive_captures ADD COLUMN movement_lease_digest BYTEA;

-- A crashed worker can outlive its queue row. The protected capture pin owns
-- the version until live settlement or independently verified recovery.
CREATE UNIQUE INDEX history_archive_pinned_movement_version ON hubuum_control.history_archive_captures
    ((material #> '{movement,assignment,sample,target}'))
    WHERE publication_claimed AND movement_lease_digest IS NOT NULL; -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION hubuum_control.check_archive_task_version()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE original JSONB;
BEGIN
    SELECT c.material->'movement' INTO original FROM hubuum_control.history_archive_captures c
        WHERE c.publication_claimed AND c.movement_lease_digest IS NOT NULL
          AND c.material #> '{movement,assignment,sample,target}'=NEW.request_payload #> '{sample,target}';
    IF FOUND AND (NEW.id IS DISTINCT FROM (original->>'task')::integer
        OR NEW.logical_identity #>> '{subject,identity,identity}' IS DISTINCT FROM original->>'run'
        OR NEW.request_payload IS DISTINCT FROM original->'assignment') THEN
        RAISE EXCEPTION 'hubuum_archive_movement_pending' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.check_archive_task_version() FROM PUBLIC;
CREATE TRIGGER check_archive_task_version BEFORE INSERT OR UPDATE OF status,kind,request_payload ON public.tasks
    FOR EACH ROW WHEN (NEW.kind='history_expiry' AND NEW.status IN ('queued','validating','running','waiting')
        AND NEW.request_payload->>'action'='archive_selected_warm_history')
    EXECUTE FUNCTION hubuum_control.check_archive_task_version();

CREATE FUNCTION hubuum_control.archive_movement_lease_current(source UUID, movement JSONB, commitment BYTEA)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog AS $function$
DECLARE token UUID; original_id INTEGER := (movement->>'task')::INTEGER;
BEGIN
    IF octet_length(commitment) IS DISTINCT FROM 32 THEN RETURN FALSE; END IF;
    -- Productive entry already holds application/history authority. Never wait
    -- behind a task-control transaction which may need those locks itself.
    SELECT t.lease_token INTO token FROM public.tasks t
        JOIN hubuum_control.task_execution_claims q ON q.task_id=t.id AND q.lease_token=t.lease_token
        WHERE t.id=original_id AND q.incarnation=(movement #>> '{assignment,fence,incarnation}')::uuid
        AND q.revision=(movement #>> '{assignment,fence,deletion_revision}')::bigint
        AND t.kind='history_expiry' AND t.status IN ('validating','running')
        AND (NOT movement ? 'task_deadline' OR t.execution_deadline_at AT TIME ZONE 'UTC'=(movement->>'task_deadline')::timestamptz)
        AND t.cancel_requested_at IS NULL AND t.lease_token IS NOT NULL
        AND t.lease_expires_at > clock_timestamp() AT TIME ZONE 'UTC'
        AND t.execution_deadline_at > clock_timestamp() AT TIME ZONE 'UTC'
        AND t.logical_identity #>> '{subject,identity,identity}'=movement->>'run'
        AND t.request_payload=movement->'assignment'
        AND t.request_payload->>'action'='archive_selected_warm_history'
        AND t.request_payload->'version'='3'::jsonb
        FOR SHARE OF t NOWAIT;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    RETURN sha256(uuid_send(source) || uuid_send(token))=commitment;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.archive_movement_lease_current(UUID,JSONB,BYTEA) FROM PUBLIC;

-- Replayed checkpoints and handoffs can succeed without a row update. Check
-- the original lease on productive entry as well as on the actual writes.
CREATE OR REPLACE FUNCTION public.hubuum_history_producer_execution(parent UUID, identity UUID, ownership UUID)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE claimed BOOLEAN; source UUID; movement JSONB; commitment BYTEA;
BEGIN
    SELECT c.publication_claimed INTO claimed FROM hubuum_control.history_publication_producers c
        WHERE c.publication_id=parent AND c.id=identity AND c.ownership_token=ownership
            AND NOT c.retired FOR SHARE NOWAIT;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    IF NOT claimed THEN RETURN TRUE; END IF;
    SELECT h.id, CASE WHEN h.movement_lease_digest IS NOT NULL THEN h.material->'movement' END,
            h.movement_lease_digest INTO source,movement,commitment
        FROM hubuum_control.history_archive_publication_claims a
        JOIN hubuum_control.history_archive_captures h ON h.id=a.capture_id
        WHERE a.publication_id=parent AND a.producer_id=identity;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    IF commitment IS NULL THEN RETURN TRUE; END IF;
    RETURN hubuum_control.archive_movement_lease_current(source,movement,commitment);
EXCEPTION WHEN lock_not_available THEN RETURN FALSE;
END
$function$;

CREATE FUNCTION hubuum_control.pin_archive_movement_lease()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
DECLARE movement JSONB := NEW.material->'movement'; selection JSONB := NEW.material->'selection';
BEGIN
    NEW.movement_lease_digest := decode(current_setting('hubuum.archive_movement_lease',true),'hex');
    IF hubuum_control.archive_movement_lease_current(NEW.id,movement,NEW.movement_lease_digest) IS NOT TRUE
        OR movement->>'task_deadline' IS NULL OR NEW.expires_at>(movement->>'task_deadline')::timestamptz
        OR selection #>> '{point,kind}' IS DISTINCT FROM 'exact'
        OR selection->'resource' IS DISTINCT FROM movement #> '{assignment,sample,target,resource}'
        OR selection #> '{point,version}' IS DISTINCT FROM movement #> '{assignment,sample,target,version}'
        OR NEW.material #> '{execution,history}' IS DISTINCT FROM movement #> '{assignment,fence}' THEN
        RAISE EXCEPTION 'Archive capture requires its original active task assignment' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.pin_archive_movement_lease() FROM PUBLIC;
CREATE TRIGGER pin_archive_movement_lease BEFORE INSERT ON hubuum_control.history_archive_captures
    FOR EACH ROW WHEN (NEW.material ? 'movement') EXECUTE FUNCTION hubuum_control.pin_archive_movement_lease();

CREATE FUNCTION hubuum_control.require_live_archive_movement(source UUID, manifest JSONB)
RETURNS VOID LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
DECLARE movement JSONB; commitment BYTEA;
BEGIN
    SELECT c.material->'movement',c.movement_lease_digest INTO STRICT movement,commitment
        FROM hubuum_control.history_archive_captures c WHERE c.id=source;
    IF movement IS DISTINCT FROM manifest->'movement' THEN
        RAISE EXCEPTION 'Archive claim differs from its captured movement' USING ERRCODE='55000';
    END IF;
    IF movement IS NOT NULL AND (
        movement #> '{assignment,location}' IS DISTINCT FROM manifest->'location'
        OR movement #> '{assignment,sample,target}' IS DISTINCT FROM manifest->'identity'
        OR hubuum_control.archive_movement_lease_current(source,movement,commitment) IS NOT TRUE) THEN
        RAISE EXCEPTION 'Archive publication lost its original task assignment' USING ERRCODE='55000';
    END IF;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.require_live_archive_movement(UUID,JSONB) FROM PUBLIC;

CREATE FUNCTION hubuum_control.fence_archive_movement_claim()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
BEGIN
    PERFORM hubuum_control.require_live_archive_movement(NEW.capture_id,convert_from(NEW.material,'UTF8')::jsonb);
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.fence_archive_movement_claim() FROM PUBLIC;
CREATE TRIGGER fence_archive_movement_claim BEFORE INSERT OR UPDATE OF material,verified_manifest_digest,catalog_generation
    ON hubuum_control.history_archive_publication_claims FOR EACH ROW
    EXECUTE FUNCTION hubuum_control.fence_archive_movement_claim();

CREATE FUNCTION hubuum_control.fence_live_archive_movement_receipt()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
BEGIN
    PERFORM hubuum_control.require_live_archive_movement((NEW.record #>> '{manifest,capture}')::uuid,NEW.record->'manifest');
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.fence_live_archive_movement_receipt() FROM PUBLIC;
-- Offline settlement separately requires proven producer quiescence. Its
-- original live task may already have expired or been purged.
CREATE TRIGGER fence_live_archive_movement_receipt BEFORE INSERT ON hubuum_control.history_archive_reconciled_handoffs
    FOR EACH ROW WHEN (NEW.live_receipt IS NOT NULL) EXECUTE FUNCTION hubuum_control.fence_live_archive_movement_receipt();

-- A version awaiting retirement must not occupy the hot-expiry slot for its
-- complete policy scope. Competing movement runs can own a version only once.
CREATE UNIQUE INDEX tasks_warm_archive_version_active ON public.tasks
    ((request_payload #> '{sample,target}'))
    WHERE kind='history_expiry' AND request_payload->>'action'='archive_selected_warm_history'
        AND status IN ('queued','validating','running','waiting'); -- hubuum-compat: bounded-transactional-index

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
