-- Workload capacity and data lifecycle. Stop all writers for this transaction.
-- Section names identify related DDL and focused test fixtures.
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '600s';

-- Begin lifecycle_gap_acknowledgement
LOCK TABLE lifecycle_delivery_slots IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM lifecycle_delivery_slots WHERE acknowledged_revision IS NOT NULL) THEN
        RAISE EXCEPTION 'Retained lifecycle gap acknowledgements prevent downgrade';
    END IF;
END $$;
ALTER TABLE lifecycle_delivery_slots
    DROP CONSTRAINT lifecycle_acknowledgement_complete,
    DROP COLUMN gap_id,
    DROP COLUMN source_generation,
    DROP COLUMN acknowledged_revision,
    DROP COLUMN acknowledged_configuration,
    DROP COLUMN acknowledged_generation,
    DROP COLUMN acknowledged_actor;
-- End lifecycle_gap_acknowledgement

-- Begin lifecycle_delivery_capacity
-- Never silently release retained delivery obligations on downgrade.
LOCK TABLE lifecycle_delivery_slots, lifecycle_delivery_reservations IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM lifecycle_delivery_slots) THEN
        RAISE EXCEPTION 'Drain lifecycle delivery reservations and tombstones before downgrading';
    END IF;
END $$;
DROP TABLE lifecycle_delivery_reservations;
DROP TABLE lifecycle_delivery_slots;
-- End lifecycle_delivery_capacity

-- Begin lifecycle_audit_and_retrieval_accounting
DO $check$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.history_warm_migration_attempts)
       OR EXISTS (SELECT 1 FROM hubuum_control.history_archive_migrated_custody) THEN
        RAISE EXCEPTION 'Downgrade would discard an unsettled warm migration output';
    END IF;
    IF EXISTS (SELECT 1 FROM public.tasks WHERE kind='history_expiry'
        AND request_payload->>'action'='migrate_warm_history') THEN
        RAISE EXCEPTION 'Downgrade requires settlement and retention of reviewed migration assignments';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.archive_retrieval_capacity WHERE released_attempts<>0 OR released_bytes<>0) THEN
        RAISE EXCEPTION 'Downgrade would discard cumulative physical retrieval accounting';
    END IF;
END $check$;
CREATE OR REPLACE FUNCTION public.hubuum_history_archive_retired_source(
    subject uuid, version uuid, registration uuid, ownership uuid, image uuid, revision bigint
) RETURNS TABLE(source jsonb, handoff jsonb, retired_dataset uuid, active_dataset uuid)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE
        OR public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN; END IF;
    RETURN QUERY
    SELECT s.material, jsonb_build_object(
        'original_image', h.record #>> '{manifest,execution,history,incarnation}',
        'publication', h.publication_id, 'identity', h.record #> '{manifest,identity}',
        'valid_from', h.record #> '{manifest,valid_from}', 'valid_to', h.record #> '{manifest,valid_to}',
        'generation', h.record->'generation', 'authorization_digest', h.record #> '{manifest,authorization_digest}',
        'location', jsonb_build_object('identity',h.record #> '{manifest,location}','manifest_digest',h.record->'verified_digest')
    ), s.archive_dataset, a.archive_dataset
    FROM hubuum_control.history_archive_retired_sources s
    JOIN hubuum_control.application_control a ON a.id=1 AND a.incarnation=image AND a.archive_dataset=s.archive_dataset
    JOIN hubuum_control.history_archive_source_retirements t USING(publication_id,removal_xid)
    JOIN hubuum_control.history_archive_reconciled_handoffs h USING(publication_id)
    JOIN public.collections c ON c.id=(s.material #>> '{primary,authorization,collection}')::integer
        AND c.logical_identity #>> '{subject,identity,identity}'=subject::text
    WHERE s.resource_uuid=subject AND s.version_uuid=version
      AND s.material->>'image'=h.record #>> '{manifest,execution,history,incarnation}'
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
DROP FUNCTION public.hubuum_history_warm_migration_continuation(integer,uuid);
DROP FUNCTION public.hubuum_history_archive_finish_migration(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,integer,uuid,uuid,timestamptz,bytea,bytea,jsonb,text);
DROP TABLE hubuum_control.history_archive_migrated_custody;
DROP FUNCTION public.hubuum_history_archive_reserve_migration(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,integer,uuid,uuid,timestamptz,timestamptz,bytea,bytea);
DROP TRIGGER check_migration_owner ON public.tasks;
DROP FUNCTION hubuum_control.check_migration_owner();
DROP TABLE hubuum_control.history_warm_migration_attempts;
DROP INDEX public.tasks_warm_migration_catalog_active;
DROP FUNCTION public.hubuum_history_archive_reconcile_destination_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid);
DROP FUNCTION hubuum_control.release_confirmed_retrievals(uuid,bigint,uuid,timestamptz);
DROP TRIGGER record_archive_retrieval_settlement ON hubuum_control.archive_retrieval_attempts;
DROP FUNCTION hubuum_control.record_archive_retrieval_settlement();
DROP FUNCTION public.hubuum_history_archive_confirm_dispatch(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,bytea,jsonb,integer,integer,bytea,text,timestamptz);
DROP FUNCTION public.hubuum_history_archive_reserve_dispatch(uuid,uuid,jsonb,integer,bytea,integer,bytea,uuid,uuid,uuid,uuid,uuid,uuid);
ALTER TABLE hubuum_control.archive_retrieval_capacity DROP COLUMN released_bytes, DROP COLUMN released_attempts;
ALTER TABLE hubuum_control.archive_retrieval_attempts DROP COLUMN release_ready, DROP COLUMN latest_copy_until,
    DROP COLUMN dispatch_confirmed, DROP COLUMN dispatch_owner;

DROP FUNCTION public.hubuum_aggregate_source_work(integer[]);
DROP TRIGGER record_object_aggregate_size ON public.hubuumobject;
DROP FUNCTION hubuum_control.record_object_aggregate_size();
DROP FUNCTION hubuum_control.object_aggregate_size(text,text,jsonb);
DROP TABLE hubuum_control.object_aggregate_sizes;

DROP FUNCTION public.hubuum_audit_event_source_bytes(bigint,boolean);
DROP TRIGGER capture_audit_event_sizes ON public.events;
DROP FUNCTION hubuum_control.capture_audit_event_sizes();
DROP FUNCTION hubuum_control.audit_event_sizes(public.events);
DROP TABLE hubuum_control.audit_event_sizes;

DROP FUNCTION public.hubuum_lifecycle_member_events(UUID,UUID,INTEGER[],BOOLEAN);
DROP FUNCTION hubuum_control.history_audit_identity(UUID,TEXT);
DROP INDEX hubuum_control.movement_member_audit_version;
DROP INDEX hubuum_control.movement_member_audit_resource;
DROP INDEX hubuum_control.erasure_member_audit_version;
DROP INDEX hubuum_control.expiry_member_audit_version;
DROP INDEX hubuum_control.expiry_member_audit_resource;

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
-- End lifecycle_audit_and_retrieval_accounting

-- Begin erased_task_receipt_keys
LOCK TABLE hubuum_control.erased_task_key_reservations IN ACCESS EXCLUSIVE MODE;

DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.erased_task_key_reservations) THEN
        RAISE EXCEPTION 'Drain protected erased receipt key windows before downgrading';
    END IF;
END $$;

LOCK TABLE hubuum_control.archive_movement_audit IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.archive_movement_audit) THEN
        RAISE EXCEPTION 'Retained archive movement audit membership requires the current reader';
    END IF;
END $$;
DROP TRIGGER require_archive_movement_audit ON hubuum_control.archive_movement_audit;
DROP FUNCTION hubuum_control.require_archive_movement_audit();
DROP TRIGGER index_archive_movement_event ON public.events;
DROP FUNCTION hubuum_control.index_archive_movement_event();
DROP TRIGGER record_assigned_archive_transfer ON hubuum_control.history_archive_publication_claims;
DROP TRIGGER record_assigned_archive_retirement ON hubuum_control.history_archive_source_retirements;
DROP FUNCTION hubuum_control.record_archive_movement_transition();
DROP FUNCTION public.hubuum_read_archive_movement_member(uuid);
DROP FUNCTION public.hubuum_history_current_archive_movement(uuid,text);
DROP TABLE hubuum_control.archive_movement_audit;

CREATE OR REPLACE FUNCTION public.hubuum_task_control_read() RETURNS JSON
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT json_build_object('lineage',d.material->'lineage','epoch',d.material->'epoch',
        'revision',c.revision,'hold_release_revision',c.hold_release_revision,'activation',c.activation,'receipt_expiry_floor',c.receipt_expiry_floor,
        'receipts',COALESCE((SELECT json_agg(material ORDER BY principal_identity,protected_key) FROM hubuum_control.task_receipts),'[]'::json),
        'policies',COALESCE((SELECT json_object_agg(revision::text,material) FROM hubuum_control.task_retention_policies),'{}'::json),
        'holds',COALESCE((SELECT json_object_agg(id::text,material) FROM hubuum_control.task_retention_holds),'{}'::json),
        'purge_batches',COALESCE((SELECT json_object_agg(id::text,material) FROM hubuum_control.task_purge_batches),'{}'::json))
    FROM hubuum_control.task_retention_control c CROSS JOIN hubuum_control.deletion_authority d
    WHERE c.id=1 AND d.id=1
$$;

CREATE OR REPLACE FUNCTION public.hubuum_task_receipts_expired(batch_limit INTEGER) RETURNS SETOF JSONB
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF batch_limit<1 OR batch_limit>1000 THEN RAISE EXCEPTION 'Invalid receipt expiry batch bound'; END IF;
    RETURN QUERY SELECT material FROM hubuum_control.task_receipts
       WHERE expires_at<=clock_timestamp() ORDER BY expires_at,task_identity LIMIT batch_limit;
END $$;

CREATE OR REPLACE FUNCTION public.hubuum_task_receipts_expire(selected_revision BIGINT, expiry_floor TIMESTAMPTZ,
    targets JSONB, covered_revision BIGINT, lineage UUID, epoch UUID) RETURNS BIGINT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE c hubuum_control.task_retention_control; authority JSONB; target JSONB;
    receipt hubuum_control.task_receipts; removed_count INTEGER := 0; removed_bytes BIGINT := 0;
BEGIN
    PERFORM public.hubuum_task_retention_lock();
    SELECT * INTO STRICT c FROM hubuum_control.task_retention_control WHERE id=1;
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1;
    IF (selected_revision<=covered_revision AND covered_revision<=c.revision
        AND authority->>'lineage'=lineage::text AND authority->>'epoch'=epoch::text
        AND expiry_floor<=clock_timestamp() AND jsonb_array_length(targets) BETWEEN 1 AND 1000) IS NOT TRUE THEN
        RAISE EXCEPTION 'Receipt expiry protection does not cover the selected authority' USING ERRCODE='40001';
    END IF;
    FOR target IN SELECT value FROM jsonb_array_elements(targets) LOOP
        SELECT * INTO receipt FROM hubuum_control.task_receipts
          WHERE principal_identity=(target #>> '{submission,principal}')::uuid
            AND protected_key=target #>> '{submission,protected_key}';
        IF NOT FOUND OR receipt.generation IS DISTINCT FROM (target->>'generation')::uuid THEN
            IF c.receipt_expiry_floor>=expiry_floor THEN CONTINUE; END IF;
            RAISE EXCEPTION 'Receipt expiry generation changed' USING ERRCODE='40001';
        END IF;
        IF (receipt.task_identity=(target->>'task')::uuid AND receipt.expires_at<=expiry_floor) IS NOT TRUE THEN
            RAISE EXCEPTION 'Receipt expiry requires the exact fixed terminal anchor' USING ERRCODE='23514';
        END IF;
        DELETE FROM hubuum_control.task_receipts WHERE task_identity=receipt.task_identity;
        removed_count:=removed_count+1;
        removed_bytes:=removed_bytes+receipt.encoded_bytes;
    END LOOP;
    IF removed_count=0 AND c.receipt_expiry_floor>=expiry_floor THEN RETURN c.revision; END IF;
    UPDATE hubuum_control.task_retention_control SET revision=revision+1,
        receipt_expiry_floor=GREATEST(receipt_expiry_floor,expiry_floor),
        receipt_count=receipt_count-removed_count,receipt_bytes=receipt_bytes-removed_bytes WHERE id=1;
    RETURN c.revision+1;
END $$;

DROP TRIGGER guard_reserved_task_key ON hubuum_control.task_receipts;
DROP FUNCTION hubuum_control.guard_reserved_task_key();
DROP FUNCTION public.hubuum_reserved_task_key(TEXT);
DROP TABLE hubuum_control.erased_task_key_reservations;

DROP TRIGGER record_export_template_run_size ON public.export_templates;
DROP FUNCTION hubuum_control.record_export_template_run_size();
DROP FUNCTION public.hubuum_export_template_run_source_bytes(integer);
DROP TABLE hubuum_control.export_template_run_sizes;
DROP FUNCTION hubuum_control.export_template_run_size(public.export_templates);
-- End erased_task_receipt_keys

-- Begin archive_result_expiry
LOCK TABLE public.tasks, public.artifact_task_owners, hubuum_control.history_archive_captures,
    hubuum_control.archive_result_expiries IN SHARE ROW EXCLUSIVE MODE;
DO $guard$
BEGIN
    IF EXISTS (
        SELECT 1 FROM hubuum_control.history_archive_captures c
        JOIN public.tasks t ON t.id=(c.material->>'task_id')::integer
        WHERE c.preparation_recorded AND c.expires_at>clock_timestamp()
          AND t.logical_identity #>> '{subject,identity,identity}'=c.id::text
          AND t.kind='archive_query' AND t.deleted_at IS NULL
          AND t.status IN ('queued','validating','running','waiting')
    ) THEN
        RAISE EXCEPTION 'Settle active archive preparations before downgrading' USING ERRCODE='55000';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.archive_result_expiries) THEN
        RAISE EXCEPTION 'Drain pending archive result expiry audit before downgrading' USING ERRCODE='55000';
    END IF;
END $guard$;
DROP FUNCTION public.hubuum_archive_preparation_recorded(uuid,uuid,uuid,uuid);
ALTER TABLE hubuum_control.history_archive_captures DROP COLUMN preparation_recorded;
DROP FUNCTION public.hubuum_ack_archive_result_expiry(uuid,uuid);
DROP FUNCTION public.hubuum_due_archive_result_expiry();
DROP TRIGGER forget_early_archive_result_expiry ON public.artifact_task_owners;
DROP FUNCTION hubuum_control.forget_early_archive_result_expiry();
DROP TRIGGER schedule_archive_result_expiry ON public.artifact_task_owners;
DROP FUNCTION hubuum_control.schedule_archive_result_expiry();
DROP TABLE hubuum_control.archive_result_expiries;
-- End archive_result_expiry

-- Begin archive_segment_readers
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.deletion_authority WHERE material->>'format' = '4') THEN
        RAISE EXCEPTION 'Retained archive erasure decisions require deletion control format 4';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION public.hubuum_history_archive_record_displacements(
    subject uuid, committed_generation bigint, locations jsonb,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $record$
DECLARE
    item jsonb;
    location jsonb;
    digest jsonb;
    digest_bytes bytea;
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE THEN RETURN false; END IF;
    IF jsonb_typeof(locations) IS DISTINCT FROM 'array' OR jsonb_array_length(locations)>1000
        OR octet_length(locations::text)>1048576 THEN RAISE EXCEPTION 'Invalid archive catalog displacement batch'; END IF;

    DELETE FROM hubuum_control.history_archive_pending_displacements
        WHERE resource=subject AND generation=committed_generation
          AND (expected_digest IS NULL OR expected_digest=hubuum_control.archive_displacements_digest(locations));
    IF NOT FOUND THEN RETURN false; END IF;
    FOR item IN SELECT value FROM jsonb_array_elements(locations) LOOP
        IF jsonb_typeof(item) IS DISTINCT FROM 'array' OR jsonb_array_length(item)<>2 THEN
            RAISE EXCEPTION 'Invalid archive catalog displacement';
        END IF;
        location := item->1;
        digest := location->'manifest_digest';
        IF jsonb_typeof(digest) IS DISTINCT FROM 'array' OR jsonb_array_length(digest)<>32 THEN
            RAISE EXCEPTION 'Invalid archive catalog manifest digest';
        END IF;
        SELECT decode(string_agg(lpad(to_hex(b.value::text::integer),2,'0'),'' ORDER BY b.i),'hex')
          INTO digest_bytes FROM jsonb_array_elements(digest) WITH ORDINALITY b(value,i)
          WHERE jsonb_typeof(b.value)='number' AND b.value::text ~ '^(0|[1-9][0-9]{0,2})$'
            AND b.value::text::integer BETWEEN 0 AND 255;
        INSERT INTO hubuum_control.history_archive_reclaimed_pins AS history
            (resource,version,destination,artifact,attempt,object_version,manifest_digest,catalog_displaced)
        VALUES (subject,(item->>0)::uuid,(location #>> '{identity,destination}')::uuid,
            (location #>> '{identity,artifact}')::uuid,(location #>> '{identity,attempt}')::uuid,
            (location #>> '{identity,version}')::uuid,digest_bytes,true)
        ON CONFLICT (resource,version,destination,artifact,attempt,object_version,manifest_digest)
        DO UPDATE SET catalog_displaced=true WHERE NOT history.catalog_displaced;
    END LOOP;
    RETURN true;
END $record$;
DROP FUNCTION hubuum_control.record_archive_displacements(uuid,bigint,jsonb);

ALTER TABLE hubuum_control.deletion_authority DROP CONSTRAINT deletion_authority_material_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE hubuum_control.deletion_authority
    ADD CONSTRAINT deletion_authority_material_check CHECK ((
        jsonb_typeof(material) = 'object'
        AND octet_length(material::text) <= 4194304
        AND material->>'format' IN ('1', '2', '3')
        AND material ?& ARRAY['lineage', 'epoch', 'revision', 'intents']
        AND (material->>'revision')::bigint >= 0
        AND jsonb_typeof(material->'intents') = 'object'
    ) IS TRUE) NOT VALID;
ALTER TABLE hubuum_control.deletion_authority VALIDATE CONSTRAINT deletion_authority_material_check;

DROP INDEX hubuum_control.history_archive_capture_segment_readers;
-- End archive_segment_readers

-- Begin archive_capture_erasure
DROP INDEX hubuum_control.history_archive_capture_authorization_version;
DROP INDEX hubuum_control.history_archive_capture_uuid_version;
-- End archive_capture_erasure

-- Begin archive_source_retirement
DROP FUNCTION public.hubuum_history_archive_claim_destination_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid);
DROP INDEX hubuum_control.archive_retrieval_destination_due;
DROP INDEX public.tasks_due_warm_archive_waits;
DROP TRIGGER clock_warm_archive_wait ON public.tasks;
ALTER TABLE public.tasks DROP CONSTRAINT archive_wait_original_capture;
UPDATE public.tasks SET archive_wait_started_at=NULL
    WHERE kind='history_expiry' AND archive_wait_started_at IS NOT NULL;
ALTER TABLE public.tasks ADD CONSTRAINT archive_wait_original_capture CHECK (
    ((kind='archive_query' AND status='waiting') = (archive_wait_started_at IS NOT NULL))
    AND (kind<>'archive_query' OR task_checkpoint IS NULL OR
    ((logical_identity #>> '{subject,identity,identity}') IS NOT NULL AND task_checkpoint::jsonb =
      jsonb_build_object('format','hubuum.archive_retrieval','version',1,'data',
        jsonb_build_object('capture',logical_identity #>> '{subject,identity,identity}'))))
) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT archive_wait_original_capture;


DROP FUNCTION public.hubuum_history_retire_warm_source(integer,uuid,uuid,uuid,uuid,bigint,bytea,bytea,jsonb);
DROP FUNCTION public.hubuum_history_warm_source_retired(integer,uuid);
DROP FUNCTION public.hubuum_history_warm_retirement_publication(integer,uuid,uuid,uuid,uuid,bigint);
DROP TRIGGER guard_archive_retirement_window ON hubuum_control.history_archive_retired_sources;
DROP FUNCTION hubuum_control.guard_archive_retirement_window();
DROP TRIGGER stamp_archive_reader_cutoff ON hubuum_control.history_archive_reconciled_handoffs;
DROP FUNCTION hubuum_control.stamp_archive_reader_cutoff();
DROP TRIGGER stamp_history_reader_admission ON hubuum_control.history_publication_owners;
DROP FUNCTION hubuum_control.stamp_history_reader_admission();
ALTER TABLE hubuum_control.history_archive_reconciled_handoffs DROP COLUMN reader_cutoff;
ALTER TABLE hubuum_control.history_publication_owners DROP COLUMN admitted_revision;
-- End archive_source_retirement

-- Begin archive_handoff_membership
LOCK TABLE public.tasks, hubuum_control.history_archive_captures, hubuum_control.history_archive_reconciled_handoffs,
    public.collections_history, hubuum_control.history_archive_retired_sources,
    hubuum_control.history_archive_source_retirements IN ACCESS EXCLUSIVE MODE;
DO $guard$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_source_retirements) THEN
        RAISE EXCEPTION 'Downgrade would discard confirmed archive source retirements';
    END IF;
    IF EXISTS (SELECT 1 FROM public.tasks WHERE kind='history_expiry' AND request_payload->>'action'='archive_selected_warm_history')
        OR EXISTS (SELECT 1 FROM hubuum_control.history_archive_captures WHERE material ? 'movement')
        OR EXISTS (SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs WHERE record->'manifest' ? 'movement') THEN
        RAISE EXCEPTION 'Downgrade would strand retained warm archive work or its original evidence';
    END IF;
END
$guard$;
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
    FOR expired IN DELETE FROM hubuum_control.history_archive_captures WHERE id IN
        (SELECT id FROM hubuum_control.history_archive_captures WHERE expires_at<=clock_timestamp() AND NOT publication_claimed ORDER BY expires_at,id LIMIT 16 FOR UPDATE) RETURNING bytes LOOP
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

DROP FUNCTION public.hubuum_history_archive_retired_source(uuid,uuid,uuid,uuid,uuid,bigint);
DROP FUNCTION public.hubuum_history_warm_scan_page(uuid,integer,uuid,uuid,uuid,bigint);
DROP FUNCTION public.hubuum_history_warm_claim_deadline(integer,uuid);
DROP INDEX hubuum_control.history_archive_handoff_task;
DROP TABLE hubuum_control.history_warm_scan;
DROP TRIGGER confirm_collection_archive_removal ON public.collections_history;
DROP TRIGGER fence_live_archive_movement_receipt ON hubuum_control.history_archive_reconciled_handoffs;
DROP FUNCTION hubuum_control.fence_live_archive_movement_receipt();
DROP TRIGGER fence_archive_movement_claim ON hubuum_control.history_archive_publication_claims;
DROP FUNCTION hubuum_control.fence_archive_movement_claim();
DROP FUNCTION hubuum_control.require_live_archive_movement(UUID,JSONB);
DROP TRIGGER pin_archive_movement_lease ON hubuum_control.history_archive_captures;
DROP FUNCTION hubuum_control.pin_archive_movement_lease();
CREATE OR REPLACE FUNCTION public.hubuum_history_producer_execution(parent UUID, identity UUID, ownership UUID)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    PERFORM 1 FROM hubuum_control.history_publication_producers c
        WHERE c.publication_id=parent AND c.id=identity AND c.ownership_token=ownership
            AND NOT c.retired FOR SHARE NOWAIT;
    RETURN FOUND;
EXCEPTION WHEN lock_not_available THEN RETURN FALSE;
END
$function$;
DROP FUNCTION hubuum_control.archive_movement_lease_current(UUID,JSONB,BYTEA);
DROP TRIGGER check_archive_task_version ON public.tasks;
DROP FUNCTION hubuum_control.check_archive_task_version();
DROP INDEX hubuum_control.history_archive_pinned_movement_version;
ALTER TABLE hubuum_control.history_archive_captures DROP COLUMN movement_lease_digest;
DROP FUNCTION hubuum_control.confirm_collection_archive_removal();
DROP TABLE hubuum_control.history_archive_retired_sources;
DROP FUNCTION hubuum_control.stage_collection_archive_removal();
DROP TABLE hubuum_control.history_archive_source_retirements;
DROP INDEX IF EXISTS hubuum_control.history_archive_handoff_membership;

DROP INDEX public.tasks_warm_archive_version_active;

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
-- End archive_handoff_membership

-- Begin archive_task_results
LOCK TABLE public.tasks, public.artifact_task_owners IN SHARE ROW EXCLUSIVE MODE;
DO $rollback$
BEGIN
    IF EXISTS (SELECT 1 FROM public.tasks WHERE kind='archive_query' AND task_checkpoint IS NOT NULL) THEN
        RAISE EXCEPTION 'Drain archive tasks with retained wait checkpoints before downgrading' USING ERRCODE='55000';
    END IF;
    IF EXISTS (SELECT 1 FROM public.artifact_task_owners WHERE archive_resource IS NOT NULL) THEN
        RAISE EXCEPTION 'Drain and clean up archive result copies before downgrading' USING ERRCODE='55000';
    END IF;
END $rollback$;
ALTER TABLE public.tasks DROP CONSTRAINT archive_wait_original_capture;
DROP INDEX public.tasks_due_archive_waits;
DROP TRIGGER clock_archive_task_wait ON public.tasks;
DROP FUNCTION hubuum_control.clock_archive_task_wait();
ALTER TABLE public.tasks DROP COLUMN archive_wait_started_at;
DROP TRIGGER guard_archive_result_copy ON public.artifact_task_owners;
DROP TRIGGER bind_archive_result_copy ON public.artifact_task_owners;
DROP FUNCTION hubuum_control.guard_archive_result_copy();
DROP FUNCTION hubuum_control.bind_archive_result_copy();
DROP INDEX public.archive_result_copies_source;
DROP INDEX public.archive_result_ready_task;
ALTER TABLE public.artifact_task_owners DROP CONSTRAINT archive_result_copy_source,
    DROP COLUMN archive_resource, DROP COLUMN archive_version, DROP COLUMN archive_ready_at, DROP COLUMN archive_scope;
-- End archive_task_results

-- Begin archive_retrieval
-- Exclude new reservations before deciding whether downgrade can discard the tables.
LOCK TABLE hubuum_control.history_archive_captures IN ACCESS EXCLUSIVE MODE;
LOCK TABLE hubuum_control.archive_retrieval_capacity IN ACCESS EXCLUSIVE MODE;
DO $guard$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.archive_retrieval_attempts)
        OR EXISTS (SELECT 1 FROM hubuum_control.history_archive_captures WHERE retrieval_withdrawn OR timeline_id IS NOT NULL) THEN
        RAISE EXCEPTION 'Resolve archive retrieval obligations before downgrade';
    END IF;
END $guard$;

DROP FUNCTION public.hubuum_history_archive_load_timeline(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid);
DROP FUNCTION public.hubuum_history_archive_stage_timeline(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,jsonb,jsonb,uuid,bytea,bytea[]);
DROP FUNCTION public.hubuum_history_archive_validate_timeline(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,jsonb,jsonb,uuid);
DROP INDEX hubuum_control.history_archive_timeline_members;
ALTER TABLE hubuum_control.history_archive_captures DROP CONSTRAINT archive_timeline_member,
    DROP COLUMN timeline_id, DROP COLUMN timeline_ordinal, DROP COLUMN timeline_header, DROP COLUMN timeline_row;
DROP FUNCTION public.hubuum_history_archive_resume_retrieval(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,text);
DROP FUNCTION public.hubuum_history_archive_record_retrieval_observation(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,bytea,jsonb,integer,integer,bytea,text,timestamptz);
DROP FUNCTION public.hubuum_history_archive_claim_retrieval_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz);
DROP FUNCTION public.hubuum_history_archive_reclaim_expired_captures(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz);
DROP FUNCTION hubuum_control.archive_read_budget(jsonb,bigint,timestamptz);
DROP FUNCTION hubuum_control.archive_retrieval_poll_worker(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint);
DROP FUNCTION hubuum_control.archive_retrieval_reader(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint);
DROP FUNCTION public.hubuum_history_archive_reserve_retrieval(uuid,uuid,jsonb,integer,bytea,integer,bytea,uuid,uuid,uuid,uuid,uuid,uuid);
DROP FUNCTION hubuum_control.archive_read_group_pin(jsonb);
DROP FUNCTION public.hubuum_history_archive_withdraw_retrieval(uuid,uuid,uuid,uuid,uuid,uuid,uuid,uuid);
DROP FUNCTION hubuum_control.archive_retrieval_owned_capture(uuid,uuid,uuid,uuid,uuid,uuid,uuid,uuid);
DROP TRIGGER withdraw_cancelled_archive_task ON public.tasks;
DROP FUNCTION hubuum_control.withdraw_cancelled_archive_task();
DROP TRIGGER detach_withdrawn_archive_retrieval ON hubuum_control.history_archive_captures;
DROP TRIGGER detach_reclaimed_archive_retrieval ON hubuum_control.history_archive_captures;
DROP FUNCTION hubuum_control.detach_archive_retrieval_consumers();
ALTER TABLE hubuum_control.history_archive_captures DROP COLUMN retrieval_withdrawn;
DROP TABLE hubuum_control.archive_retrieval_consumers, hubuum_control.archive_retrieval_attempts, hubuum_control.archive_retrieval_capacity;

-- Archive query task vocabulary.

SELECT singleton FROM hubuum_control.task_policy WHERE singleton FOR UPDATE;

SELECT public.hubuum_validate_task_policy(policy) FROM hubuum_control.task_policy WHERE singleton;

DO $archive_task_guard$
BEGIN
    IF EXISTS (SELECT 1 FROM public.tasks WHERE kind='archive_query')
       OR EXISTS (SELECT 1 FROM hubuum_control.task_accounting WHERE kind='archive_query')
       OR EXISTS (SELECT 1 FROM hubuum_control.task_receipts WHERE material->>'kind'='archive_query')
       OR EXISTS (SELECT 1 FROM hubuum_control.task_workers WHERE 'archive_query'=ANY(kinds)
           AND (expires_at>clock_timestamp() OR lease_token IS NOT NULL)) THEN
        RAISE EXCEPTION 'Drain archive query workers and resolve retained archive query tasks, reservations and receipts before downgrade';
    END IF;
END $archive_task_guard$;

ALTER TABLE public.tasks DROP CONSTRAINT tasks_kind_check; -- hubuum-compat: widen-enum-check
ALTER TABLE public.tasks ADD CONSTRAINT tasks_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry')) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT tasks_kind_check;
ALTER TABLE hubuum_control.task_accounting DROP CONSTRAINT task_accounting_kind_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE hubuum_control.task_accounting ADD CONSTRAINT task_accounting_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry')) NOT VALID;
ALTER TABLE hubuum_control.task_accounting VALIDATE CONSTRAINT task_accounting_kind_check;

ALTER TABLE public.tasks DROP CONSTRAINT tasks_wait_shape; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE public.tasks ADD CONSTRAINT tasks_wait_shape CHECK (
    (status = 'waiting') = (wait_token IS NOT NULL)
    AND (wait_token IS NULL OR wait_token <> '00000000-0000-0000-0000-000000000000'::UUID)
    AND (status <> 'waiting' OR task_checkpoint IS NOT NULL)
    AND (task_checkpoint IS NULL OR (
        kind IN ('export','backup','history_expiry')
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
    IF jsonb_array_length(candidate->'kinds') IS DISTINCT FROM 8 THEN
        RAISE EXCEPTION 'Task policy must contain every task kind';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(candidate->'kinds');
    IF kinds IS DISTINCT FROM ARRAY['backup','export','history_expiry','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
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
    IF jsonb_typeof(s->'weights') IS DISTINCT FROM 'array' OR jsonb_array_length(s->'weights') <> 8 THEN
        RAISE EXCEPTION 'Every task kind requires a scheduling weight';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(s->'weights');
    IF kinds IS DISTINCT FROM ARRAY['backup','export','history_expiry','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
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
        count(*) FILTER (WHERE kinds && ARRAY['import','export','backup','remote_call','schema_profiling']) AS ordinary FROM live),
    mode AS (SELECT CASE
        WHEN (settings->>'execution_slots')::INTEGER=1 THEN 'single_slot'
        WHEN slots <= (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_workers'
        WHEN internal < (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_internal_workers'
        WHEN ordinary=0 THEN 'no_ordinary_workers' END AS reason FROM pool CROSS JOIN policy)
    SELECT jsonb_build_object(
        'mode',CASE WHEN reason IS NULL THEN jsonb_build_object('mode','reserved') ELSE jsonb_build_object('mode','shared','reason',reason) END,
        'eligible_slots',slots,'internal_capable_slots',internal,
        'unsupported_kinds',(SELECT coalesce(jsonb_agg(kind),'[]') FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry']) kind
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
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 8
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry'] THEN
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
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry']) WITH ORDINALITY AS kinds(kind,ordinal)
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
    policy=jsonb_set(jsonb_set(policy,'{kinds}',
        (SELECT jsonb_agg(value ORDER BY ordinal) FROM jsonb_array_elements(policy->'kinds') WITH ORDINALITY e(value,ordinal) WHERE value->>'kind'<>'archive_query')),
        '{scheduling,weights}',(SELECT jsonb_agg(value ORDER BY ordinal) FROM jsonb_array_elements(policy #> '{scheduling,weights}') WITH ORDINALITY e(value,ordinal) WHERE value->>'kind'<>'archive_query'))
WHERE singleton;

SELECT public.hubuum_validate_task_policy(policy) FROM hubuum_control.task_policy WHERE singleton;
-- End archive_retrieval

-- Begin archive_history_and_erasure
-- Archive copy inventory

-- Keep capture reclamation and catalog publication fenced through rollback.
LOCK TABLE hubuum_control.history_archive_catalogs,
    hubuum_control.history_archive_captures,
    hubuum_control.history_archive_pending_displacements,
    hubuum_control.history_archive_reclaimed_pins IN ACCESS EXCLUSIVE MODE;
DO $guard$
BEGIN
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_reclaimed_pins WHERE catalog_displaced) THEN
        RAISE EXCEPTION 'Catalog displacement evidence exists; retain this migration and roll forward';
    END IF;
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_reclaimed_pins) THEN
        RAISE EXCEPTION 'Reclaimed archive pin evidence exists; retain this migration and roll forward';
    END IF;
END $guard$;
DROP FUNCTION public.hubuum_history_archive_record_displacements(uuid,bigint,jsonb,uuid,uuid,uuid,bigint);
DROP TRIGGER require_archive_catalog_accounting ON hubuum_control.history_archive_catalogs;
DROP FUNCTION hubuum_control.require_archive_catalog_accounting();
DROP FUNCTION hubuum_control.archive_displacements_digest(jsonb);
DROP TABLE hubuum_control.history_archive_pending_displacements;
DROP FUNCTION hubuum_control.check_archive_catalog_accounting();

DROP TRIGGER retain_reclaimed_archive_pin ON hubuum_control.history_archive_captures;
DROP FUNCTION hubuum_control.retain_reclaimed_history_archive_pin();
DROP TABLE hubuum_control.history_archive_reclaimed_pins;

DROP INDEX hubuum_control.history_archive_capture_version;

-- Filesystem archive handoffs

LOCK TABLE hubuum_control.history_archive_publication_claims,
    hubuum_control.history_archive_reconciled_handoffs IN ACCESS EXCLUSIVE MODE;

DO $block$
BEGIN
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs WHERE live_receipt IS NOT NULL) THEN
        RAISE EXCEPTION 'Completed live archive handoffs require roll-forward recovery';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs) THEN
        RAISE EXCEPTION 'Reconciled archive handoff evidence requires a roll-forward recovery';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_publication_claims WHERE catalog_generation IS NOT NULL) THEN
        RAISE EXCEPTION 'Reconcile catalogued history archive claims before downgrade';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_publication_claims
               WHERE verified_manifest_digest IS NOT NULL) THEN
        RAISE EXCEPTION 'Reconcile verified history archive claims before downgrade';
    END IF;
END
$block$;

DROP FUNCTION public.hubuum_history_archive_complete(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA,BIGINT,JSONB,BYTEA);
DROP FUNCTION public.hubuum_history_archive_live_completed(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA);
DROP FUNCTION public.hubuum_history_archive_handoff_receipt(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA);
DROP FUNCTION public.hubuum_history_archive_handoff(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA,JSONB,JSONB);
DROP FUNCTION public.hubuum_history_archive_checkpoint(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA);
DROP TABLE hubuum_control.history_archive_reconciled_handoffs;
ALTER TABLE hubuum_control.history_archive_publication_claims
    DROP COLUMN catalog_generation,
    DROP COLUMN catalog_digest,
    DROP COLUMN verified_manifest_digest;

-- Protected erasure membership
-- These indexes can be rebuilt from the surviving protected authority.
DROP FUNCTION public.hubuum_read_erasure_audit_member(UUID);
DROP TRIGGER sync_erasure_audit_members ON hubuum_control.deletion_authority;
DROP FUNCTION hubuum_control.sync_erasure_audit_members();
DROP FUNCTION hubuum_control.erasure_audit_members_for(JSONB);
DROP TABLE hubuum_control.erasure_audit_members;

-- Collection history description observations

DROP TRIGGER refresh_large_collection_description ON public.collections_history;
DROP TRIGGER observe_large_collection_description ON public.collections_history;
DROP FUNCTION public.hubuum_refresh_collection_description_observation();
DROP FUNCTION public.hubuum_observe_collection_description(text);
DROP TABLE public.collection_description_digest_history;

-- Packed history catalogs

LOCK TABLE hubuum_control.history_archive_catalogs IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_catalogs WHERE packed IS NOT NULL) THEN
        RAISE EXCEPTION 'Packed history archive catalogs remain. Roll forward or restore the pre-upgrade backup.';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION public.hubuum_history_archive_catalog_read(subject uuid, locked boolean,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE result jsonb;
BEGIN
    IF NOT public.hubuum_archive_history_entry(registration,ownership,image,revision) THEN RAISE EXCEPTION 'Archive Legacy owner is unavailable'; END IF;
    IF locked THEN PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||subject::text,0)); END IF;
    SELECT material INTO result FROM hubuum_control.history_archive_catalogs WHERE resource=subject;
    RETURN result;
END $$;

DROP FUNCTION public.hubuum_history_archive_catalog_store(uuid,bigint,jsonb,bytea,integer,uuid,uuid,uuid,bigint);
DROP FUNCTION public.hubuum_history_archive_catalog_fetch(uuid,boolean,uuid,uuid,uuid,bigint);
ALTER TABLE hubuum_control.history_archive_catalogs ALTER COLUMN material SET NOT NULL;
ALTER TABLE hubuum_control.history_archive_catalogs DROP CONSTRAINT history_catalog_representation;
ALTER TABLE hubuum_control.history_archive_catalogs DROP COLUMN packed, DROP COLUMN version_count;
-- End archive_history_and_erasure

-- Begin history_expiry_projection
CREATE OR REPLACE FUNCTION public.hubuum_history_expiry_sync() RETURNS VOID
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    -- Never discard an exclusion to repair a conflicting or older projection.
    IF EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members retained WHERE NOT EXISTS(
        SELECT 1 FROM hubuum_control.history_lifecycle_control control,
          LATERAL jsonb_array_elements(coalesce(control.material #> '{authority,expiry}','[]'::JSONB)) intent,
          LATERAL jsonb_array_elements(intent #> '{manifest,members}') member
        WHERE member->>'family'=retained.family
          AND (member #>> '{target,resource}')::UUID=retained.resource_uuid
          AND (member #>> '{target,version}')::UUID=retained.version_uuid
          AND (intent #>> '{manifest,identity}')::UUID=retained.intent_uuid
          AND (member #>> '{read_span,valid_from}')::TIMESTAMPTZ=retained.valid_from
          AND (member #>> '{read_span,valid_to}')::TIMESTAMPTZ IS NOT DISTINCT FROM retained.valid_to
    )) THEN RAISE EXCEPTION 'Retained history exclusion conflicts with control authority'; END IF;
    INSERT INTO hubuum_control.history_expiry_members(family,resource_uuid,version_uuid,intent_uuid,valid_from,valid_to)
    SELECT member->>'family',(member #>> '{target,resource}')::UUID,(member #>> '{target,version}')::UUID,
        (intent #>> '{manifest,identity}')::UUID,(member #>> '{read_span,valid_from}')::TIMESTAMPTZ,
        (member #>> '{read_span,valid_to}')::TIMESTAMPTZ
    FROM hubuum_control.history_lifecycle_control control,
      LATERAL jsonb_array_elements(coalesce(control.material #> '{authority,expiry}','[]'::JSONB)) intent,
      LATERAL jsonb_array_elements(intent #> '{manifest,members}') member
    ON CONFLICT (family,resource_uuid,version_uuid) DO NOTHING;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_expiry_sync() FROM PUBLIC;
-- End history_expiry_projection

-- Begin history_lifecycle
DO $rollback_guard$
DECLARE retained_members BOOLEAN := FALSE;
BEGIN
    IF to_regclass('hubuum_control.history_expiry_members') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members)' INTO retained_members;
    END IF;
    -- Revision alone is insufficient: an issued review can exist at revision
    -- zero. Normalize only the documented absent expiry default, preserving
    -- every policy, hold, preview, receipt and unknown future field.
    IF EXISTS(SELECT 1 FROM hubuum_control.history_lifecycle_control
        WHERE jsonb_set(material, '{authority,expiry}',
            coalesce(material #> '{authority,expiry}', '[]'::JSONB)) IS DISTINCT FROM
            '{"authority":{"revision":"0","policies":[],"holds":[],"expiry":[]},"previews":[]}'::JSONB)
       OR retained_members
       OR EXISTS(SELECT 1 FROM public.tasks WHERE kind='history_expiry')
       OR EXISTS(SELECT 1 FROM hubuum_control.task_accounting WHERE kind='history_expiry')
       OR EXISTS(SELECT 1 FROM hubuum_control.task_receipts WHERE material->>'kind'='history_expiry')
       OR EXISTS(SELECT 1 FROM hubuum_control.history_archive_captures WHERE material ? 'execution')
       OR EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims)
       OR EXISTS(SELECT 1 FROM hubuum_control.history_archive_captures WHERE publication_claimed)
       OR EXISTS(SELECT 1 FROM hubuum_control.history_publication_owners)
       OR EXISTS(SELECT 1 FROM hubuum_control.history_publication_producers)
       OR EXISTS(SELECT 1 FROM hubuum_control.history_publication_control WHERE generation<>0) THEN
        RAISE EXCEPTION 'Retained history lifecycle authority prevents rollback; preserve independent control recovery and roll forward';
    END IF;
END
$rollback_guard$;

DROP INDEX IF EXISTS public.tasks_history_expiry_scope_active;
DROP INDEX public.class_schema_revisions_class_dependency;

DO $open_dependencies$
DECLARE source TEXT;
BEGIN
    FOREACH source IN ARRAY ARRAY[
        'collections_history','hubuumclass_history','hubuumobject_history',
        'hubuumclass_relation_history','hubuumobject_relation_history',
        'export_templates_history','remote_targets_history','computed_field_history'
    ] LOOP
        EXECUTE format('DROP INDEX public.%I',source || '_open_dependency');
    END LOOP;
END
$open_dependencies$;

-- No retained eighth-kind work exists after the rollback guard above.
SELECT singleton FROM hubuum_control.task_policy WHERE singleton FOR UPDATE;
UPDATE hubuum_control.task_policy SET revision=revision+1,
    policy=jsonb_set(jsonb_set(policy,'{kinds}',
        (SELECT jsonb_agg(value ORDER BY ordinal) FROM jsonb_array_elements(policy->'kinds') WITH ORDINALITY e(value,ordinal) WHERE value->>'kind'<>'history_expiry')),
        '{scheduling,weights}',
        (SELECT jsonb_agg(value ORDER BY ordinal) FROM jsonb_array_elements(policy #> '{scheduling,weights}') WITH ORDINALITY e(value,ordinal) WHERE value->>'kind'<>'history_expiry'))
WHERE singleton;
ALTER TABLE public.tasks DROP CONSTRAINT tasks_kind_check; -- hubuum-compat: widen-enum-check
ALTER TABLE public.tasks ADD CONSTRAINT tasks_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling')) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT tasks_kind_check;
ALTER TABLE hubuum_control.task_accounting DROP CONSTRAINT task_accounting_kind_check; -- hubuum-compat: widen-enum-check
ALTER TABLE hubuum_control.task_accounting ADD CONSTRAINT task_accounting_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling')) NOT VALID;
ALTER TABLE hubuum_control.task_accounting VALIDATE CONSTRAINT task_accounting_kind_check;

ALTER TABLE public.tasks DROP CONSTRAINT tasks_wait_shape; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE public.tasks ADD CONSTRAINT tasks_wait_shape CHECK (
    (status = 'waiting') = (wait_token IS NOT NULL)
    AND (wait_token IS NULL OR wait_token <> '00000000-0000-0000-0000-000000000000'::UUID)
    AND (status <> 'waiting' OR task_checkpoint IS NOT NULL)
    AND (task_checkpoint IS NULL OR (
        kind IN ('export','backup')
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

CREATE OR REPLACE FUNCTION hubuum_task_capacity_rejection(candidate hubuum_control.task_accounting,
    check_outstanding BOOLEAN, check_execution BOOLEAN, check_resident BOOLEAN) RETURNS TEXT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE policy JSONB; occupied BIGINT; limit_value BIGINT;
BEGIN
    IF NOT check_execution OR check_outstanding OR check_resident THEN
        RETURN public.hubuum_task_capacity_rejection_before_scheduling(candidate,check_outstanding,check_execution,check_resident);
    END IF;
    SELECT p.policy INTO STRICT policy FROM hubuum_control.task_policy p WHERE singleton;
    SELECT count(*) INTO occupied FROM hubuum_control.task_accounting
        WHERE generation=candidate.generation AND lease_token IS NOT NULL
            AND task_identity<>candidate.task_identity AND internal=candidate.internal;
    IF occupied >= (policy #>> ARRAY[CASE WHEN candidate.internal THEN 'internal' ELSE 'deployment' END,'executing'])::BIGINT THEN
        RETURN CASE WHEN candidate.internal THEN 'task_capacity_internal' ELSE 'task_capacity_deployment' END;
    END IF;
    SELECT (value #>> '{capacity,executing}')::BIGINT INTO limit_value
        FROM jsonb_array_elements(policy->'kinds') WHERE value->>'kind'=candidate.kind;
    SELECT count(*) INTO occupied FROM hubuum_control.task_accounting
        WHERE generation=candidate.generation AND lease_token IS NOT NULL AND task_identity<>candidate.task_identity AND kind=candidate.kind;
    IF occupied >= limit_value THEN RETURN 'task_capacity_kind'; END IF;
    IF candidate.internal THEN RETURN NULL; END IF;
    SELECT count(*) INTO occupied FROM hubuum_control.task_accounting
        WHERE generation=candidate.generation AND lease_token IS NOT NULL AND NOT internal
            AND task_identity<>candidate.task_identity AND principal_identity=candidate.principal_identity;
    IF occupied >= (policy #>> '{principal,executing}')::BIGINT THEN RETURN 'task_capacity_principal'; END IF;
    IF EXISTS (SELECT identity FROM hubuum_control.task_accounting CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE generation=candidate.generation AND lease_token IS NOT NULL AND NOT internal
            AND task_identity<>candidate.task_identity AND identity=ANY(candidate.collection_identities)
        GROUP BY identity HAVING count(*) >= (policy #>> '{collection,executing}')::BIGINT) THEN
        RETURN 'task_capacity_collection';
    END IF;
    RETURN NULL;
END
$function$;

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
    IF jsonb_array_length(candidate->'kinds') IS DISTINCT FROM 7 THEN
        RAISE EXCEPTION 'Task policy must contain every task kind';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(candidate->'kinds');
    IF kinds IS DISTINCT FROM ARRAY['backup','export','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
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
    IF jsonb_typeof(s->'weights') IS DISTINCT FROM 'array' OR jsonb_array_length(s->'weights') <> 7 THEN
        RAISE EXCEPTION 'Every task kind requires a scheduling weight';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(s->'weights');
    IF kinds IS DISTINCT FROM ARRAY['backup','export','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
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
        count(*) FILTER (WHERE kinds && ARRAY['reindex','schema_validation']) AS internal,
        count(*) FILTER (WHERE kinds && ARRAY['import','export','backup','remote_call','schema_profiling']) AS ordinary FROM live),
    mode AS (SELECT CASE
        WHEN (settings->>'execution_slots')::INTEGER=1 THEN 'single_slot'
        WHEN slots <= (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_workers'
        WHEN internal < (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_internal_workers'
        WHEN ordinary=0 THEN 'no_ordinary_workers' END AS reason FROM pool CROSS JOIN policy)
    SELECT jsonb_build_object(
        'mode',CASE WHEN reason IS NULL THEN jsonb_build_object('mode','reserved') ELSE jsonb_build_object('mode','shared','reason',reason) END,
        'eligible_slots',slots,'internal_capable_slots',internal,
        'unsupported_kinds',(SELECT coalesce(jsonb_agg(kind),'[]') FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) kind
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
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 7
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling'] THEN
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
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) WITH ORDINALITY AS kinds(kind,ordinal)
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
        AND ((service.kind IN ('reindex','schema_validation') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND hubuum_control.task_row_admission_allowed(t)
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

CREATE OR REPLACE FUNCTION hubuum_account_task() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE candidate hubuum_control.task_accounting; previous hubuum_control.task_accounting;
    current_generation BIGINT; policy JSONB; rejection TEXT; identity UUID; restoring BOOLEAN; reconciling BOOLEAN;
BEGIN
    restoring := current_setting('hubuum.restore_identities',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF restoring THEN RETURN NULL; END IF;
    reconciling := current_setting('hubuum.reconcile_task_capacity',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF TG_OP='UPDATE' AND (NEW.status,NEW.request_payload,NEW.task_checkpoint,NEW.lease_token,NEW.processed_items)
        IS NOT DISTINCT FROM (OLD.status,OLD.request_payload,OLD.task_checkpoint,OLD.lease_token,OLD.processed_items) THEN RETURN NULL; END IF;
    IF TG_OP='DELETE' THEN
        UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0
        WHERE task_identity=(OLD.logical_identity #>> '{subject,identity,identity}')::UUID;
        RETURN NULL;
    END IF;
    identity := (NEW.logical_identity #>> '{subject,identity,identity}')::UUID;
    IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
    IF TG_OP='UPDATE' AND NEW.status NOT IN ('queued','validating','running','waiting')
        AND (COALESCE(octet_length(NEW.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.task_checkpoint),0)) <= (COALESCE(octet_length(OLD.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(OLD.task_checkpoint),0)) THEN
        -- Terminalization/redaction only releases capacity. Preserve work
        -- history and serialize on this owner without taking the policy lock.
        UPDATE hubuum_control.task_accounting SET outstanding=FALSE,lease_token=NULL,
            resident_input_bytes=(COALESCE(octet_length(NEW.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.task_checkpoint),0)),
            cumulative_items=cumulative_items+GREATEST(NEW.processed_items-processed_items,0),
            processed_items=NEW.processed_items
        WHERE task_identity=identity AND task_id=NEW.id;
        IF FOUND THEN RETURN NULL; END IF;
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT p.generation,p.policy INTO STRICT current_generation,policy FROM hubuum_control.task_policy p WHERE singleton;
    SELECT * INTO previous FROM hubuum_control.task_accounting WHERE task_identity=identity;
    candidate := previous;
    IF candidate.task_identity IS NULL THEN
        candidate.task_identity := identity;
        candidate.principal_identity := (NEW.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        IF NEW.status IN ('queued','validating','running','waiting') AND NEW.submitted_by IS NOT NULL AND candidate.principal_identity IS NULL THEN
            RAISE EXCEPTION 'task_capacity_identity_unavailable';
        END IF;
        candidate.collection_identities := CASE WHEN NEW.status IN ('queued','validating','running','waiting') THEN public.hubuum_task_collection_identities(NEW.logical_identity) ELSE '{}' END;
        candidate.kind := NEW.kind;
        candidate.internal := NEW.kind IN ('reindex','schema_validation');
        candidate.identity_resolved := TRUE;
        candidate.resident_output_bytes := 0;
        candidate.cumulative_input_bytes := 0;
        candidate.cumulative_output_bytes := 0;
        candidate.cumulative_items := 0;
        candidate.processed_items := NEW.processed_items;
    END IF;
    candidate.task_id := NEW.id;
    candidate.generation := current_generation;
    candidate.outstanding := NEW.status IN ('queued','validating','running','waiting');
    candidate.lease_token := CASE WHEN NEW.status IN ('validating','running') THEN NEW.lease_token ELSE NULL END;
    candidate.resident_input_bytes := (COALESCE(octet_length(NEW.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.task_checkpoint),0));
    IF candidate.lease_token IS NOT NULL AND candidate.lease_token IS DISTINCT FROM previous.lease_token THEN
        candidate.cumulative_input_bytes := candidate.cumulative_input_bytes + candidate.resident_input_bytes;
        IF candidate.cumulative_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
            RAISE EXCEPTION 'task_capacity_cumulative_work';
        END IF;
    END IF;
    candidate.cumulative_items := candidate.cumulative_items + GREATEST(NEW.processed_items-candidate.processed_items,0);
    candidate.processed_items := NEW.processed_items;
    IF NOT reconciling AND candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE)
        AND candidate.cumulative_input_bytes::NUMERIC+candidate.resident_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
        RAISE EXCEPTION 'task_capacity_cumulative_work';
    END IF;
    IF NOT reconciling AND (
       (candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE))
       OR (candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL)
       OR candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0)) THEN
        rejection := public.hubuum_task_capacity_rejection(candidate,
            candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE),
            candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL,
            candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0));
        IF rejection IS NOT NULL THEN RAISE EXCEPTION '%',rejection; END IF;
    END IF;
    INSERT INTO hubuum_control.task_accounting SELECT candidate.*
    ON CONFLICT (task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,outstanding=EXCLUDED.outstanding,
        lease_token=EXCLUDED.lease_token,generation=EXCLUDED.generation,resident_input_bytes=EXCLUDED.resident_input_bytes,
        cumulative_input_bytes=EXCLUDED.cumulative_input_bytes,cumulative_items=EXCLUDED.cumulative_items,processed_items=EXCLUDED.processed_items;
    RETURN NULL;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_backfill_task_capacity(batch_limit INTEGER) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; principal UUID; collections UUID[]; resolved BOOLEAN;
    current_generation BIGINT; changed INTEGER := 0;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    IF batch_limit NOT BETWEEN 1 AND 1000 THEN RAISE EXCEPTION 'Task backfill batch must be between 1 and 1000'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT generation INTO STRICT current_generation FROM hubuum_control.task_policy WHERE singleton;
    FOR task IN SELECT t.* FROM public.tasks t
        WHERE NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::UUID)
        ORDER BY t.id FOR UPDATE OF t SKIP LOCKED LIMIT batch_limit LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        principal := (task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        resolved := task.submitted_by IS NULL OR principal IS NOT NULL;
        collections := '{}';
        IF task.status IN ('queued','validating','running','waiting') THEN
            BEGIN
                collections := public.hubuum_task_collection_identities(task.logical_identity);
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'task_capacity_identity_unavailable' THEN RAISE; END IF;
                resolved := FALSE;
            END;
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,collection_identities,kind,internal,identity_resolved,
             outstanding,lease_token,generation,resident_input_bytes,resident_output_bytes,processed_items,cumulative_items)
        VALUES (identity,task.id,principal,collections,task.kind,task.kind IN ('reindex','schema_validation'),resolved,
            task.status IN ('queued','validating','running','waiting'),task.lease_token,current_generation,
            (COALESCE(octet_length(task.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(task.task_checkpoint),0)),public.hubuum_task_output_bytes(task.id),task.processed_items,task.processed_items);
        changed := changed+1;
    END LOOP;
    RETURN changed;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_reconcile_task_capacity_without_scheduling() RETURNS VOID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; current_generation BIGINT;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    UPDATE hubuum_control.task_policy SET generation=generation+1 WHERE singleton RETURNING generation INTO current_generation;
    UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0;
    FOR task IN SELECT * FROM public.tasks ORDER BY id LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        -- Only terminal tasks are currently restorable. New repair work is
        -- admitted after reconciliation using fresh identities and leases.
        IF task.status IN ('queued','validating','running','waiting') OR task.lease_token IS NOT NULL THEN
            RAISE EXCEPTION 'task_capacity_reconciliation_required';
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,kind,internal,outstanding,generation,resident_input_bytes,resident_output_bytes,processed_items)
        VALUES (identity,task.id,(task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            task.kind,task.kind IN ('reindex','schema_validation'),FALSE,current_generation,
            (COALESCE(octet_length(task.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(task.task_checkpoint),0)),public.hubuum_task_output_bytes(task.id),task.processed_items)
        ON CONFLICT(task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,generation=EXCLUDED.generation,
            resident_input_bytes=EXCLUDED.resident_input_bytes,resident_output_bytes=EXCLUDED.resident_output_bytes,processed_items=EXCLUDED.processed_items;
    END LOOP;
END
$function$;
SELECT public.hubuum_validate_task_policy(policy) FROM hubuum_control.task_policy WHERE singleton;


CREATE OR REPLACE FUNCTION public.hubuum_manage_logical_identity()
RETURNS TRIGGER LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE
    layout RECORD;
    source_row JSONB := to_jsonb(NEW);
    previous_row JSONB := CASE WHEN TG_OP = 'UPDATE' THEN to_jsonb(OLD) ELSE NULL END;
    evidence JSONB;
    subject JSONB;
    class_reference JSONB;
    restored_sources JSONB;
    trusted_restore BOOLEAN := current_setting('hubuum.restore_identities', TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user, current_user, 'MEMBER');
BEGIN
    IF trusted_restore THEN
        IF NEW.logical_identity IS NULL THEN
            RAISE EXCEPTION 'Restore requires upgraded logical identity evidence' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO STRICT layout FROM public.hubuum_identity_layout() WHERE relation_name = TG_TABLE_NAME;
    IF TG_OP = 'INSERT' AND NEW.logical_identity IS NOT NULL
        AND layout.mode NOT IN ('history', 'schema_history') THEN
        IF TG_TABLE_NAME = 'restore_success_receipts' AND pg_has_role(session_user, current_user, 'MEMBER') THEN
            -- The executor copies the pre-replacement requester evidence from
            -- its retained stage. It must not resolve that integer after restore.
            RETURN NEW;
        END IF;
        RAISE EXCEPTION 'New records cannot supply logical identity evidence' USING ERRCODE = '23514';
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.logical_identity IS DISTINCT FROM OLD.logical_identity THEN
            RAISE EXCEPTION 'Logical identity evidence cannot be supplied by an update' USING ERRCODE = '23514';
        END IF;
        evidence := COALESCE(OLD.logical_identity, public.hubuum_legacy_identity(TG_TABLE_NAME, previous_row));
        previous_row := jsonb_set(previous_row, '{logical_identity}', evidence);
        subject := evidence->'subject';
        IF layout.mode = 'resource'
            AND (source_row - 'logical_identity') IS DISTINCT FROM (previous_row - 'logical_identity') THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode IN ('resource', 'principal', 'task') THEN
        IF NEW.logical_identity IS NOT NULL THEN
            RAISE EXCEPTION 'New resources must mint a fresh logical identity' USING ERRCODE = '23514';
        END IF;
        subject := jsonb_build_object('kind', CASE WHEN layout.mode = 'resource' THEN 'resource' ELSE layout.mode END,
            'identity', public.hubuum_known_identity(gen_random_uuid()));
        IF layout.mode = 'resource' THEN
            subject := subject || jsonb_build_object('version', gen_random_uuid());
        END IF;
    ELSIF layout.mode = 'history' THEN
        subject := NEW.logical_identity->'subject';
        IF subject IS NULL THEN
            -- Deletion can race a bounded backfill before its live row is visited.
            subject := public.hubuum_legacy_identity(TG_TABLE_NAME, source_row)->'subject';
        END IF;
        IF NEW.op = 'D' THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode = 'principal_extension' THEN
        class_reference := public.hubuum_identity_reference('principal', (source_row->>'id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'principal', 'identity', class_reference->'reference');
    ELSIF layout.mode IN ('definition_history', 'schema_revision', 'schema_history') THEN
        class_reference := public.hubuum_identity_reference('class', (source_row->>'class_id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'resource', 'identity',
            COALESCE(source_row #> '{snapshot,logical_identity,subject,identity}', class_reference->'reference'),
            'version', gen_random_uuid());
    ELSIF layout.family = 'event' THEN
        subject := jsonb_build_object('kind', 'event', 'identity', source_row->'event_id');
    END IF;
    -- Closure changes neither the captured references nor the historical UUID.
    IF TG_OP = 'UPDATE' AND layout.mode IN ('history', 'definition_history', 'schema_history') THEN
        NEW.logical_identity := evidence;
    ELSE
        -- A history snapshot and a refresh of the same immutable version must
        -- retain the sources represented by its payload. A genuinely authored
        -- version has a new UUID and intentionally starts a new ancestry.
        evidence := COALESCE(evidence, source_row->'logical_identity');
        IF (TG_OP = 'INSERT' AND layout.mode = 'history')
            OR subject->>'version' = evidence #>> '{subject,version}' THEN
            SELECT jsonb_object_agg(key, value) INTO restored_sources
            FROM jsonb_each(COALESCE(evidence->'references', '{}'::jsonb))
            WHERE key LIKE '/restore_source_versions/%'
               OR key LIKE '/restore_unknown_source_versions/%';
        END IF;
        NEW.logical_identity := jsonb_build_object('subject', subject, 'references',
            public.hubuum_capture_identity_references(source_row, previous_row, FALSE)
                || COALESCE(restored_sources, '{}'::jsonb));
    END IF;
    RETURN NEW;
END
$function$;
DROP FUNCTION public.hubuum_history_policy_references(TEXT,JSONB,JSONB,JSONB);

CREATE OR REPLACE FUNCTION public.hubuum_rotate_application_for_restore()
RETURNS BOOLEAN LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority JSONB; empty_authority BOOLEAN; task_activation JSONB;
BEGIN
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE;
    UPDATE hubuum_control.deletion_authority SET material=material WHERE id=1;
    SELECT activation INTO STRICT task_activation FROM hubuum_control.task_retention_control WHERE id=1 FOR UPDATE;
    UPDATE hubuum_control.task_retention_control SET reapplied_incarnation=NULL,reapplied_revision=NULL WHERE id=1;
    empty_authority := authority->'intents'='{}'::jsonb AND task_activation->>'state'='disabled';
    UPDATE hubuum_control.application_control SET incarnation=gen_random_uuid(),archive_dataset=gen_random_uuid(),reapplication_revision=NULL,
        released_revision=CASE WHEN empty_authority THEN (authority->>'revision')::bigint END,
        checkpoint=NULL,pending_restore=NOT empty_authority WHERE id=1;
    RETURN empty_authority;
END $$;


CREATE OR REPLACE FUNCTION public.hubuum_task_control_capture() RETURNS JSON
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $$
    WITH position AS MATERIALIZED (SELECT pg_current_wal_insert_lsn() AS lsn)
    SELECT json_build_object('task_control',public.hubuum_task_control_read(),
        'deletion',d.material,'application',public.hubuum_application_control_read(),
        'system_identifier',(pg_control_system()).system_identifier::text,
        'wal_file',pg_walfile_name(position.lsn),'lsn',position.lsn::text,
        'task_reapplication',CASE WHEN c.reapplied_revision<=c.revision AND c.reapplied_incarnation=a.incarnation
           THEN json_build_object('incarnation',c.reapplied_incarnation,'task_revision',c.reapplied_revision) END)
    FROM hubuum_control.deletion_authority d CROSS JOIN hubuum_control.task_retention_control c
    CROSS JOIN hubuum_control.application_control a CROSS JOIN position
    WHERE d.id=1 AND c.id=1 AND a.id=1
$$;

CREATE OR REPLACE FUNCTION public.hubuum_register_runtime_isolated(registration UUID, ownership UUID, isolation_domain JSONB)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Deletion authority is unavailable; runtime startup denied'; END IF;
    -- Serialize capacity checks without excluding ordinary authority readers.
    -- Touch the tuple so an old repeatable-read registration cannot count an
    -- obsolete registry after another registration has committed.
    UPDATE hubuum_control.application_control SET incarnation=incarnation WHERE id=1;
    IF NOT FOUND THEN RAISE EXCEPTION 'Application control is unavailable; runtime startup denied'; END IF;
    IF public.hubuum_deletion_exposure_allowed() IS NOT TRUE OR
       (SELECT count(*) FROM hubuum_control.runtime_registrations) >= 1024 THEN RETURN FALSE; END IF;
    INSERT INTO hubuum_control.runtime_registrations (id, ownership_token, isolation)
        VALUES (registration, ownership, isolation_domain);
    RETURN TRUE;
END $$;
DROP FUNCTION public.hubuum_history_archive_resource_available(UUID);
DROP FUNCTION IF EXISTS public.hubuum_register_history_runtime(UUID,UUID,JSONB);
DROP FUNCTION IF EXISTS public.hubuum_history_runtime_register(UUID,UUID,JSONB,SMALLINT);
ALTER TABLE hubuum_control.runtime_registrations DROP COLUMN IF EXISTS history_protocol;

DROP FUNCTION IF EXISTS public.hubuum_history_requested_as_of_visible(TEXT,UUID,TIMESTAMPTZ);
DROP FUNCTION IF EXISTS public.hubuum_history_as_of_visible(TEXT,JSONB,TIMESTAMPTZ,TIMESTAMPTZ);
DROP FUNCTION IF EXISTS public.hubuum_history_version_visible(TEXT,JSONB);
DROP FUNCTION IF EXISTS public.hubuum_history_expiry_remove(JSONB,UUID,UUID,UUID,TEXT,UUID,BIGINT);
DROP FUNCTION IF EXISTS public.hubuum_history_expiry_clock(TIMESTAMPTZ);
DROP FUNCTION IF EXISTS public.hubuum_history_expiry_admit(JSONB,JSONB,UUID,BIGINT);
DROP FUNCTION IF EXISTS public.hubuum_history_expiry_dependency(TEXT,JSONB);
DROP FUNCTION IF EXISTS public.hubuum_history_expiry_sync();
DROP TABLE IF EXISTS hubuum_control.history_expiry_members;

DROP FUNCTION public.hubuum_history_lifecycle_commit(JSONB,JSONB,UUID,BIGINT);
DROP FUNCTION public.hubuum_history_lifecycle_capture();
DROP FUNCTION public.hubuum_history_logical_bytes_v1(JSONB);
DROP FUNCTION hubuum_control.history_logical_bytes_v1(JSONB,INTEGER);
DROP FUNCTION IF EXISTS public.hubuum_history_producers_fenced(UUID,BIGINT);
DROP FUNCTION public.hubuum_history_read_authority(UUID,UUID,BOOLEAN);
DROP FUNCTION public.hubuum_history_publication_generation();
DROP FUNCTION public.hubuum_history_publication_admit(UUID,UUID,TEXT,UUID,UUID,UUID,BIGINT,BIGINT,BIGINT,UUID);
DROP FUNCTION public.hubuum_history_publication_execution(UUID,UUID,UUID,BIGINT,BIGINT,BIGINT,TEXT,BIGINT);
DROP FUNCTION public.hubuum_history_publication_settle(UUID,UUID);
DROP FUNCTION public.hubuum_history_producer_execution(UUID,UUID,UUID);
DROP FUNCTION public.hubuum_history_producer_admit(UUID,UUID,UUID,UUID,UUID,UUID,UUID,BIGINT,BIGINT,BIGINT);
DROP FUNCTION public.hubuum_history_producer_settle(UUID,UUID,UUID);
DROP FUNCTION public.hubuum_history_archive_publication_claim(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,JSONB);
DROP FUNCTION public.hubuum_history_producer_claim_execution(UUID,UUID,UUID);
DROP TABLE hubuum_control.history_archive_publication_claims;
DROP TABLE hubuum_control.history_publication_producers;
DROP TABLE hubuum_control.history_publication_owners;
DROP TABLE hubuum_control.history_publication_control;
DROP TABLE hubuum_control.history_lifecycle_control;
DROP FUNCTION hubuum_control.history_read_revision(JSONB);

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
    FOR expired IN DELETE FROM hubuum_control.history_archive_captures WHERE id IN
        (SELECT id FROM hubuum_control.history_archive_captures WHERE expires_at<=clock_timestamp() ORDER BY expires_at,id LIMIT 16 FOR UPDATE) RETURNING bytes LOOP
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
ALTER TABLE hubuum_control.history_archive_captures DROP COLUMN publication_claimed;

DROP INDEX public.tasks_history_expiry_recovery_active;
DROP INDEX public.tasks_history_expiry_recovery;

-- Preserve the seven-kind discovery contract while changing the expiry arm.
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
        WHEN 'import' THEN ARRAY['kind','dry_run','atomicity','collision_policy','permission_policy','has_failed_items']
        WHEN 'export' THEN ARRAY['kind','scope_kind','target','template_id','missing_data_policy','max_items','max_output_bytes','warning_count','truncated','output']
        WHEN 'backup' THEN ARRAY['kind','include_history','output']
        WHEN 'schema_profiling' THEN ARRAY['kind','class_id','output']
        WHEN 'schema_validation' THEN ARRAY['kind','class_id','schema_revision','work_kind']
        WHEN 'reindex' THEN ARRAY['kind','class_id','computation_revision']
        WHEN 'remote_call' THEN ARRAY['kind','remote_target_id','target']
        ELSE NULL END;
    IF allowed IS NULL OR (data - allowed) <> '{}'::jsonb THEN RETURN false; END IF;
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
-- End history_lifecycle

-- Begin idle_task_scheduling
CREATE OR REPLACE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 7
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling'] THEN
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
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) WITH ORDINALITY AS kinds(kind,ordinal)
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
        AND ((service.kind IN ('reindex','schema_validation') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND public.hubuum_task_admission_allowed(t.id)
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

CREATE OR REPLACE FUNCTION public.hubuum_task_admission_allowed(task INTEGER) RETURNS BOOLEAN
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT EXISTS (SELECT 1 FROM public.tasks t CROSS JOIN hubuum_control.application_control a
        CROSS JOIN hubuum_control.task_retention_control c
        WHERE t.id=task AND a.id=1 AND c.id=1 AND public.hubuum_task_details_visible(t.id)
        AND ((t.receipt_generation IS NULL AND (t.idempotency_key IS NULL OR c.activation->>'state'='disabled'))
          OR (t.receipt_checkpoint IS NOT NULL AND c.activation->>'state'='protected'
            AND t.receipt_incarnation=a.incarnation AND EXISTS (
                SELECT 1 FROM hubuum_control.task_receipts r
                WHERE r.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid
                  AND r.generation=t.receipt_generation
                  AND r.material #>> '{outcome,state}'='may_execute'))))
$$;
DROP FUNCTION IF EXISTS hubuum_control.task_row_admission_allowed(public.tasks);
-- End idle_task_scheduling

-- Begin history_archive_reads
-- Removing this restriction beside retained online-expiry authority would make
-- an older producer unsafe. Require explicit qualified forward integration.
DO $$ BEGIN
    IF to_regclass('hubuum_control.history_lifecycle_control') IS NOT NULL
        OR to_regclass('hubuum_control.history_expiry_members') IS NOT NULL
        OR to_regclass('hubuum_control.history_publication_control') IS NOT NULL
        OR to_regclass('hubuum_control.history_publication_owners') IS NOT NULL THEN
        RAISE EXCEPTION 'Cannot remove Legacy archive restriction beside history lifecycle authority';
    END IF;
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_catalogs) OR EXISTS(SELECT 1 FROM hubuum_control.history_archive_captures) THEN
        RAISE EXCEPTION 'Cannot discard retained archive catalog or query pins';
    END IF;
END $$;
DROP FUNCTION public.hubuum_history_archive_capture_save(jsonb,bigint,uuid,uuid,uuid,bigint);
DROP FUNCTION public.hubuum_history_archive_capture_read(uuid,uuid,boolean,uuid,uuid,uuid,bigint);
DROP FUNCTION public.hubuum_history_archive_catalog_publish(uuid,bigint,jsonb,uuid,uuid,uuid,bigint);
DROP FUNCTION public.hubuum_history_archive_catalog_read(uuid,boolean,uuid,uuid,uuid,bigint);
DROP TABLE hubuum_control.history_archive_captures,hubuum_control.history_archive_capture_capacity,hubuum_control.history_archive_catalogs;
DROP FUNCTION public.hubuum_archive_history_entry(uuid,uuid,uuid,bigint);
DROP FUNCTION public.hubuum_archive_history_requires_legacy_runtime();
-- End history_archive_reads

-- Begin api_request_admission
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.api_request_owners) THEN
        RAISE EXCEPTION 'Request owners must settle before rolling back API admission';
    END IF;
END $$;

DROP FUNCTION public.hubuum_api_request_settle(UUID);
DROP FUNCTION public.hubuum_api_request_execution(UUID);
DROP FUNCTION public.hubuum_api_request_admit(INTEGER,TEXT,BIGINT);
DROP FUNCTION public.hubuum_api_request_policy_replace(BIGINT,JSONB);
DROP FUNCTION public.hubuum_api_request_policy_read();
DROP TABLE hubuum_control.api_request_owners;
DROP TABLE hubuum_control.api_request_policy;
-- End api_request_admission

-- Begin task_waiting
-- A checkpoint cannot be discarded into an older worker's replay path.
DO $rollback$
BEGIN
    IF EXISTS (SELECT 1 FROM tasks WHERE status = 'waiting' OR task_checkpoint IS NOT NULL OR wait_token IS NOT NULL) THEN
        RAISE EXCEPTION 'Drain or cancel checkpointed tasks before reverting durable waits';
    END IF;
END
$rollback$;

DROP TRIGGER task_checkpoint_cleanup ON tasks;
DROP FUNCTION hubuum_clear_terminal_task_checkpoint();
ALTER TABLE tasks DROP CONSTRAINT tasks_wait_shape;
ALTER TABLE tasks DROP CONSTRAINT tasks_status_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_status_check CHECK (
    status IN ('queued','validating','running','succeeded','failed','partially_succeeded','cancelled')
) NOT VALID;
ALTER TABLE tasks VALIDATE CONSTRAINT tasks_status_check;
DROP INDEX idx_tasks_active_capacity_with_waiting;
DROP INDEX tasks_execution_deadline_waiting_idx;

CREATE OR REPLACE FUNCTION hubuum_account_task() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE candidate hubuum_control.task_accounting; previous hubuum_control.task_accounting;
    current_generation BIGINT; policy JSONB; rejection TEXT; identity UUID; restoring BOOLEAN; reconciling BOOLEAN;
BEGIN
    restoring := current_setting('hubuum.restore_identities',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF restoring THEN RETURN NULL; END IF;
    reconciling := current_setting('hubuum.reconcile_task_capacity',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF TG_OP='UPDATE' AND (NEW.status,NEW.request_payload,NEW.lease_token,NEW.processed_items)
        IS NOT DISTINCT FROM (OLD.status,OLD.request_payload,OLD.lease_token,OLD.processed_items) THEN RETURN NULL; END IF;
    IF TG_OP='DELETE' THEN
        UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0
        WHERE task_identity=(OLD.logical_identity #>> '{subject,identity,identity}')::UUID;
        RETURN NULL;
    END IF;
    identity := (NEW.logical_identity #>> '{subject,identity,identity}')::UUID;
    IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
    IF TG_OP='UPDATE' AND NEW.status NOT IN ('queued','validating','running')
        AND COALESCE(octet_length(NEW.request_payload::TEXT),0) <= COALESCE(octet_length(OLD.request_payload::TEXT),0) THEN
        -- Terminalization/redaction only releases capacity. Preserve work
        -- history and serialize on this owner without taking the policy lock.
        UPDATE hubuum_control.task_accounting SET outstanding=FALSE,lease_token=NULL,
            resident_input_bytes=COALESCE(octet_length(NEW.request_payload::TEXT),0),
            cumulative_items=cumulative_items+GREATEST(NEW.processed_items-processed_items,0),
            processed_items=NEW.processed_items
        WHERE task_identity=identity AND task_id=NEW.id;
        IF FOUND THEN RETURN NULL; END IF;
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT p.generation,p.policy INTO STRICT current_generation,policy FROM hubuum_control.task_policy p WHERE singleton;
    SELECT * INTO previous FROM hubuum_control.task_accounting WHERE task_identity=identity;
    candidate := previous;
    IF candidate.task_identity IS NULL THEN
        candidate.task_identity := identity;
        candidate.principal_identity := (NEW.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        IF NEW.status IN ('queued','validating','running') AND NEW.submitted_by IS NOT NULL AND candidate.principal_identity IS NULL THEN
            RAISE EXCEPTION 'task_capacity_identity_unavailable';
        END IF;
        candidate.collection_identities := CASE WHEN NEW.status IN ('queued','validating','running') THEN public.hubuum_task_collection_identities(NEW.logical_identity) ELSE '{}' END;
        candidate.kind := NEW.kind;
        candidate.internal := NEW.kind IN ('reindex','schema_validation');
        candidate.identity_resolved := TRUE;
        candidate.resident_output_bytes := 0;
        candidate.cumulative_input_bytes := 0;
        candidate.cumulative_output_bytes := 0;
        candidate.cumulative_items := 0;
        candidate.processed_items := NEW.processed_items;
    END IF;
    candidate.task_id := NEW.id;
    candidate.generation := current_generation;
    candidate.outstanding := NEW.status IN ('queued','validating','running');
    candidate.lease_token := CASE WHEN NEW.status IN ('validating','running') THEN NEW.lease_token ELSE NULL END;
    candidate.resident_input_bytes := COALESCE(octet_length(NEW.request_payload::TEXT),0);
    IF candidate.lease_token IS NOT NULL AND candidate.lease_token IS DISTINCT FROM previous.lease_token THEN
        candidate.cumulative_input_bytes := candidate.cumulative_input_bytes + candidate.resident_input_bytes;
        IF candidate.cumulative_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
            RAISE EXCEPTION 'task_capacity_cumulative_work';
        END IF;
    END IF;
    candidate.cumulative_items := candidate.cumulative_items + GREATEST(NEW.processed_items-candidate.processed_items,0);
    candidate.processed_items := NEW.processed_items;
    IF NOT reconciling AND candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE)
        AND candidate.cumulative_input_bytes::NUMERIC+candidate.resident_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
        RAISE EXCEPTION 'task_capacity_cumulative_work';
    END IF;
    IF NOT reconciling AND (
       (candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE))
       OR (candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL)
       OR candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0)) THEN
        rejection := public.hubuum_task_capacity_rejection(candidate,
            candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE),
            candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL,
            candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0));
        IF rejection IS NOT NULL THEN RAISE EXCEPTION '%',rejection; END IF;
    END IF;
    INSERT INTO hubuum_control.task_accounting SELECT candidate.*
    ON CONFLICT (task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,outstanding=EXCLUDED.outstanding,
        lease_token=EXCLUDED.lease_token,generation=EXCLUDED.generation,resident_input_bytes=EXCLUDED.resident_input_bytes,
        cumulative_input_bytes=EXCLUDED.cumulative_input_bytes,cumulative_items=EXCLUDED.cumulative_items,processed_items=EXCLUDED.processed_items;
    RETURN NULL;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_backfill_task_capacity(batch_limit INTEGER) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; principal UUID; collections UUID[]; resolved BOOLEAN;
    current_generation BIGINT; changed INTEGER := 0;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    IF batch_limit NOT BETWEEN 1 AND 1000 THEN RAISE EXCEPTION 'Task backfill batch must be between 1 and 1000'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT generation INTO STRICT current_generation FROM hubuum_control.task_policy WHERE singleton;
    FOR task IN SELECT t.* FROM public.tasks t
        WHERE NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::UUID)
        ORDER BY t.id FOR UPDATE OF t SKIP LOCKED LIMIT batch_limit LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        principal := (task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        resolved := task.submitted_by IS NULL OR principal IS NOT NULL;
        collections := '{}';
        IF task.status IN ('queued','validating','running') THEN
            BEGIN
                collections := public.hubuum_task_collection_identities(task.logical_identity);
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'task_capacity_identity_unavailable' THEN RAISE; END IF;
                resolved := FALSE;
            END;
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,collection_identities,kind,internal,identity_resolved,
             outstanding,lease_token,generation,resident_input_bytes,resident_output_bytes,processed_items,cumulative_items)
        VALUES (identity,task.id,principal,collections,task.kind,task.kind IN ('reindex','schema_validation'),resolved,
            task.status IN ('queued','validating','running'),task.lease_token,current_generation,
            COALESCE(octet_length(task.request_payload::TEXT),0),public.hubuum_task_output_bytes(task.id),task.processed_items,task.processed_items);
        changed := changed+1;
    END LOOP;
    RETURN changed;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_reconcile_task_capacity_without_scheduling() RETURNS VOID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; current_generation BIGINT;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    UPDATE hubuum_control.task_policy SET generation=generation+1 WHERE singleton RETURNING generation INTO current_generation;
    UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0;
    FOR task IN SELECT * FROM public.tasks ORDER BY id LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        -- Only terminal tasks are currently restorable. New repair work is
        -- admitted after reconciliation using fresh identities and leases.
        IF task.status IN ('queued','validating','running') OR task.lease_token IS NOT NULL THEN
            RAISE EXCEPTION 'task_capacity_reconciliation_required';
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,kind,internal,outstanding,generation,resident_input_bytes,resident_output_bytes,processed_items)
        VALUES (identity,task.id,(task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            task.kind,task.kind IN ('reindex','schema_validation'),FALSE,current_generation,
            COALESCE(octet_length(task.request_payload::TEXT),0),public.hubuum_task_output_bytes(task.id),task.processed_items)
        ON CONFLICT(task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,generation=EXCLUDED.generation,
            resident_input_bytes=EXCLUDED.resident_input_bytes,resident_output_bytes=EXCLUDED.resident_output_bytes,processed_items=EXCLUDED.processed_items;
    END LOOP;
END
$function$;

ALTER TABLE tasks DROP COLUMN wait_token, DROP COLUMN task_checkpoint;
-- End task_waiting

-- Begin task_retention
LOCK TABLE hubuum_control.deletion_authority IN ACCESS EXCLUSIVE MODE;
LOCK TABLE hubuum_control.task_retention_control IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.task_retention_control WHERE activation->>'state'<>'disabled' OR revision<>0)
       OR EXISTS (SELECT 1 FROM hubuum_control.task_receipts)
       OR EXISTS (SELECT 1 FROM hubuum_control.task_purge_batches)
       OR EXISTS (SELECT 1 FROM hubuum_control.task_retention_holds)
       OR EXISTS (SELECT 1 FROM public.tasks WHERE receipt_generation IS NOT NULL OR retention_policy_revision IS NOT NULL OR details_purge_pending OR recovery_unavailable) THEN
        RAISE EXCEPTION 'Cannot downgrade retained task receipts, retention decisions or admission bindings';
    END IF;
END $$;
DROP INDEX public.task_retention_terminal_settlement;
DROP FUNCTION public.hubuum_task_receipt_settlement_pending(INTEGER);
DROP FUNCTION public.hubuum_task_purge_execute(JSONB,JSONB,INTEGER,BIGINT);
ALTER FUNCTION public.hubuum_guard_artifact_attempt() RESET search_path;
ALTER FUNCTION public.hubuum_guard_artifact_chunk() RESET search_path;
DROP FUNCTION public.hubuum_task_purges_pending(INTEGER);
DROP FUNCTION public.hubuum_task_purge_prepare(UUID,TEXT,INTEGER);
DROP FUNCTION public.hubuum_task_purge_block(UUID,TEXT,TIMESTAMPTZ);
DROP FUNCTION public.hubuum_task_receipts_expire(BIGINT, TIMESTAMPTZ, JSONB, BIGINT, UUID, UUID);
DROP FUNCTION public.hubuum_task_receipts_expired(INTEGER);
DROP FUNCTION public.hubuum_task_admissions_pending(INTEGER);
CREATE OR REPLACE FUNCTION public.hubuum_rotate_application_for_restore()
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority JSONB; empty_authority BOOLEAN;
BEGIN
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE;
    UPDATE hubuum_control.deletion_authority SET material=material WHERE id=1;
    empty_authority := authority->'intents' = '{}'::jsonb;
    UPDATE hubuum_control.application_control SET incarnation=gen_random_uuid(),archive_dataset=gen_random_uuid(), reapplication_revision=NULL,
        released_revision=CASE WHEN empty_authority THEN (authority->>'revision')::bigint END,
        checkpoint=NULL, pending_restore=NOT empty_authority WHERE id=1;
    RETURN empty_authority;
END $$;
DROP TRIGGER task_retention_policy ON public.tasks;
DROP FUNCTION public.hubuum_pin_task_retention_policy();
DROP FUNCTION public.hubuum_task_receipt_activate(INTEGER, UUID, UUID, BIGINT, BIGINT, UUID, UUID, TEXT);
DROP FUNCTION public.hubuum_task_admission_lock();
DROP FUNCTION public.hubuum_task_receipt_settle(INTEGER, BIGINT, TEXT);
DROP FUNCTION public.hubuum_task_receipt_admit(INTEGER, BIGINT, TEXT, TEXT);
DROP TRIGGER task_retention_guard ON public.class_computation_state;
DROP TRIGGER task_retention_guard ON public.schema_repair_reports;
DROP TRIGGER task_retention_guard ON public.schema_impact_findings;
DROP TRIGGER task_retention_guard ON public.schema_validation_work;
DROP TRIGGER task_retention_guard ON public.remote_call_results;
DROP TRIGGER task_retention_guard ON public.schema_profile_outputs;
DROP TRIGGER task_retention_guard ON public.backup_task_outputs;
DROP TRIGGER task_retention_guard ON public.export_task_outputs;
DROP TRIGGER task_retention_guard ON public.import_task_results;
DROP FUNCTION public.hubuum_guard_task_detail_write();
-- Restore the scheduler before removing receipt eligibility helpers.
CREATE OR REPLACE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 7
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling'] THEN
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
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) WITH ORDINALITY AS kinds(kind,ordinal)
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
        AND ((service.kind IN ('reindex','schema_validation') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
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
DROP FUNCTION public.hubuum_task_admission_allowed(INTEGER);
DROP FUNCTION public.hubuum_task_outputs_visible(INTEGER);
DROP FUNCTION public.hubuum_task_details_visible(INTEGER);
DROP FUNCTION public.hubuum_task_receipt_for_task(UUID);
DROP FUNCTION public.hubuum_task_receipt_read(UUID, TEXT);
DROP FUNCTION public.hubuum_task_artifact_cleanup_allowed(UUID);
DROP FUNCTION public.hubuum_task_retention_lock();
DROP FUNCTION public.hubuum_task_control_capture();
DROP FUNCTION public.hubuum_task_control_read();
DROP FUNCTION public.hubuum_task_retention_read();
DROP INDEX public.import_task_results_purge;
DROP INDEX public.task_claim_order;
DROP INDEX public.task_stable_identity;
DROP INDEX public.task_retention_eligible;
DROP INDEX public.task_legacy_submission_key;
ALTER TABLE public.tasks ADD CONSTRAINT tasks_submitted_by_idempotency_key_key UNIQUE(submitted_by,idempotency_key);
ALTER TABLE public.tasks DROP CONSTRAINT task_receipt_admission_pair;
ALTER TABLE public.tasks DROP COLUMN recovery_unavailable;
ALTER TABLE public.tasks DROP COLUMN details_purge_pending;
ALTER TABLE public.tasks DROP COLUMN detail_expires_at;
ALTER TABLE public.tasks DROP COLUMN retention_policy_revision;
ALTER TABLE public.tasks DROP COLUMN admission_event;
ALTER TABLE public.tasks DROP COLUMN receipt_checkpoint;
ALTER TABLE public.tasks DROP COLUMN receipt_legacy;
ALTER TABLE public.tasks DROP COLUMN receipt_protection_deadline;
ALTER TABLE public.tasks DROP COLUMN receipt_created_revision;
ALTER TABLE public.tasks DROP COLUMN receipt_incarnation;
ALTER TABLE public.tasks DROP COLUMN receipt_generation;
DROP TABLE hubuum_control.task_purge_targets;
DROP TABLE hubuum_control.task_purge_batches;
DROP TABLE hubuum_control.task_retention_holds;
DROP TABLE hubuum_control.task_receipts;
DROP TABLE hubuum_control.task_retention_policies;
DROP TABLE hubuum_control.task_retention_control;
-- End task_retention

-- Begin task_scheduling
DROP TRIGGER task_worker_heartbeat ON tasks;
DROP FUNCTION hubuum_renew_task_worker();
DROP FUNCTION hubuum_schedule_task(UUID,TEXT[],BIGINT);
DROP FUNCTION hubuum_task_capacity_snapshot();
ALTER FUNCTION hubuum_task_capacity_snapshot_without_scheduling() RENAME TO hubuum_task_capacity_snapshot;
DROP FUNCTION hubuum_task_scheduling_snapshot();
DROP FUNCTION hubuum_reconcile_task_capacity();
ALTER FUNCTION hubuum_reconcile_task_capacity_without_scheduling() RENAME TO hubuum_reconcile_task_capacity;
DROP FUNCTION hubuum_validate_task_policy(JSONB);
ALTER FUNCTION hubuum_validate_task_admission_policy(JSONB) RENAME TO hubuum_validate_task_policy;
UPDATE hubuum_control.task_policy SET policy=policy-'scheduling';
DROP TRIGGER task_scheduler_group ON public.tasks;
DROP FUNCTION hubuum_register_task_principal();
DROP INDEX public.tasks_scheduler_queue;
DROP FUNCTION hubuum_task_capacity_rejection(hubuum_control.task_accounting,BOOLEAN,BOOLEAN,BOOLEAN);
ALTER FUNCTION hubuum_task_capacity_rejection_before_scheduling(hubuum_control.task_accounting,BOOLEAN,BOOLEAN,BOOLEAN)
    RENAME TO hubuum_task_capacity_rejection;
DROP TABLE hubuum_control.task_workers,hubuum_control.task_principal_service,hubuum_control.task_scheduler;
DROP INDEX hubuum_control.task_accounting_occupied;
-- End task_scheduling

-- Begin protected_deletion_audit
LOCK TABLE hubuum_control.deletion_authority IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.deletion_authority WHERE material->>'format' = '3') THEN
        RAISE EXCEPTION 'Cannot downgrade retained protected deletion audit evidence';
    END IF;
END $$;
ALTER TABLE hubuum_control.deletion_authority DROP CONSTRAINT deletion_authority_material_check;
ALTER TABLE hubuum_control.deletion_authority
    ADD CONSTRAINT deletion_authority_material_check CHECK ((
        jsonb_typeof(material) = 'object'
        AND octet_length(material::text) <= 4194304
        AND material->>'format' IN ('1', '2')
        AND material ?& ARRAY['lineage', 'epoch', 'revision', 'intents']
        AND (material->>'revision')::bigint >= 0
        AND jsonb_typeof(material->'intents') = 'object'
    ) IS TRUE) NOT VALID;
ALTER TABLE hubuum_control.deletion_authority VALIDATE CONSTRAINT deletion_authority_material_check;
-- End protected_deletion_audit

-- Begin application_reapplication
LOCK TABLE hubuum_control.deletion_authority IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.runtime_registrations)
       OR EXISTS (SELECT 1 FROM hubuum_control.application_control WHERE reapplication_revision IS NOT NULL OR pending_restore)
       OR EXISTS (SELECT 1 FROM hubuum_control.task_execution_claims) THEN
        RAISE EXCEPTION 'Cannot downgrade retained application reapplication, runtime ownership, or active task claims';
    END IF;
END $$;
-- Older identity triggers discard provenance on history insertion. Do not
-- return to those semantics while retained records depend on that evidence.
DO $provenance$ DECLARE layout RECORD; retained BOOLEAN;
BEGIN
    FOR layout IN SELECT * FROM public.hubuum_identity_layout() LOOP
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM public.%I t,
            LATERAL jsonb_object_keys(COALESCE(t.logical_identity->''references'', ''{}''::jsonb)) source(key)
            WHERE source.key LIKE ''%%/restore_source_versions/%%''
               OR source.key LIKE ''%%/restore_unknown_source_versions/%%'')', layout.relation_name)
            INTO retained;
        IF retained THEN
            RAISE EXCEPTION 'Cannot downgrade retained restored-version provenance';
        END IF;
    END LOOP;
END $provenance$;
CREATE OR REPLACE FUNCTION public.hubuum_manage_logical_identity()
RETURNS TRIGGER LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE
    layout RECORD;
    source_row JSONB := to_jsonb(NEW);
    previous_row JSONB := CASE WHEN TG_OP = 'UPDATE' THEN to_jsonb(OLD) ELSE NULL END;
    evidence JSONB;
    subject JSONB;
    class_reference JSONB;
    trusted_restore BOOLEAN := current_setting('hubuum.restore_identities', TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user, current_user, 'MEMBER');
BEGIN
    IF trusted_restore THEN
        IF NEW.logical_identity IS NULL THEN
            RAISE EXCEPTION 'Restore requires upgraded logical identity evidence' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO STRICT layout FROM public.hubuum_identity_layout() WHERE relation_name = TG_TABLE_NAME;
    IF TG_OP = 'INSERT' AND NEW.logical_identity IS NOT NULL
        AND layout.mode NOT IN ('history', 'schema_history') THEN
        IF TG_TABLE_NAME = 'restore_success_receipts' AND pg_has_role(session_user, current_user, 'MEMBER') THEN
            -- The executor copies the pre-replacement requester evidence from
            -- its retained stage. It must not resolve that integer after restore.
            RETURN NEW;
        END IF;
        RAISE EXCEPTION 'New records cannot supply logical identity evidence' USING ERRCODE = '23514';
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.logical_identity IS DISTINCT FROM OLD.logical_identity THEN
            RAISE EXCEPTION 'Logical identity evidence cannot be supplied by an update' USING ERRCODE = '23514';
        END IF;
        evidence := COALESCE(OLD.logical_identity, public.hubuum_legacy_identity(TG_TABLE_NAME, previous_row));
        previous_row := jsonb_set(previous_row, '{logical_identity}', evidence);
        subject := evidence->'subject';
        IF layout.mode = 'resource'
            AND (source_row - 'logical_identity') IS DISTINCT FROM (previous_row - 'logical_identity') THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode IN ('resource', 'principal', 'task') THEN
        IF NEW.logical_identity IS NOT NULL THEN
            RAISE EXCEPTION 'New resources must mint a fresh logical identity' USING ERRCODE = '23514';
        END IF;
        subject := jsonb_build_object('kind', CASE WHEN layout.mode = 'resource' THEN 'resource' ELSE layout.mode END,
            'identity', public.hubuum_known_identity(gen_random_uuid()));
        IF layout.mode = 'resource' THEN
            subject := subject || jsonb_build_object('version', gen_random_uuid());
        END IF;
    ELSIF layout.mode = 'history' THEN
        subject := NEW.logical_identity->'subject';
        IF subject IS NULL THEN
            -- Deletion can race a bounded backfill before its live row is visited.
            subject := public.hubuum_legacy_identity(TG_TABLE_NAME, source_row)->'subject';
        END IF;
        IF NEW.op = 'D' THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode = 'principal_extension' THEN
        class_reference := public.hubuum_identity_reference('principal', (source_row->>'id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'principal', 'identity', class_reference->'reference');
    ELSIF layout.mode IN ('definition_history', 'schema_revision', 'schema_history') THEN
        class_reference := public.hubuum_identity_reference('class', (source_row->>'class_id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'resource', 'identity',
            COALESCE(source_row #> '{snapshot,logical_identity,subject,identity}', class_reference->'reference'),
            'version', gen_random_uuid());
    ELSIF layout.family = 'event' THEN
        subject := jsonb_build_object('kind', 'event', 'identity', source_row->'event_id');
    END IF;
    -- Closure changes neither the captured references nor the historical UUID.
    IF TG_OP = 'UPDATE' AND layout.mode IN ('history', 'definition_history', 'schema_history') THEN
        NEW.logical_identity := evidence;
    ELSE
        NEW.logical_identity := jsonb_build_object('subject', subject, 'references',
            public.hubuum_capture_identity_references(source_row, previous_row, FALSE));
    END IF;
    RETURN NEW;
END
$function$;

DROP FUNCTION public.hubuum_pending_restore_job();
DROP FUNCTION public.hubuum_rotate_application_for_restore();
DROP TRIGGER task_execution_claim_settle ON public.tasks;
DROP TRIGGER task_execution_claim_delete ON public.tasks;
DROP FUNCTION public.hubuum_forget_task_execution_claim();
DROP FUNCTION public.hubuum_task_execution_claim_allowed(INTEGER, UUID);
DROP FUNCTION public.hubuum_record_task_execution_claim(INTEGER, UUID);
DROP TABLE hubuum_control.task_execution_claims;
DROP FUNCTION public.hubuum_acknowledge_runtime_drain(UUID, UUID, UUID, BIGINT);
DROP FUNCTION public.hubuum_capture_application_execution(UUID, UUID);
CREATE OR REPLACE FUNCTION public.hubuum_register_runtime(registration UUID, ownership UUID)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority JSONB;
BEGIN
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE;
    IF authority->'intents' <> '{}'::jsonb OR (SELECT count(*) FROM hubuum_control.runtime_registrations) >= 1024 THEN RETURN FALSE; END IF;
    INSERT INTO hubuum_control.runtime_registrations (id, ownership_token) VALUES (registration, ownership);
    RETURN TRUE;
END $$;
DROP FUNCTION public.hubuum_register_runtime_isolated(UUID, UUID, JSONB);
DROP FUNCTION public.hubuum_application_execution_allowed(UUID, UUID, UUID, BIGINT);
CREATE OR REPLACE FUNCTION public.hubuum_deletion_execution_allowed() RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority jsonb;
BEGIN
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    RETURN authority->'intents' = '{}'::jsonb;
END $$;
CREATE OR REPLACE FUNCTION public.hubuum_deletion_exposure_allowed() RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT public.hubuum_deletion_control_read()->'intents' = '{}'::jsonb
$$;
DROP FUNCTION public.hubuum_lifecycle_delivery_recovery_gap();
DROP FUNCTION public.hubuum_application_control_read();
CREATE OR REPLACE FUNCTION public.hubuum_unregister_runtime(registration UUID, ownership UUID)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Deletion authority is unavailable; retain runtime registration'; END IF;
    DELETE FROM hubuum_control.runtime_registrations WHERE id=registration AND ownership_token=ownership;
    RETURN NOT EXISTS (SELECT 1 FROM hubuum_control.runtime_registrations WHERE id=registration);
END $$;
ALTER TABLE hubuum_control.runtime_registrations DROP CONSTRAINT runtime_drain_pair_check;
ALTER TABLE hubuum_control.runtime_registrations DROP COLUMN drained_revision;
ALTER TABLE hubuum_control.runtime_registrations DROP COLUMN drained_incarnation;
ALTER TABLE hubuum_control.runtime_registrations DROP COLUMN isolation;
DROP TABLE hubuum_control.application_control;
-- End application_reapplication

-- Begin managed_deletion_cleanup
-- Serialize the emptiness checks with runtime registration and cleanup.
LOCK TABLE hubuum_control.deletion_authority IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.runtime_registrations)
        OR EXISTS (SELECT 1 FROM hubuum_control.deletion_authority WHERE material->>'format' = '2') THEN
        RAISE EXCEPTION 'Cannot downgrade retained runtime ownership or managed deletion authority';
    END IF;
END $$;
DROP INDEX public.hubuumobject_history_cleanup_version_uuid;
DROP FUNCTION public.hubuum_unregister_runtime(UUID, UUID);
DROP FUNCTION public.hubuum_register_runtime(UUID, UUID);
DROP TABLE hubuum_control.runtime_registrations;
ALTER TABLE hubuum_control.deletion_authority
    DROP CONSTRAINT deletion_authority_material_check;
ALTER TABLE hubuum_control.deletion_authority
    ADD CONSTRAINT deletion_authority_material_check CHECK ((
        jsonb_typeof(material) = 'object'
        AND octet_length(material::text) <= 4194304
        AND material->>'format' = '1'
        AND material ?& ARRAY['lineage', 'epoch', 'revision', 'intents']
        AND (material->>'revision')::bigint >= 0
        AND jsonb_typeof(material->'intents') = 'object'
    ) IS TRUE) NOT VALID;
ALTER TABLE hubuum_control.deletion_authority VALIDATE CONSTRAINT deletion_authority_material_check;
-- End managed_deletion_cleanup

-- Begin deletion_execution_fence
DO $$ BEGIN
    IF NOT public.hubuum_deletion_exposure_allowed() THEN
        RAISE EXCEPTION 'Cannot remove execution fencing while deletion decisions remain';
    END IF;
END $$;
DROP FUNCTION public.hubuum_deletion_execution_allowed();
-- End deletion_execution_fence

-- Begin deletion_recovery_gate
DO $$ BEGIN
    IF NOT public.hubuum_deletion_exposure_allowed() THEN
        RAISE EXCEPTION 'Cannot remove recovery enforcement while deletion decisions remain';
    END IF;
END $$;
DROP FUNCTION public.hubuum_deletion_exposure_allowed();
DROP FUNCTION public.hubuum_deletion_control_read();
-- End deletion_recovery_gate

-- Begin deletion_authority
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.deletion_authority
               WHERE material->'intents' <> '{}'::jsonb) THEN
        RAISE EXCEPTION 'Retained deletion authority prevents downgrade';
    END IF;
END $$;
DROP FUNCTION public.hubuum_check_deletion_restore_gate();
DROP TABLE hubuum_control.deletion_authority;
-- End deletion_authority

-- Begin artifact_outputs
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM artifact_task_owners) THEN
        RAISE EXCEPTION 'Reconcile all task artifact obligations before downgrading';
    END IF;
END $$;
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM export_task_outputs WHERE artifact_reference IS NOT NULL)
        OR EXISTS(SELECT 1 FROM backup_task_outputs WHERE artifact_reference IS NOT NULL) THEN
        RAISE EXCEPTION 'Cannot downgrade while artifact-backed task outputs remain';
    END IF;
END $$;
DROP TRIGGER export_artifact_reference ON export_task_outputs;
DROP TRIGGER backup_artifact_reference ON backup_task_outputs;
DROP FUNCTION hubuum_check_task_artifact_reference();
ALTER TABLE export_task_outputs DROP CONSTRAINT export_task_outputs_content;
ALTER TABLE export_task_outputs DROP COLUMN artifact_reference;
ALTER TABLE export_task_outputs ADD CONSTRAINT export_task_outputs_check CHECK (
    (json_output IS NOT NULL AND text_output IS NULL) OR (json_output IS NULL AND text_output IS NOT NULL)) NOT VALID;
ALTER TABLE backup_task_outputs DROP CONSTRAINT backup_task_outputs_size_matches_document;
ALTER TABLE backup_task_outputs DROP COLUMN artifact_reference;
ALTER TABLE backup_task_outputs ADD CONSTRAINT backup_task_outputs_size_matches_document
    CHECK(byte_size=octet_length(document)) NOT VALID;
ALTER TABLE export_task_outputs VALIDATE CONSTRAINT export_task_outputs_check;
ALTER TABLE backup_task_outputs VALIDATE CONSTRAINT backup_task_outputs_size_matches_document;

DROP TRIGGER artifact_publication_accounting ON artifact_attempts;
DROP FUNCTION hubuum_account_published_artifact();
DROP FUNCTION hubuum_bind_task_artifact(UUID,UUID,INTEGER,UUID,UUID,BIGINT,BIGINT,TIMESTAMPTZ);
CREATE OR REPLACE FUNCTION hubuum_task_capacity_rejection(candidate hubuum_control.task_accounting,
    check_outstanding BOOLEAN, check_execution BOOLEAN, check_resident BOOLEAN) RETURNS TEXT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE policy JSONB; limits JSONB; scope RECORD; member UUID; rejection TEXT;
    next_active BIGINT := CASE WHEN candidate.outstanding THEN 1 ELSE 0 END;
    next_occupied BIGINT := CASE WHEN candidate.lease_token IS NOT NULL THEN 1 ELSE 0 END;
    next_bytes BIGINT := candidate.resident_input_bytes + candidate.resident_output_bytes;
BEGIN
    SELECT p.policy INTO STRICT policy FROM hubuum_control.task_policy p WHERE singleton;
    IF candidate.internal THEN
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
        FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND internal;
        RETURN public.hubuum_task_scope_rejection(policy->'internal',scope.active,scope.occupied,scope.bytes,
            next_active,next_occupied,next_bytes,'task_capacity_internal',check_outstanding,check_execution,check_resident);
    END IF;
    IF check_outstanding AND EXISTS(SELECT 1 FROM hubuum_control.task_accounting WHERE outstanding AND NOT identity_resolved AND NOT internal) THEN
        RETURN 'task_capacity_reconciliation_required';
    END IF;
    SELECT count(*) FILTER (WHERE outstanding) AS active,
        count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
        COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
    FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal;
    rejection := public.hubuum_task_scope_rejection(policy->'deployment',scope.active,scope.occupied,scope.bytes,
        next_active,next_occupied,next_bytes,'task_capacity_deployment',check_outstanding,check_execution,check_resident);
    IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    IF candidate.principal_identity IS NOT NULL THEN
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
        FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal
            AND principal_identity=candidate.principal_identity;
        rejection := public.hubuum_task_scope_rejection(policy->'principal',scope.active,scope.occupied,scope.bytes,
            next_active,next_occupied,next_bytes,'task_capacity_principal',check_outstanding,check_execution,check_resident);
        IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    END IF;
    SELECT value INTO STRICT limits FROM jsonb_array_elements(policy->'kinds') WHERE value->>'kind'=candidate.kind;
    SELECT count(*) FILTER (WHERE outstanding) AS active,
        count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
        COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes,
        count(*) FILTER (WHERE outstanding AND principal_identity=candidate.principal_identity) AS principal_active INTO scope
    FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal AND kind=candidate.kind;
    rejection := public.hubuum_task_scope_rejection(limits->'capacity',scope.active,scope.occupied,scope.bytes,
        next_active,next_occupied,next_bytes,'task_capacity_kind',check_outstanding,check_execution,check_resident);
    IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    IF check_outstanding AND scope.principal_active + next_active > (limits->>'principal_outstanding')::BIGINT THEN
        RETURN 'task_capacity_principal_kind';
    END IF;
    FOREACH member IN ARRAY candidate.collection_identities LOOP
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
        FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal
            AND collection_identities @> ARRAY[member];
        rejection := public.hubuum_task_scope_rejection(policy->'collection',scope.active,scope.occupied,scope.bytes,
            next_active,next_occupied,next_bytes,'task_capacity_collection',check_outstanding,check_execution,check_resident);
        IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    END LOOP;
    RETURN NULL;
END
$function$;
CREATE OR REPLACE FUNCTION hubuum_task_capacity_snapshot() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    WITH lanes AS (SELECT FALSE AS internal UNION ALL SELECT TRUE), usage AS (
        SELECT lanes.internal, jsonb_build_object(
            'outstanding',count(*) FILTER (WHERE a.outstanding),
            'executing',count(*) FILTER (WHERE a.lease_token IS NOT NULL),
            'resident_bytes',coalesce(sum(a.resident_input_bytes::NUMERIC+a.resident_output_bytes),0),
            'cumulative_input_bytes',coalesce(sum(a.cumulative_input_bytes),0),
            'cumulative_output_bytes',coalesce(sum(a.cumulative_output_bytes),0),
            'cumulative_items',coalesce(sum(a.cumulative_items),0)) AS value
        FROM lanes LEFT JOIN hubuum_control.task_accounting a USING(internal) GROUP BY lanes.internal
    ) SELECT jsonb_build_object(
        'policy',jsonb_build_object('revision',p.revision,'policy',p.policy),
        'generation',p.generation,
        'ordinary',(SELECT value FROM usage WHERE NOT internal),
        'internal',(SELECT value FROM usage WHERE internal),
        'blocked_owners',(SELECT count(*) FROM hubuum_control.task_accounting WHERE outstanding AND NOT identity_resolved),
        'work_budget_blocked',(SELECT count(*) FROM hubuum_control.task_accounting WHERE outstanding AND lease_token IS NULL
            AND cumulative_input_bytes::NUMERIC+resident_input_bytes > (p.policy->>'cumulative_input_bytes_per_task')::BIGINT)
    ) FROM hubuum_control.task_policy p WHERE singleton
$function$;
DROP VIEW hubuum_control.capacity_occupancy;

CREATE OR REPLACE FUNCTION hubuum_guard_artifact_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'staging' OR NEW.byte_size <> 0 OR NEW.block_count <> 0
            OR NEW.manifest IS NOT NULL OR NEW.manifest_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'An artifact must begin as empty staging';
        END IF;
        RETURN NEW;
    ELSIF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Artifact attempt tombstones preserve cancellation fences';
    END IF;
    IF ROW(NEW.artifact_id, NEW.attempt_id, NEW.destination_id, NEW.object_version,
           NEW.block_bytes, NEW.max_bytes, NEW.max_blocks, NEW.max_manifest_bytes, NEW.expires_at)
       IS DISTINCT FROM
       ROW(OLD.artifact_id, OLD.attempt_id, OLD.destination_id, OLD.object_version,
           OLD.block_bytes, OLD.max_bytes, OLD.max_blocks, OLD.max_manifest_bytes, OLD.expires_at) THEN
        RAISE EXCEPTION 'Artifact identity and limits are immutable';
    END IF;
    IF NOT (NEW.state = OLD.state
        OR (OLD.state = 'staging' AND NEW.state IN ('sealed', 'deleting'))
        OR (OLD.state = 'sealed' AND NEW.state IN ('published', 'deleting'))
        OR (OLD.state = 'deleting' AND NEW.state = 'discarded')) THEN
        RAISE EXCEPTION 'Invalid artifact lifecycle transition';
    END IF;
    IF OLD.state <> 'staging' AND ROW(NEW.byte_size, NEW.block_count) IS DISTINCT FROM ROW(OLD.byte_size, OLD.block_count) THEN
        RAISE EXCEPTION 'Sealed artifact accounting is immutable';
    END IF;
    IF NEW.manifest IS DISTINCT FROM OLD.manifest AND NOT (
        (OLD.state = 'staging' AND NEW.state = 'sealed')
        OR (OLD.state = 'deleting' AND NEW.state = 'discarded' AND NEW.manifest IS NULL)) THEN
        RAISE EXCEPTION 'Sealed artifact manifest is immutable';
    END IF;
    IF NEW.manifest_sha256 IS DISTINCT FROM OLD.manifest_sha256 AND NOT (OLD.state = 'sealed' AND NEW.state = 'published') THEN
        RAISE EXCEPTION 'Published artifact verification is immutable';
    END IF;
    IF NEW.state IN ('sealed', 'published') AND NEW.state <> OLD.state AND OLD.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'Artifact staging expired';
    END IF;
    IF NEW.state = 'discarded' AND (NEW.manifest IS NOT NULL OR EXISTS (
        SELECT 1 FROM artifact_chunks WHERE artifact_id = NEW.artifact_id)) THEN
        RAISE EXCEPTION 'Discarded artifacts cannot retain physical bytes';
    END IF;
    RETURN NEW;
END;
$$;

DROP TABLE artifact_task_owners;
ALTER TABLE artifact_attempts DROP CONSTRAINT artifact_attempts_max_bytes_check;
ALTER TABLE artifact_attempts ADD CONSTRAINT artifact_attempts_max_bytes_check CHECK(max_bytes BETWEEN 0 AND 1073741824);
ALTER TABLE artifact_attempts DROP CONSTRAINT artifact_attempts_max_blocks_check;
ALTER TABLE artifact_attempts ADD CONSTRAINT artifact_attempts_max_blocks_check CHECK(max_blocks BETWEEN 0 AND 1024);
ALTER TABLE artifact_attempts DROP CONSTRAINT artifact_attempts_max_manifest_bytes_check;
ALTER TABLE artifact_attempts ADD CONSTRAINT artifact_attempts_max_manifest_bytes_check CHECK(max_manifest_bytes BETWEEN 117 AND 262144);
ALTER TABLE artifact_chunks DROP CONSTRAINT artifact_chunks_ordinal_check;
ALTER TABLE artifact_chunks ADD CONSTRAINT artifact_chunks_ordinal_check CHECK(ordinal BETWEEN 0 AND 1023);
-- End artifact_outputs

-- Begin task_capacity
DROP FUNCTION hubuum_task_capacity_snapshot();
DROP TRIGGER task_capacity_accounting ON tasks;
DO $triggers$
DECLARE relation_name TEXT;
BEGIN
    FOREACH relation_name IN ARRAY ARRAY['export_task_outputs','backup_task_outputs','schema_profile_outputs','schema_repair_reports','remote_call_results'] LOOP
        EXECUTE format('DROP TRIGGER task_output_capacity ON public.%I', relation_name);
    END LOOP;
END
$triggers$;
DROP FUNCTION hubuum_account_task_output();
DROP FUNCTION hubuum_backfill_task_capacity(INTEGER);
DROP FUNCTION hubuum_account_task();
DROP FUNCTION hubuum_task_claimable_tasks();
DROP FUNCTION hubuum_reconcile_task_capacity();
DROP FUNCTION hubuum_task_output_bytes(INTEGER);
DROP FUNCTION hubuum_task_capacity_rejection(hubuum_control.task_accounting,BOOLEAN,BOOLEAN,BOOLEAN);
DROP FUNCTION hubuum_task_collection_identities(JSONB);
DROP FUNCTION hubuum_task_scope_rejection(JSONB,BIGINT,BIGINT,NUMERIC,BIGINT,BIGINT,BIGINT,TEXT,BOOLEAN,BOOLEAN,BOOLEAN);
DROP FUNCTION hubuum_task_policy_initialize(JSONB);
DROP FUNCTION hubuum_task_policy_replace(BIGINT,JSONB);
DROP FUNCTION hubuum_task_policy_read();
DROP FUNCTION hubuum_task_capacity_lock();
DROP FUNCTION hubuum_validate_task_policy(JSONB);
DROP TABLE hubuum_control.task_accounting;
DROP TABLE hubuum_control.task_policy;
-- End task_capacity

-- Begin artifact_staging
DROP TABLE artifact_chunks;
DROP TABLE artifact_attempts;
DROP TABLE artifact_destinations;
DROP FUNCTION hubuum_guard_artifact_chunk();
DROP FUNCTION hubuum_guard_artifact_attempt();
DROP FUNCTION hubuum_guard_artifact_destination();
-- End artifact_staging

-- Begin logical_identities
DO $columns$
DECLARE layout RECORD;
BEGIN
    FOR layout IN SELECT * FROM public.hubuum_identity_layout() LOOP
        EXECUTE format('DROP TRIGGER %I ON public.%I',
            CASE WHEN layout.mode = 'schema_revision' THEN 'a_logical_identity' ELSE 'zz_logical_identity' END,
            layout.relation_name);
        EXECUTE format('ALTER TABLE public.%I DROP COLUMN logical_identity', layout.relation_name);
    END LOOP;
END
$columns$;
DROP FUNCTION hubuum_backfill_logical_identities(INTEGER);
DROP FUNCTION hubuum_validate_logical_identities();
DROP FUNCTION hubuum_manage_logical_identity();
DROP FUNCTION hubuum_legacy_identity(TEXT, JSONB);
DROP FUNCTION hubuum_legacy_version_identity(TEXT, JSONB);
DROP FUNCTION hubuum_capture_identity_references(JSONB, JSONB, BOOLEAN);
DROP FUNCTION hubuum_identity_reference(TEXT, BIGINT, BOOLEAN);
DROP FUNCTION hubuum_identity_version(TEXT, BIGINT, BIGINT, BOOLEAN);
DROP FUNCTION hubuum_identity_reference_layout();
DROP FUNCTION hubuum_unresolved_identity(BIGINT, BIGINT);
DROP FUNCTION hubuum_known_identity(UUID);
DROP FUNCTION hubuum_legacy_resource_identity(TEXT, JSONB);
DROP FUNCTION hubuum_identity_layout();
DROP TABLE hubuum_control.identity_mapping;
DROP TABLE hubuum_control.identity_versions;
DROP TABLE hubuum_control.identity_backfill;
DROP SCHEMA hubuum_control;

CREATE OR REPLACE TRIGGER refresh_class_reachability_cache
AFTER INSERT OR UPDATE ON public.hubuumclass_relation
FOR EACH STATEMENT EXECUTE FUNCTION public.refresh_class_reachability_cache();
CREATE OR REPLACE TRIGGER check_object_relation
BEFORE INSERT OR UPDATE ON public.hubuumobject_relation
FOR EACH ROW EXECUTE FUNCTION public.validate_object_relation();
CREATE OR REPLACE FUNCTION public.update_modified_column() RETURNS TRIGGER
LANGUAGE plpgsql AS $function$
BEGIN
    IF current_setting('hubuum.preserve_imported_timestamps', true) IS DISTINCT FROM 'on' THEN
        NEW.updated_at = now();
    END IF;
    RETURN NEW;
END;
$function$;
ALTER FUNCTION public.update_modified_column() RESET search_path;

CREATE OR REPLACE TRIGGER retain_export_discovery AFTER INSERT OR UPDATE ON public.export_task_outputs
FOR EACH ROW EXECUTE FUNCTION public.retain_task_output_discovery();
CREATE OR REPLACE TRIGGER retain_backup_discovery AFTER INSERT OR UPDATE ON public.backup_task_outputs
FOR EACH ROW EXECUTE FUNCTION public.retain_task_output_discovery();
CREATE OR REPLACE TRIGGER retain_schema_profile_output AFTER INSERT OR UPDATE ON public.schema_profile_outputs
FOR EACH ROW EXECUTE FUNCTION public.retain_schema_profile_output();
CREATE OR REPLACE TRIGGER retain_task_terminal_discovery BEFORE INSERT OR UPDATE ON public.tasks
FOR EACH ROW EXECUTE FUNCTION public.retain_task_terminal_discovery();
CREATE OR REPLACE FUNCTION public.update_task_modified_column()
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
ALTER FUNCTION public.update_task_modified_column() RESET search_path;
-- End logical_identities
