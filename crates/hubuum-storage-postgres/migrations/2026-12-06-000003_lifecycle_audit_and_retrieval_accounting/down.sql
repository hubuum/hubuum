SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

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
