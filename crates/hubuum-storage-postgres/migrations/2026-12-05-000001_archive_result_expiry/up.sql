SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- The availability deadline survives detail purge, source-pin expiry, and
-- physical cleanup by a protected retention sweep. There is one pending row
-- per published request. The queue holds no provider ticket or result payload.
CREATE TABLE hubuum_control.archive_result_expiries (
    request_id uuid PRIMARY KEY,
    principal uuid NOT NULL,
    collection uuid NOT NULL,
    ready_at timestamptz NOT NULL,
    available_until timestamptz NOT NULL,
    CHECK (isfinite(ready_at) AND isfinite(available_until) AND ready_at < available_until)
);
REVOKE ALL ON hubuum_control.archive_result_expiries FROM PUBLIC;
CREATE INDEX archive_result_expiries_due ON hubuum_control.archive_result_expiries(available_until,request_id); -- hubuum-compat: bounded-transactional-index

-- Exclude old-worker publication between the historical snapshot and trigger installation.
LOCK TABLE public.artifact_task_owners IN SHARE ROW EXCLUSIVE MODE;

-- Recover original attribution from the capture, the task or the canonical ready event when upgrading
-- an existing result. Integer principal and collection IDs can be reused.
INSERT INTO hubuum_control.archive_result_expiries
    (request_id,principal,collection,ready_at,available_until)
SELECT o.task_identity, origin.principal, o.archive_resource, o.archive_ready_at, o.output_expires_at
FROM public.artifact_task_owners o
LEFT JOIN hubuum_control.history_archive_captures c
    ON c.id=o.task_identity AND (c.material #>> '{selection,resource}')::uuid=o.archive_resource
LEFT JOIN public.tasks t
    ON t.id=o.task_id AND t.kind='archive_query'
        AND t.logical_identity #>> '{subject,identity,identity}'=o.task_identity::text
        AND t.logical_identity #>> '{references,/discovery_metadata/data/target/collection_id,family}'='collection'
        AND t.logical_identity #>> '{references,/discovery_metadata/data/target/collection_id,reference,identity}'=o.archive_resource::text
LEFT JOIN public.events e
    ON e.entity_type='lifecycle' AND e.action='succeeded'
        AND e.metadata #>> '{lifecycle,name}'='lifecycle.data_request.ready'
        AND e.metadata #>> '{lifecycle,operation_id}'=o.task_identity::text
        AND e.metadata #>> '{lifecycle,scope,collection_uuid}'=o.archive_resource::text
        AND e.occurred_at=o.archive_ready_at AT TIME ZONE 'UTC'
        AND (e.metadata #>> '{lifecycle,availability,ready_at}')::timestamptz=o.archive_ready_at
        AND (e.metadata #>> '{lifecycle,availability,available_until}')::timestamptz=o.output_expires_at
CROSS JOIN LATERAL (
    SELECT min(value::text)::uuid AS principal
    FROM (VALUES (c.principal),
        ((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::uuid),
        ((e.metadata #>> '{lifecycle,attribution,initiator_principal_uuid}')::uuid)) AS evidence(value)
    HAVING count(DISTINCT value)=1
) origin
WHERE o.archive_ready_at IS NOT NULL;

DO $upgrade$
BEGIN
    IF EXISTS (
        SELECT 1 FROM public.artifact_task_owners o WHERE o.archive_ready_at IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM hubuum_control.archive_result_expiries q WHERE q.request_id=o.task_identity)
    ) THEN
        RAISE EXCEPTION 'Restore matching original archive result attribution or drain the affected outputs before upgrade' USING ERRCODE='55000';
    END IF;
END $upgrade$;

CREATE FUNCTION hubuum_control.schedule_archive_result_expiry() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $schedule$
BEGIN
    INSERT INTO hubuum_control.archive_result_expiries
        (request_id,principal,collection,ready_at,available_until)
    SELECT NEW.task_identity,c.principal,NEW.archive_resource,NEW.archive_ready_at,NEW.output_expires_at
    FROM hubuum_control.history_archive_captures c
    WHERE c.id=NEW.task_identity AND (c.material #>> '{selection,resource}')::uuid=NEW.archive_resource;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Ready archive result requires its original capture' USING ERRCODE='55000';
    END IF;
    RETURN NULL;
END $schedule$;
REVOKE ALL ON FUNCTION hubuum_control.schedule_archive_result_expiry() FROM PUBLIC;
CREATE TRIGGER schedule_archive_result_expiry AFTER UPDATE OF archive_ready_at ON public.artifact_task_owners
    FOR EACH ROW WHEN (OLD.archive_ready_at IS NULL AND NEW.archive_ready_at IS NOT NULL)
    EXECUTE FUNCTION hubuum_control.schedule_archive_result_expiry();

-- Early withdrawal of the physical result supersedes its scheduled deadline.
-- Once due, the fact can still commit after the physical owner disappears.
CREATE FUNCTION hubuum_control.forget_early_archive_result_expiry() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $forget$
BEGIN
    DELETE FROM hubuum_control.archive_result_expiries
    WHERE request_id=OLD.task_identity AND available_until > clock_timestamp();
    RETURN NULL;
END $forget$;
REVOKE ALL ON FUNCTION hubuum_control.forget_early_archive_result_expiry() FROM PUBLIC;
CREATE TRIGGER forget_early_archive_result_expiry AFTER DELETE ON public.artifact_task_owners
    FOR EACH ROW WHEN (OLD.archive_ready_at IS NOT NULL)
    EXECUTE FUNCTION hubuum_control.forget_early_archive_result_expiry();

-- Looking at due work retains it. Only the canonical event can acknowledge
-- the obligation. Both calls run in the worker's event transaction.
CREATE FUNCTION public.hubuum_due_archive_result_expiry()
RETURNS TABLE(request_id uuid, principal uuid, collection uuid, ready_at timestamptz, available_until timestamptz)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $due$
    SELECT q.request_id,q.principal,q.collection,q.ready_at,q.available_until
    FROM hubuum_control.archive_result_expiries q
    WHERE q.available_until <= statement_timestamp()
    ORDER BY q.available_until,q.request_id LIMIT 1 FOR UPDATE SKIP LOCKED
$due$;
REVOKE ALL ON FUNCTION public.hubuum_due_archive_result_expiry() FROM PUBLIC;

CREATE FUNCTION public.hubuum_ack_archive_result_expiry(subject uuid, fact uuid) RETURNS boolean
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $ack$
    WITH recorded AS (
        DELETE FROM hubuum_control.archive_result_expiries q USING public.events e
        WHERE q.request_id=subject AND q.available_until <= statement_timestamp()
          AND e.event_id=fact AND e.entity_type='lifecycle' AND e.action='updated'
          AND e.occurred_at=q.available_until AT TIME ZONE 'UTC'
          AND (e.metadata #>> '{lifecycle,availability,ready_at}')::timestamptz=q.ready_at
          AND (e.metadata #>> '{lifecycle,availability,available_until}')::timestamptz=q.available_until
          AND e.metadata #>> '{lifecycle,name}'='lifecycle.data_request.result_expired'
          AND e.metadata #>> '{lifecycle,operation_id}'=q.request_id::text
          AND e.metadata #>> '{lifecycle,scope,collection_uuid}'=q.collection::text
          AND e.metadata #>> '{lifecycle,attribution,initiator_principal_uuid}'=q.principal::text
        RETURNING q.request_id
    ) SELECT EXISTS (SELECT 1 FROM recorded)
$ack$;
REVOKE ALL ON FUNCTION public.hubuum_ack_archive_result_expiry(uuid,uuid) FROM PUBLIC;

-- A worker can reacquire its lease after the audit row has expired. Retain the
-- phase marker for the lifetime of the original capture, including such retries.
ALTER TABLE hubuum_control.history_archive_captures ADD COLUMN preparation_recorded boolean NOT NULL DEFAULT false;
CREATE FUNCTION public.hubuum_archive_preparation_recorded(subject uuid, actor uuid, claim uuid, fact uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $prepare$
DECLARE capture hubuum_control.history_archive_captures%ROWTYPE;
BEGIN
    SELECT c.* INTO STRICT capture FROM hubuum_control.history_archive_captures c
    JOIN public.tasks t ON t.id=(c.material->>'task_id')::integer
    WHERE c.id=subject AND c.principal=actor AND c.expires_at>clock_timestamp()
      AND t.logical_identity #>> '{subject,identity,identity}'=subject::text
      AND t.kind='archive_query' AND t.status IN ('validating','running')
      AND t.lease_token=claim AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
      AND t.cancel_requested_at IS NULL AND t.deleted_at IS NULL
      AND t.execution_deadline_at>clock_timestamp() AT TIME ZONE 'UTC'
    FOR UPDATE OF c;
    IF capture.preparation_recorded OR fact IS NULL THEN RETURN capture.preparation_recorded; END IF;
    UPDATE hubuum_control.history_archive_captures c SET preparation_recorded=true
    WHERE c.id=subject AND EXISTS (
        SELECT 1 FROM public.events e WHERE e.event_id=fact
          AND e.entity_type='lifecycle' AND e.action='running' AND e.actor_kind='worker'
          AND e.metadata #>> '{lifecycle,name}'='lifecycle.data_request.preparing'
          AND e.metadata #>> '{lifecycle,operation_id}'=subject::text
          AND e.metadata #>> '{lifecycle,scope,collection_uuid}'=c.material #>> '{selection,resource}'
          AND e.metadata #>> '{lifecycle,attribution,initiator_principal_uuid}'=actor::text
    );
    RETURN FOUND;
END $prepare$;
REVOKE ALL ON FUNCTION public.hubuum_archive_preparation_recorded(uuid,uuid,uuid,uuid) FROM PUBLIC;
