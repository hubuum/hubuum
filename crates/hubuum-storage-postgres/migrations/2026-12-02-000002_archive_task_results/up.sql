SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- Generic task updates refresh updated_at, including changes to the submitting
-- credential. The poll clock belongs to a specific fenced wait.
ALTER TABLE public.tasks ADD COLUMN archive_wait_started_at TIMESTAMP;
UPDATE public.tasks SET archive_wait_started_at=updated_at
    WHERE kind='archive_query' AND status='waiting';
CREATE FUNCTION hubuum_control.clock_archive_task_wait() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $clock$
BEGIN
    IF NEW.status <> 'waiting' THEN
        NEW.archive_wait_started_at := NULL;
    ELSIF TG_OP='INSERT' OR OLD.wait_token IS DISTINCT FROM NEW.wait_token THEN
        NEW.archive_wait_started_at := clock_timestamp() AT TIME ZONE 'UTC';
    END IF;
    RETURN NEW;
END $clock$;
REVOKE ALL ON FUNCTION hubuum_control.clock_archive_task_wait() FROM PUBLIC;
CREATE TRIGGER clock_archive_task_wait BEFORE INSERT OR UPDATE OF kind,status,wait_token
    ON public.tasks FOR EACH ROW WHEN (NEW.kind='archive_query')
    EXECUTE FUNCTION hubuum_control.clock_archive_task_wait();
CREATE INDEX tasks_due_archive_waits ON public.tasks(archive_wait_started_at,id)
    WHERE kind='archive_query' AND status='waiting' AND deleted_at IS NULL; -- hubuum-compat: bounded-transactional-index
ALTER TABLE public.tasks ADD CONSTRAINT archive_wait_original_capture CHECK (
    ((kind='archive_query' AND status='waiting') = (archive_wait_started_at IS NOT NULL))
    AND (kind<>'archive_query' OR task_checkpoint IS NULL OR
    ((logical_identity #>> '{subject,identity,identity}') IS NOT NULL AND task_checkpoint::jsonb =
      jsonb_build_object('format','hubuum.archive_retrieval','version',1,'data',
        jsonb_build_object('capture',logical_identity #>> '{subject,identity,identity}'))))
) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT archive_wait_original_capture;

-- Keep source identity on the physical reservation. It survives expiry of the
-- input pin, task deletion and restore. Existing purge budgets charge the row.
ALTER TABLE public.artifact_task_owners ADD COLUMN archive_resource uuid, ADD COLUMN archive_version uuid,
    ADD COLUMN archive_ready_at timestamptz, ADD COLUMN archive_scope jsonb;
ALTER TABLE public.artifact_task_owners ADD CONSTRAINT archive_result_copy_source
    CHECK ((archive_version IS NULL OR archive_resource IS NOT NULL)
       AND (archive_ready_at IS NULL) = (archive_scope IS NULL)
       AND (archive_ready_at IS NULL OR
           (archive_resource IS NOT NULL AND isfinite(archive_ready_at)
            AND archive_ready_at < output_expires_at AND jsonb_typeof(archive_scope)='object'
            AND octet_length(archive_scope::text) <= 256))) NOT VALID;
ALTER TABLE public.artifact_task_owners VALIDATE CONSTRAINT archive_result_copy_source;
CREATE INDEX archive_result_copies_source ON public.artifact_task_owners(archive_resource,archive_version,artifact_id)
    WHERE archive_resource IS NOT NULL; -- hubuum-compat: bounded-transactional-index
CREATE UNIQUE INDEX archive_result_ready_task ON public.artifact_task_owners(task_identity)
    WHERE archive_ready_at IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- Upgrade any unsettled attempts produced by an earlier worker. Integer task
-- identifiers alone cannot identify a source after logical replacement.
UPDATE public.artifact_task_owners o
    SET archive_resource=(c.material #>> '{selection,resource}')::uuid,
        archive_version=COALESCE(c.material #>> '{authorization,identity,version}',c.material #>> '{selection,point,version}')::uuid
    FROM hubuum_control.task_accounting a, hubuum_control.history_archive_captures c
    WHERE a.task_identity=o.task_identity AND a.kind='archive_query' AND c.id=o.task_identity
        AND (c.material->>'task_id')::integer=o.task_id;
DO $upgrade$
BEGIN
    IF EXISTS (SELECT 1 FROM public.artifact_task_owners o JOIN hubuum_control.task_accounting a USING(task_identity)
               WHERE a.kind='archive_query' AND o.archive_resource IS NULL) THEN
        RAISE EXCEPTION 'Recover or clean up archive result attempts with missing source pins before upgrading' USING ERRCODE='55000';
    END IF;
END $upgrade$;

CREATE FUNCTION hubuum_control.bind_archive_result_copy() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $bind$
BEGIN
    NEW.archive_resource := NULL;
    NEW.archive_version := NULL;
    NEW.archive_ready_at := NULL;
    NEW.archive_scope := NULL;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=NEW.task_identity AND a.kind='archive_query') THEN
        SELECT (c.material #>> '{selection,resource}')::uuid,
               COALESCE(c.material #>> '{authorization,identity,version}',c.material #>> '{selection,point,version}')::uuid
          INTO NEW.archive_resource,NEW.archive_version
          FROM hubuum_control.history_archive_captures c
          JOIN public.tasks t ON t.id=NEW.task_id AND t.kind='archive_query' AND t.lease_token=NEW.lease_token
          WHERE c.id=NEW.task_identity AND (c.material->>'task_id')::integer=NEW.task_id
            AND t.logical_identity #>> '{subject,identity,identity}'=c.id::text
            AND t.logical_identity #>> '{references,/submitted_by,reference,identity}'=c.principal::text
            AND t.logical_identity #>> '{references,/discovery_metadata/data/target/collection_id,reference,identity}'
                =c.material #>> '{selection,resource}'
            AND c.expires_at>clock_timestamp() AND NOT c.retrieval_withdrawn
          FOR SHARE OF c;
        IF NEW.archive_resource IS NULL OR public.hubuum_history_archive_resource_available(NEW.archive_resource) IS NOT TRUE THEN
            RAISE EXCEPTION 'Archive result requires its available original source pin' USING ERRCODE='55000';
        END IF;
    END IF;
    RETURN NEW;
END $bind$;
REVOKE ALL ON FUNCTION hubuum_control.bind_archive_result_copy() FROM PUBLIC;
CREATE TRIGGER bind_archive_result_copy BEFORE INSERT ON public.artifact_task_owners
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.bind_archive_result_copy();

CREATE FUNCTION hubuum_control.guard_archive_result_copy() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $guard$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF ROW(NEW.artifact_id,NEW.task_identity,NEW.task_id,NEW.lease_token,NEW.archive_resource,NEW.archive_version)
           IS DISTINCT FROM ROW(OLD.artifact_id,OLD.task_identity,OLD.task_id,OLD.lease_token,OLD.archive_resource,OLD.archive_version) THEN
            RAISE EXCEPTION 'Artifact task binding and archive source are immutable' USING ERRCODE='55000';
        END IF;
        IF OLD.archive_ready_at IS NOT NULL AND NEW.output_expires_at IS DISTINCT FROM OLD.output_expires_at THEN
            RAISE EXCEPTION 'Published archive result expiry is immutable' USING ERRCODE='55000';
        END IF;
        IF ROW(NEW.archive_ready_at,NEW.archive_scope) IS DISTINCT FROM ROW(OLD.archive_ready_at,OLD.archive_scope) THEN
            IF OLD.archive_ready_at IS NOT NULL OR NEW.archive_ready_at IS NULL OR NOT EXISTS (
                SELECT 1 FROM hubuum_control.history_archive_captures c
                JOIN public.artifact_attempts a ON a.artifact_id=OLD.artifact_id AND a.state='published'
                JOIN public.tasks t ON t.id=OLD.task_id AND t.lease_token=OLD.lease_token
                WHERE c.id=OLD.task_identity AND c.material->'receipt_scope'=NEW.archive_scope
                  AND c.expires_at>clock_timestamp() AND NOT c.retrieval_withdrawn
                  AND public.hubuum_history_archive_resource_available(OLD.archive_resource)
                  AND t.cancel_requested_at IS NULL AND t.lease_expires_at>clock_timestamp()
                  AND (t.execution_deadline_at IS NULL OR t.execution_deadline_at>clock_timestamp())) THEN
                RAISE EXCEPTION 'Archive result requires its live reviewed task and published bytes' USING ERRCODE='55000';
            END IF;
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.archive_resource IS NOT NULL AND
       (NOT EXISTS (SELECT 1 FROM public.artifact_attempts a WHERE a.artifact_id=OLD.artifact_id AND a.state='discarded')
        OR EXISTS (SELECT 1 FROM public.artifact_chunks b WHERE b.artifact_id=OLD.artifact_id)) THEN
        RAISE EXCEPTION 'Archive result still owns physical bytes' USING ERRCODE='55000';
    END IF;
    RETURN OLD;
END $guard$;
REVOKE ALL ON FUNCTION hubuum_control.guard_archive_result_copy() FROM PUBLIC;
CREATE TRIGGER guard_archive_result_copy BEFORE UPDATE OF archive_resource,archive_version,artifact_id,task_identity,task_id,lease_token,archive_ready_at,archive_scope,output_expires_at OR DELETE
    ON public.artifact_task_owners FOR EACH ROW EXECUTE FUNCTION hubuum_control.guard_archive_result_copy();
