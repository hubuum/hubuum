SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- Keep source identity on the physical reservation. It survives expiry of the
-- input pin, task deletion and restore. Existing purge budgets charge the row.
ALTER TABLE public.artifact_task_owners ADD COLUMN archive_resource uuid, ADD COLUMN archive_version uuid;
ALTER TABLE public.artifact_task_owners ADD CONSTRAINT archive_result_copy_source
    CHECK (archive_version IS NULL OR archive_resource IS NOT NULL) NOT VALID;
ALTER TABLE public.artifact_task_owners VALIDATE CONSTRAINT archive_result_copy_source;
CREATE INDEX archive_result_copies_source ON public.artifact_task_owners(archive_resource,archive_version,artifact_id)
    WHERE archive_resource IS NOT NULL; -- hubuum-compat: bounded-transactional-index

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
CREATE TRIGGER guard_archive_result_copy BEFORE UPDATE OF archive_resource,archive_version,artifact_id,task_identity,task_id,lease_token OR DELETE
    ON public.artifact_task_owners FOR EACH ROW EXECUTE FUNCTION hubuum_control.guard_archive_result_copy();
