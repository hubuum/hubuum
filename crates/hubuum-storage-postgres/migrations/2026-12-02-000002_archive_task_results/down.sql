SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

LOCK TABLE public.artifact_task_owners IN SHARE ROW EXCLUSIVE MODE;
DO $rollback$
BEGIN
    IF EXISTS (SELECT 1 FROM public.artifact_task_owners WHERE archive_resource IS NOT NULL) THEN
        RAISE EXCEPTION 'Drain and clean up archive result copies before downgrading' USING ERRCODE='55000';
    END IF;
END $rollback$;
DROP TRIGGER guard_archive_result_copy ON public.artifact_task_owners;
DROP TRIGGER bind_archive_result_copy ON public.artifact_task_owners;
DROP FUNCTION hubuum_control.guard_archive_result_copy();
DROP FUNCTION hubuum_control.bind_archive_result_copy();
DROP INDEX public.archive_result_copies_source;
DROP INDEX public.archive_result_ready_task;
ALTER TABLE public.artifact_task_owners DROP CONSTRAINT archive_result_copy_source,
    DROP COLUMN archive_resource, DROP COLUMN archive_version, DROP COLUMN archive_ready_at, DROP COLUMN archive_scope;
