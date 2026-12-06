SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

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
