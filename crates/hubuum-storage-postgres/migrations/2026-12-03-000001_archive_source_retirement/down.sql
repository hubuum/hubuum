SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';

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
