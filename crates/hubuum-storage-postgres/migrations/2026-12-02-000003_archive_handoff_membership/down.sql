LOCK TABLE public.collections_history, hubuum_control.history_archive_retired_sources,
    hubuum_control.history_archive_source_retirements IN ACCESS EXCLUSIVE MODE;
DO $guard$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_source_retirements) THEN
        RAISE EXCEPTION 'Downgrade would discard confirmed archive source retirements';
    END IF;
END
$guard$;
DROP FUNCTION public.hubuum_history_archive_retired_source(uuid,uuid,uuid,uuid,uuid,bigint);
DROP TRIGGER confirm_collection_archive_removal ON public.collections_history;
DROP FUNCTION hubuum_control.confirm_collection_archive_removal();
DROP TABLE hubuum_control.history_archive_retired_sources;
DROP FUNCTION hubuum_control.stage_collection_archive_removal();
DROP TABLE hubuum_control.history_archive_source_retirements;
DROP INDEX IF EXISTS hubuum_control.history_archive_handoff_membership;
