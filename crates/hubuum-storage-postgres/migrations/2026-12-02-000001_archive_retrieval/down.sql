SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- Exclude new reservations before deciding whether downgrade can discard the tables.
LOCK TABLE hubuum_control.history_archive_captures IN ACCESS EXCLUSIVE MODE;
LOCK TABLE hubuum_control.archive_retrieval_capacity IN ACCESS EXCLUSIVE MODE;
DO $guard$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.archive_retrieval_attempts)
        OR EXISTS (SELECT 1 FROM hubuum_control.history_archive_captures WHERE retrieval_withdrawn) THEN
        RAISE EXCEPTION 'Resolve archive retrieval obligations before downgrade';
    END IF;
END $guard$;

DROP FUNCTION public.hubuum_history_archive_resume_retrieval(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,boolean);
DROP FUNCTION public.hubuum_history_archive_record_retrieval_observation(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,bytea,jsonb,integer,integer,bytea,text,timestamptz);
DROP FUNCTION public.hubuum_history_archive_claim_retrieval_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz);
DROP FUNCTION hubuum_control.archive_retrieval_poll_worker(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint);
DROP FUNCTION public.hubuum_history_archive_reserve_retrieval(uuid,uuid,jsonb,integer,bytea,integer,bytea,uuid,uuid,uuid,uuid,uuid,uuid);
DROP FUNCTION public.hubuum_history_archive_withdraw_retrieval(uuid,uuid,uuid,uuid,uuid,uuid,uuid,uuid);
DROP FUNCTION hubuum_control.archive_retrieval_owned_capture(uuid,uuid,uuid,uuid,uuid,uuid,uuid,uuid);
DROP TRIGGER detach_withdrawn_archive_retrieval ON hubuum_control.history_archive_captures;
DROP TRIGGER detach_reclaimed_archive_retrieval ON hubuum_control.history_archive_captures;
DROP FUNCTION hubuum_control.detach_archive_retrieval_consumers();
ALTER TABLE hubuum_control.history_archive_captures DROP COLUMN retrieval_withdrawn;
DROP TABLE hubuum_control.archive_retrieval_consumers, hubuum_control.archive_retrieval_attempts, hubuum_control.archive_retrieval_capacity;
