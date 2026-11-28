SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

LOCK TABLE hubuum_control.history_archive_reconciled_handoffs IN ACCESS EXCLUSIVE MODE;
DO $block$
BEGIN
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs WHERE live_receipt IS NOT NULL) THEN
        RAISE EXCEPTION 'Completed live archive handoffs require roll-forward recovery';
    END IF;
END
$block$;
DROP FUNCTION public.hubuum_history_archive_complete(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA,BIGINT,JSONB,BYTEA);
DROP FUNCTION public.hubuum_history_archive_live_completed(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA);
ALTER TABLE hubuum_control.history_archive_reconciled_handoffs DROP COLUMN live_receipt;
