SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
LOCK TABLE hubuum_control.history_archive_reconciled_handoffs IN ACCESS EXCLUSIVE MODE;
DO $block$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs) THEN
        RAISE EXCEPTION 'Reconciled archive handoff evidence requires a roll-forward recovery';
    END IF;
END
$block$;
DROP TABLE hubuum_control.history_archive_reconciled_handoffs;
