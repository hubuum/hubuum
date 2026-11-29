SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

LOCK TABLE hubuum_control.history_archive_publication_claims,
    hubuum_control.history_archive_reconciled_handoffs IN ACCESS EXCLUSIVE MODE;

DO $block$
BEGIN
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs WHERE live_receipt IS NOT NULL) THEN
        RAISE EXCEPTION 'Completed live archive handoffs require roll-forward recovery';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs) THEN
        RAISE EXCEPTION 'Reconciled archive handoff evidence requires a roll-forward recovery';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_publication_claims WHERE catalog_generation IS NOT NULL) THEN
        RAISE EXCEPTION 'Reconcile catalogued history archive claims before downgrade';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_publication_claims
               WHERE verified_manifest_digest IS NOT NULL) THEN
        RAISE EXCEPTION 'Reconcile verified history archive claims before downgrade';
    END IF;
END
$block$;

DROP FUNCTION public.hubuum_history_archive_complete(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA,BIGINT,JSONB,BYTEA);
DROP FUNCTION public.hubuum_history_archive_live_completed(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA);
DROP FUNCTION public.hubuum_history_archive_handoff_receipt(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA);
DROP FUNCTION public.hubuum_history_archive_handoff(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA,JSONB,JSONB);
DROP FUNCTION public.hubuum_history_archive_checkpoint(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA);
DROP TABLE hubuum_control.history_archive_reconciled_handoffs;
ALTER TABLE hubuum_control.history_archive_publication_claims
    DROP COLUMN catalog_generation,
    DROP COLUMN catalog_digest,
    DROP COLUMN verified_manifest_digest;
