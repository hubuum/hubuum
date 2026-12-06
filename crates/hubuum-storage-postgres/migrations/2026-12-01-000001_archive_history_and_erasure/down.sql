-- Archive copy inventory
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- Keep capture reclamation and catalog publication fenced through rollback.
LOCK TABLE hubuum_control.history_archive_catalogs,
    hubuum_control.history_archive_captures,
    hubuum_control.history_archive_pending_displacements,
    hubuum_control.history_archive_reclaimed_pins IN ACCESS EXCLUSIVE MODE;
DO $guard$
BEGIN
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_reclaimed_pins WHERE catalog_displaced) THEN
        RAISE EXCEPTION 'Catalog displacement evidence exists; retain this migration and roll forward';
    END IF;
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_reclaimed_pins) THEN
        RAISE EXCEPTION 'Reclaimed archive pin evidence exists; retain this migration and roll forward';
    END IF;
END $guard$;
DROP FUNCTION public.hubuum_history_archive_record_displacements(uuid,bigint,jsonb,uuid,uuid,uuid,bigint);
DROP TRIGGER require_archive_catalog_accounting ON hubuum_control.history_archive_catalogs;
DROP FUNCTION hubuum_control.require_archive_catalog_accounting();
DROP FUNCTION hubuum_control.archive_displacements_digest(jsonb);
DROP TABLE hubuum_control.history_archive_pending_displacements;
DROP FUNCTION hubuum_control.check_archive_catalog_accounting();

DROP TRIGGER retain_reclaimed_archive_pin ON hubuum_control.history_archive_captures;
DROP FUNCTION hubuum_control.retain_reclaimed_history_archive_pin();
DROP TABLE hubuum_control.history_archive_reclaimed_pins;

DROP INDEX hubuum_control.history_archive_capture_version;

-- Filesystem archive handoffs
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

-- Protected erasure membership
-- These indexes can be rebuilt from the surviving protected authority.
DROP FUNCTION public.hubuum_read_erasure_audit_member(UUID);
DROP TRIGGER sync_erasure_audit_members ON hubuum_control.deletion_authority;
DROP FUNCTION hubuum_control.sync_erasure_audit_members();
DROP FUNCTION hubuum_control.erasure_audit_members_for(JSONB);
DROP TABLE hubuum_control.erasure_audit_members;

-- Collection history description observations
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

DROP TRIGGER refresh_large_collection_description ON public.collections_history;
DROP TRIGGER observe_large_collection_description ON public.collections_history;
DROP FUNCTION public.hubuum_refresh_collection_description_observation();
DROP FUNCTION public.hubuum_observe_collection_description(text);
DROP TABLE public.collection_description_digest_history;

-- Packed history catalogs
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

LOCK TABLE hubuum_control.history_archive_catalogs IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.history_archive_catalogs WHERE packed IS NOT NULL) THEN
        RAISE EXCEPTION 'Packed history archive catalogs remain. Roll forward or restore the pre-upgrade backup.';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION public.hubuum_history_archive_catalog_read(subject uuid, locked boolean,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE result jsonb;
BEGIN
    IF NOT public.hubuum_archive_history_entry(registration,ownership,image,revision) THEN RAISE EXCEPTION 'Archive Legacy owner is unavailable'; END IF;
    IF locked THEN PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||subject::text,0)); END IF;
    SELECT material INTO result FROM hubuum_control.history_archive_catalogs WHERE resource=subject;
    RETURN result;
END $$;

DROP FUNCTION public.hubuum_history_archive_catalog_store(uuid,bigint,jsonb,bytea,integer,uuid,uuid,uuid,bigint);
DROP FUNCTION public.hubuum_history_archive_catalog_fetch(uuid,boolean,uuid,uuid,uuid,bigint);
ALTER TABLE hubuum_control.history_archive_catalogs ALTER COLUMN material SET NOT NULL;
ALTER TABLE hubuum_control.history_archive_catalogs DROP CONSTRAINT history_catalog_representation;
ALTER TABLE hubuum_control.history_archive_catalogs DROP COLUMN packed, DROP COLUMN version_count;
