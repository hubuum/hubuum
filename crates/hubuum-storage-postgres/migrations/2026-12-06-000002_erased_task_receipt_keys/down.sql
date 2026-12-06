SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';
LOCK TABLE hubuum_control.erased_task_key_reservations IN ACCESS EXCLUSIVE MODE;

DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.erased_task_key_reservations) THEN
        RAISE EXCEPTION 'Drain protected erased receipt key windows before downgrading';
    END IF;
END $$;

LOCK TABLE hubuum_control.archive_movement_audit IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.archive_movement_audit) THEN
        RAISE EXCEPTION 'Retained archive movement audit membership requires the current reader';
    END IF;
END $$;
DROP TRIGGER require_archive_movement_audit ON hubuum_control.archive_movement_audit;
DROP FUNCTION hubuum_control.require_archive_movement_audit();
DROP TRIGGER index_archive_movement_event ON public.events;
DROP FUNCTION hubuum_control.index_archive_movement_event();
DROP TRIGGER record_assigned_archive_transfer ON hubuum_control.history_archive_publication_claims;
DROP TRIGGER record_assigned_archive_retirement ON hubuum_control.history_archive_source_retirements;
DROP FUNCTION hubuum_control.record_archive_movement_transition();
DROP FUNCTION public.hubuum_read_archive_movement_member(uuid);
DROP FUNCTION public.hubuum_history_current_archive_movement(uuid,text);
DROP TABLE hubuum_control.archive_movement_audit;

CREATE OR REPLACE FUNCTION public.hubuum_task_control_read() RETURNS JSON
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT json_build_object('lineage',d.material->'lineage','epoch',d.material->'epoch',
        'revision',c.revision,'hold_release_revision',c.hold_release_revision,'activation',c.activation,'receipt_expiry_floor',c.receipt_expiry_floor,
        'receipts',COALESCE((SELECT json_agg(material ORDER BY principal_identity,protected_key) FROM hubuum_control.task_receipts),'[]'::json),
        'policies',COALESCE((SELECT json_object_agg(revision::text,material) FROM hubuum_control.task_retention_policies),'{}'::json),
        'holds',COALESCE((SELECT json_object_agg(id::text,material) FROM hubuum_control.task_retention_holds),'{}'::json),
        'purge_batches',COALESCE((SELECT json_object_agg(id::text,material) FROM hubuum_control.task_purge_batches),'{}'::json))
    FROM hubuum_control.task_retention_control c CROSS JOIN hubuum_control.deletion_authority d
    WHERE c.id=1 AND d.id=1
$$;

CREATE OR REPLACE FUNCTION public.hubuum_task_receipts_expired(batch_limit INTEGER) RETURNS SETOF JSONB
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF batch_limit<1 OR batch_limit>1000 THEN RAISE EXCEPTION 'Invalid receipt expiry batch bound'; END IF;
    RETURN QUERY SELECT material FROM hubuum_control.task_receipts
       WHERE expires_at<=clock_timestamp() ORDER BY expires_at,task_identity LIMIT batch_limit;
END $$;

CREATE OR REPLACE FUNCTION public.hubuum_task_receipts_expire(selected_revision BIGINT, expiry_floor TIMESTAMPTZ,
    targets JSONB, covered_revision BIGINT, lineage UUID, epoch UUID) RETURNS BIGINT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE c hubuum_control.task_retention_control; authority JSONB; target JSONB;
    receipt hubuum_control.task_receipts; removed_count INTEGER := 0; removed_bytes BIGINT := 0;
BEGIN
    PERFORM public.hubuum_task_retention_lock();
    SELECT * INTO STRICT c FROM hubuum_control.task_retention_control WHERE id=1;
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1;
    IF (selected_revision<=covered_revision AND covered_revision<=c.revision
        AND authority->>'lineage'=lineage::text AND authority->>'epoch'=epoch::text
        AND expiry_floor<=clock_timestamp() AND jsonb_array_length(targets) BETWEEN 1 AND 1000) IS NOT TRUE THEN
        RAISE EXCEPTION 'Receipt expiry protection does not cover the selected authority' USING ERRCODE='40001';
    END IF;
    FOR target IN SELECT value FROM jsonb_array_elements(targets) LOOP
        SELECT * INTO receipt FROM hubuum_control.task_receipts
          WHERE principal_identity=(target #>> '{submission,principal}')::uuid
            AND protected_key=target #>> '{submission,protected_key}';
        IF NOT FOUND OR receipt.generation IS DISTINCT FROM (target->>'generation')::uuid THEN
            IF c.receipt_expiry_floor>=expiry_floor THEN CONTINUE; END IF;
            RAISE EXCEPTION 'Receipt expiry generation changed' USING ERRCODE='40001';
        END IF;
        IF (receipt.task_identity=(target->>'task')::uuid AND receipt.expires_at<=expiry_floor) IS NOT TRUE THEN
            RAISE EXCEPTION 'Receipt expiry requires the exact fixed terminal anchor' USING ERRCODE='23514';
        END IF;
        DELETE FROM hubuum_control.task_receipts WHERE task_identity=receipt.task_identity;
        removed_count:=removed_count+1;
        removed_bytes:=removed_bytes+receipt.encoded_bytes;
    END LOOP;
    IF removed_count=0 AND c.receipt_expiry_floor>=expiry_floor THEN RETURN c.revision; END IF;
    UPDATE hubuum_control.task_retention_control SET revision=revision+1,
        receipt_expiry_floor=GREATEST(receipt_expiry_floor,expiry_floor),
        receipt_count=receipt_count-removed_count,receipt_bytes=receipt_bytes-removed_bytes WHERE id=1;
    RETURN c.revision+1;
END $$;

DROP TRIGGER guard_reserved_task_key ON hubuum_control.task_receipts;
DROP FUNCTION hubuum_control.guard_reserved_task_key();
DROP FUNCTION public.hubuum_reserved_task_key(TEXT);
DROP TABLE hubuum_control.erased_task_key_reservations;

DROP TRIGGER record_export_template_run_size ON public.export_templates;
DROP FUNCTION hubuum_control.record_export_template_run_size();
DROP FUNCTION public.hubuum_export_template_run_source_bytes(integer);
DROP TABLE hubuum_control.export_template_run_sizes;
DROP FUNCTION hubuum_control.export_template_run_size(public.export_templates);
