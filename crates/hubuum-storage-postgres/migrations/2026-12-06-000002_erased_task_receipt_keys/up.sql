SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- Offline upgrade. Keep protected keys charged until independently covered expiry.
CREATE TABLE hubuum_control.erased_task_key_reservations (
    protected_key TEXT PRIMARY KEY CHECK (protected_key ~ '^[0-9a-f]{64}$'),
    generation UUID NOT NULL UNIQUE,
    expires_at TIMESTAMPTZ NOT NULL,
    material JSONB NOT NULL,
    encoded_bytes INTEGER NOT NULL CHECK (encoded_bytes BETWEEN 1 AND 1024),
    CHECK ((jsonb_typeof(material)='object'
        AND material - ARRAY['generation','expires_at','predecessor_protected']::text[]='{}'::jsonb
        AND (material->>'generation')::uuid=generation
        AND (material->>'expires_at')::timestamptz=expires_at
        AND jsonb_typeof(material->'predecessor_protected')='boolean') IS TRUE)
);
CREATE INDEX erased_task_key_expiry ON hubuum_control.erased_task_key_reservations (expires_at,generation)
    WHERE material->'predecessor_protected'='true'::jsonb;
REVOKE ALL ON hubuum_control.erased_task_key_reservations FROM PUBLIC;

CREATE FUNCTION public.hubuum_reserved_task_key(key TEXT) RETURNS JSONB
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT material FROM hubuum_control.erased_task_key_reservations WHERE protected_key=$1
$$;
REVOKE ALL ON FUNCTION public.hubuum_reserved_task_key(TEXT) FROM PUBLIC;

-- Protect admission even if a stale producer has already observed an earlier miss.
CREATE FUNCTION hubuum_control.guard_reserved_task_key() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.erased_task_key_reservations WHERE protected_key=NEW.protected_key) THEN
        RAISE EXCEPTION 'Protected submission key is reserved' USING ERRCODE='23505';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION hubuum_control.guard_reserved_task_key() FROM PUBLIC;
CREATE TRIGGER guard_reserved_task_key BEFORE INSERT OR UPDATE OF protected_key ON hubuum_control.task_receipts
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.guard_reserved_task_key();

CREATE OR REPLACE FUNCTION public.hubuum_task_control_read() RETURNS JSON
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT json_build_object('lineage',d.material->'lineage','epoch',d.material->'epoch',
        'revision',c.revision,'hold_release_revision',c.hold_release_revision,'activation',c.activation,'receipt_expiry_floor',c.receipt_expiry_floor,
        'receipts',COALESCE((SELECT json_agg(material ORDER BY principal_identity,protected_key) FROM hubuum_control.task_receipts),'[]'::json),
        'reserved_keys',COALESCE((SELECT json_object_agg(protected_key,material)
            FROM hubuum_control.erased_task_key_reservations),'{}'::json),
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
    RETURN QUERY SELECT candidates.material FROM (
        (SELECT r.expires_at,r.task_identity AS id,r.material FROM hubuum_control.task_receipts r
            WHERE r.expires_at<=clock_timestamp() ORDER BY r.expires_at,r.task_identity LIMIT batch_limit)
        UNION ALL
        (SELECT k.expires_at,k.generation AS id,jsonb_build_object('reserved_key',k.protected_key,'reservation',k.material)
            FROM hubuum_control.erased_task_key_reservations k
            WHERE k.material->'predecessor_protected'='true'::jsonb AND k.expires_at<=clock_timestamp() ORDER BY k.expires_at,k.generation LIMIT batch_limit)
    ) candidates ORDER BY candidates.expires_at,candidates.id LIMIT batch_limit;
END $$;

CREATE OR REPLACE FUNCTION public.hubuum_task_receipts_expire(selected_revision BIGINT, expiry_floor TIMESTAMPTZ,
    targets JSONB, covered_revision BIGINT, lineage UUID, epoch UUID) RETURNS BIGINT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE c hubuum_control.task_retention_control; authority JSONB; target JSONB;
    reserved hubuum_control.erased_task_key_reservations;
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
        IF target ? 'reserved_key' THEN
            SELECT * INTO reserved FROM hubuum_control.erased_task_key_reservations
                WHERE protected_key=target->>'reserved_key';
            IF NOT FOUND OR reserved.generation IS DISTINCT FROM (target #>> '{reservation,generation}')::uuid THEN
                IF c.receipt_expiry_floor>=expiry_floor THEN CONTINUE; END IF;
                RAISE EXCEPTION 'Reserved key generation changed' USING ERRCODE='40001';
            END IF;
            IF reserved.material->'predecessor_protected' IS DISTINCT FROM 'true'::jsonb
                OR reserved.material IS DISTINCT FROM target->'reservation' OR reserved.expires_at>expiry_floor THEN
                RAISE EXCEPTION 'Reserved key expiry requires the original terminal anchor' USING ERRCODE='23514';
            END IF;
            DELETE FROM hubuum_control.erased_task_key_reservations WHERE protected_key=reserved.protected_key;
            removed_count:=removed_count+1;
            removed_bytes:=removed_bytes+reserved.encoded_bytes;
            CONTINUE;
        END IF;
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
