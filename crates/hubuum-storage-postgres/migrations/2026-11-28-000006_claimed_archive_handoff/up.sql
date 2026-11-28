SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE hubuum_control.history_archive_publication_claims
    ADD COLUMN catalog_generation BIGINT,
    ADD COLUMN catalog_digest BYTEA,
    ADD CONSTRAINT history_archive_handoff_verified CHECK (
        (catalog_generation IS NULL AND catalog_digest IS NULL) OR
        (catalog_generation IS NOT NULL AND catalog_generation > 0 AND verified_manifest_digest IS NOT NULL
         AND catalog_digest IS NOT NULL AND octet_length(catalog_digest)=32)) NOT VALID;

-- Add one member under the original claim and stamp that claim in the same transaction.
-- The receipt never releases the source, capture pin, producer or byte reservation.
CREATE FUNCTION public.hubuum_history_archive_handoff(parent UUID, parent_token UUID, child UUID,
    child_token UUID, runtime UUID, runtime_token UUID, original_request BYTEA, original_intent BYTEA,
    digest BYTEA, descriptor JSONB, replacement JSONB)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE manifest JSONB; subject UUID; image UUID; deletion BIGINT; original_generation BIGINT;
    stored_generation BIGINT; recorded BIGINT; receipt_digest BYTEA; stored_digest BYTEA;
    stored JSONB; encoded BYTEA; written_here BOOLEAN; member_count INTEGER; member_digest JSONB; cutoff TIMESTAMPTZ; digest_array JSONB;
BEGIN
    IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted')
        OR octet_length(digest)<>32 THEN RETURN FALSE; END IF;
    SELECT convert_from(a.material,'UTF8')::JSONB INTO manifest
      FROM hubuum_control.history_archive_publication_claims a
      WHERE a.publication_id=parent AND a.publication_ownership=parent_token
        AND a.producer_id=child AND a.producer_ownership=child_token
        AND a.request_commitment=original_request AND a.intent_commitment=original_intent
        AND a.verified_manifest_digest=digest;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    image := (manifest #>> '{execution,history,incarnation}')::UUID;
    deletion := (manifest #>> '{execution,history,deletion_revision}')::BIGINT;
    subject := (manifest #>> '{identity,resource}')::UUID;
    original_generation := (manifest->>'generation')::BIGINT;
    cutoff := LEAST((manifest->>'available_until')::TIMESTAMPTZ,
                    (manifest #>> '{execution,deadline}')::TIMESTAMPTZ);
    IF subject IS NULL OR public.hubuum_archive_history_entry(runtime,runtime_token,image,deletion) IS NOT TRUE
        THEN RETURN FALSE; END IF;
    IF public.hubuum_history_producer_execution(parent,child,child_token) IS NOT TRUE
        THEN RETURN FALSE; END IF;
    IF public.hubuum_history_publication_execution(parent,parent_token,image,deletion,
            (manifest #>> '{execution,history,authority_revision}')::BIGINT,
            (manifest #>> '{execution,generation}')::BIGINT,'archive_read') IS NOT TRUE
        THEN RETURN FALSE; END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||subject::TEXT,0));
    IF public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN FALSE; END IF;
    SELECT a.catalog_generation,a.catalog_digest INTO recorded,receipt_digest FROM hubuum_control.history_archive_publication_claims a
        JOIN hubuum_control.history_archive_captures h ON h.id=a.capture_id
        JOIN hubuum_control.history_publication_owners p ON p.id=a.publication_id
        JOIN hubuum_control.history_publication_producers c ON c.publication_id=p.id
        WHERE a.publication_id=parent AND a.publication_ownership=parent_token
          AND a.producer_id=child AND a.producer_ownership=child_token
          AND a.request_commitment=original_request AND a.intent_commitment=original_intent
          AND a.verified_manifest_digest=digest AND h.publication_claimed AND c.publication_claimed
          AND p.runtime_id=runtime AND p.producer_count=1 AND c.id=child AND c.ownership_token=child_token
          AND (h.material #>> '{selection,resource}')::UUID=subject
          AND h.material->'execution'=manifest->'execution' AND h.material->'generation'=manifest->'generation'
          AND h.expires_at>clock_timestamp() FOR UPDATE OF a NOWAIT;
    IF NOT FOUND OR cutoff IS NULL OR cutoff<=clock_timestamp() THEN RETURN FALSE; END IF;
    SELECT jsonb_agg(get_byte(digest,i) ORDER BY i) INTO digest_array FROM generate_series(0,31) AS i;
    IF descriptor->'identity' IS DISTINCT FROM manifest->'identity'
        OR descriptor #> '{location,identity}' IS DISTINCT FROM manifest->'location'
        OR descriptor #> '{location,manifest_digest}' IS DISTINCT FROM digest_array
        OR descriptor->'valid_from' IS DISTINCT FROM manifest->'valid_from'
        OR descriptor->'valid_to' IS DISTINCT FROM manifest->'valid_to'
        OR descriptor->'dependencies' IS DISTINCT FROM '[]'::JSONB
        OR replacement->>'resource' IS DISTINCT FROM subject::TEXT
        OR (replacement->>'generation')::BIGINT IS DISTINCT FROM original_generation+1
        OR replacement->>'coverage' IS DISTINCT FROM 'PrimaryCopiesRequired'
        OR replacement #> '{versions,-1}' IS DISTINCT FROM descriptor THEN RETURN FALSE; END IF;
    -- The complete adapter decodes the locked catalog and uses its ordinary fenced writer
    -- to append exactly one member. A first receipt requires the catalog row written by
    -- this same transaction. In a packed catalog the final UUID and digest are uncompressed.
    SELECT c.generation, c.material, c.xmin=pg_current_xact_id()::xid
      INTO stored_generation,stored,written_here
      FROM hubuum_control.history_archive_catalogs c WHERE c.resource=subject;
    IF NOT FOUND OR stored_generation<>original_generation+1 THEN RETURN FALSE; END IF;
    IF stored IS NOT NULL THEN
        IF stored IS DISTINCT FROM replacement THEN RETURN FALSE; END IF;
        stored_digest := sha256(convert_to(stored::text,'UTF8'));
    ELSE
        -- Before the packed-catalog upgrade, material is NOT NULL and this branch is
        -- never executed. The resource lock covers both reads of this same generation.
        SELECT c.packed,c.version_count INTO STRICT encoded,member_count
          FROM hubuum_control.history_archive_catalogs c WHERE c.resource=subject;
        stored_digest := sha256(encoded);
        IF member_count IS DISTINCT FROM jsonb_array_length(replacement->'versions')
            OR substring(encoded FROM octet_length(encoded)-47 FOR 16)
                IS DISTINCT FROM uuid_send((manifest #>> '{identity,version}')::uuid) THEN RETURN FALSE; END IF;
        SELECT jsonb_agg(get_byte(encoded,octet_length(encoded)-32+i) ORDER BY i)
            INTO member_digest FROM generate_series(0,31) AS i;
        IF member_digest IS DISTINCT FROM descriptor->'payload_digest' THEN RETURN FALSE; END IF;
    END IF;
    IF recorded IS NOT NULL THEN
        RETURN recorded=stored_generation AND receipt_digest=stored_digest AND cutoff>clock_timestamp();
    END IF;
    IF NOT written_here OR cutoff<=clock_timestamp() THEN RETURN FALSE; END IF;
    UPDATE hubuum_control.history_archive_publication_claims
        SET catalog_generation=stored_generation,catalog_digest=stored_digest
        WHERE publication_id=parent;
    RETURN TRUE;
EXCEPTION WHEN lock_not_available THEN RETURN FALSE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_handoff(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA,JSONB,JSONB) FROM PUBLIC;
