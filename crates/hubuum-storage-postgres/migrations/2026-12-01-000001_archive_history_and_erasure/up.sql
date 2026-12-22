-- Packed history catalogs
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

ALTER TABLE hubuum_control.history_archive_catalogs ADD COLUMN packed bytea;
ALTER TABLE hubuum_control.history_archive_catalogs ADD COLUMN version_count integer;
ALTER TABLE hubuum_control.history_archive_catalogs ALTER COLUMN material DROP NOT NULL;

-- HUBC v1: marker, resource UUID, generation, count and frame size in network
-- order, one Zstandard frame, then count complete 16-byte UUID / 32-byte digests.
ALTER TABLE hubuum_control.history_archive_catalogs ADD CONSTRAINT history_catalog_representation CHECK (
    (material IS NOT NULL AND packed IS NULL AND version_count IS NULL) OR
    (material IS NULL AND packed IS NOT NULL AND version_count BETWEEN 1 AND 10000
     AND octet_length(packed) BETWEEN 38 AND 4194304
     AND octet_length(packed) > 37 + 48 * version_count
     AND substr(packed, 1, 5) = decode('4855424301', 'hex')
     AND substr(packed, 6, 16) = uuid_send(resource)
     AND substr(packed, 22, 8) = int8send(generation)
     AND substr(packed, 30, 4) = int4send(version_count)
     AND substr(packed, 34, 4) = int4send(octet_length(packed) - 37 - 48 * version_count)) IS TRUE
) NOT VALID;
ALTER TABLE hubuum_control.history_archive_catalogs VALIDATE CONSTRAINT history_catalog_representation;

CREATE FUNCTION public.hubuum_history_archive_catalog_fetch(subject uuid, locked boolean,
    registration uuid, ownership uuid, image uuid, revision bigint)
RETURNS TABLE (material jsonb, packed bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive Legacy owner is unavailable';
    END IF;
    IF locked THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:' || subject::text, 0));
    END IF;
    RETURN QUERY SELECT c.material, c.packed FROM hubuum_control.history_archive_catalogs c WHERE c.resource=subject;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_catalog_fetch(uuid,boolean,uuid,uuid,uuid,bigint) FROM PUBLIC;

-- An older reader treats a missing row as an empty catalog. Never let it
-- observe SQL NULL for an existing catalog which uses the newer encoding.
CREATE OR REPLACE FUNCTION public.hubuum_history_archive_catalog_read(subject uuid, locked boolean,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE catalog record;
BEGIN
    SELECT * INTO catalog FROM public.hubuum_history_archive_catalog_fetch(subject,locked,registration,ownership,image,revision);
    IF catalog.packed IS NOT NULL THEN
        RAISE EXCEPTION 'Packed history archive catalog requires an upgraded reader';
    END IF;
    RETURN catalog.material;
END $$;

CREATE FUNCTION public.hubuum_history_archive_catalog_store(subject uuid, expected bigint,
    raw_material jsonb, encoded bytea, members integer, registration uuid, ownership uuid, image uuid, revision bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE current_generation bigint;
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE THEN RETURN FALSE; END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:' || subject::text, 0));
    SELECT c.generation INTO current_generation FROM hubuum_control.history_archive_catalogs c WHERE c.resource=subject;
    IF expected IS DISTINCT FROM COALESCE(current_generation,0) THEN RETURN FALSE; END IF;
    IF raw_material IS NOT NULL AND (
        (raw_material->>'generation')::bigint IS DISTINCT FROM expected+1 OR
        (raw_material->>'resource')::uuid IS DISTINCT FROM subject OR
        jsonb_typeof(raw_material->'versions') IS DISTINCT FROM 'array'
    ) THEN RETURN FALSE; END IF;
    INSERT INTO hubuum_control.history_archive_catalogs(resource,generation,material,packed,version_count)
        VALUES(subject, expected+1, raw_material, encoded, members)
        ON CONFLICT(resource) DO UPDATE SET generation=EXCLUDED.generation,material=EXCLUDED.material,
                                            packed=EXCLUDED.packed,version_count=EXCLUDED.version_count;
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_catalog_store(uuid,bigint,jsonb,bytea,integer,uuid,uuid,uuid,bigint) FROM PUBLIC;

-- Collection history description observations
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- The _history suffix keeps derived commitments read-only for runtime logins
-- under both existing and upgraded grant reconciliation.
CREATE TABLE public.collection_description_digest_history (
    history_id bigint PRIMARY KEY REFERENCES public.collections_history(history_id)
        ON DELETE CASCADE ON UPDATE CASCADE,
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    encoded_bytes integer NOT NULL CHECK (encoded_bytes >= 0)
);
REVOKE ALL ON public.collection_description_digest_history FROM PUBLIC;

-- Match primary_commitment_v1's UTF-8 digest and the escaped description
-- length used for capture admission. The two JSON quotes are framing.
CREATE FUNCTION public.hubuum_observe_collection_description(value text)
RETURNS TABLE (digest bytea, encoded_bytes integer)
LANGUAGE sql STABLE STRICT SET search_path = pg_catalog AS $$
    SELECT sha256(convert_to(value, 'UTF8')),
           octet_length(convert_to(to_json(value)::text, 'UTF8')) - 2
$$;

CREATE FUNCTION public.hubuum_refresh_collection_description_observation()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF octet_length(NEW.description) BETWEEN 1048576 AND 4194304 THEN
        INSERT INTO public.collection_description_digest_history (history_id, digest, encoded_bytes)
            SELECT NEW.history_id, digest, encoded_bytes
            FROM public.hubuum_observe_collection_description(NEW.description)
            ON CONFLICT (history_id) DO UPDATE
                SET digest = EXCLUDED.digest, encoded_bytes = EXCLUDED.encoded_bytes;
    ELSE
        DELETE FROM public.collection_description_digest_history WHERE history_id = NEW.history_id;
    END IF;
    RETURN NULL;
END $$;

CREATE TRIGGER observe_large_collection_description AFTER INSERT ON public.collections_history
    FOR EACH ROW WHEN (octet_length(NEW.description) BETWEEN 1048576 AND 4194304)
    EXECUTE FUNCTION public.hubuum_refresh_collection_description_observation();
CREATE TRIGGER refresh_large_collection_description AFTER UPDATE ON public.collections_history
    FOR EACH ROW WHEN (
        (octet_length(NEW.description) BETWEEN 1048576 AND 4194304
         OR octet_length(OLD.description) BETWEEN 1048576 AND 4194304)
        AND OLD.description COLLATE "C" IS DISTINCT FROM NEW.description COLLATE "C"
    ) EXECUTE FUNCTION public.hubuum_refresh_collection_description_observation();

-- CREATE TRIGGER holds the source table against concurrent writes until the
-- backfill commits. Existing and subsequently restored histories use the same
-- derivation as new writes.
INSERT INTO public.collection_description_digest_history (history_id, digest, encoded_bytes)
    SELECT h.history_id, o.digest, o.encoded_bytes
    FROM public.collections_history h
    CROSS JOIN LATERAL public.hubuum_observe_collection_description(h.description) o
    WHERE octet_length(h.description) BETWEEN 1048576 AND 4194304;

-- Protected erasure membership
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

-- The offline erasure contract retains a single historical member for every
-- system audit fact. Keep its lookup with protected authority through logical restore.
CREATE TABLE hubuum_control.erasure_audit_members (
    event_uuid UUID PRIMARY KEY,
    operation_uuid UUID NOT NULL,
    membership_uuid UUID NOT NULL,
    collection_uuid UUID NOT NULL,
    resource_uuid UUID NOT NULL,
    version_uuid UUID NOT NULL,
    authority_id SMALLINT NOT NULL DEFAULT 1 CHECK (authority_id = 1)
        REFERENCES hubuum_control.deletion_authority(id) ON DELETE CASCADE
);
CREATE INDEX erasure_audit_member_operation ON hubuum_control.erasure_audit_members (operation_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX erasure_audit_member_version ON hubuum_control.erasure_audit_members (resource_uuid, version_uuid); -- hubuum-compat: bounded-transactional-index
REVOKE ALL ON hubuum_control.erasure_audit_members FROM PUBLIC;

CREATE FUNCTION hubuum_control.erasure_audit_members_for(intents JSONB)
RETURNS TABLE(event_uuid UUID, operation_uuid UUID, membership_uuid UUID,
              collection_uuid UUID, resource_uuid UUID, version_uuid UUID)
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $$
    SELECT (fact->>'event_id')::UUID, operation::UUID, (intent #>> '{audit,membership}')::UUID,
           (intent #>> '{audit,collection}')::UUID, (copy #>> '{target,resource}')::UUID,
           (copy #>> '{target,version}')::UUID
    FROM jsonb_each(intents) AS i(operation, intent)
    CROSS JOIN LATERAL jsonb_array_elements(intent #> '{audit,events}') AS e(fact)
    CROSS JOIN LATERAL jsonb_each(intent->'bindings') AS b(copy_id, copy)
$$;
REVOKE ALL ON FUNCTION hubuum_control.erasure_audit_members_for(JSONB) FROM PUBLIC;

CREATE FUNCTION hubuum_control.sync_erasure_audit_members() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE
    before_intents JSONB := '{}'::JSONB;
    after_intents JSONB := '{}'::JSONB;
    replacements JSONB;
BEGIN
    IF TG_OP <> 'INSERT' THEN before_intents := OLD.material->'intents'; END IF;
    IF TG_OP <> 'DELETE' THEN after_intents := NEW.material->'intents'; END IF;
    IF before_intents = after_intents THEN RETURN NULL; END IF;

    DELETE FROM hubuum_control.erasure_audit_members
    WHERE operation_uuid IN (
        SELECT key::UUID FROM jsonb_each(before_intents)
        WHERE value IS DISTINCT FROM after_intents->key
    );
    SELECT jsonb_object_agg(key, value) INTO replacements FROM jsonb_each(after_intents)
    WHERE value IS DISTINCT FROM before_intents->key;
    INSERT INTO hubuum_control.erasure_audit_members
    (event_uuid, operation_uuid, membership_uuid, collection_uuid, resource_uuid, version_uuid)
    SELECT * FROM hubuum_control.erasure_audit_members_for(replacements);
    RETURN NULL;
END
$$;
REVOKE ALL ON FUNCTION hubuum_control.sync_erasure_audit_members() FROM PUBLIC;

-- Installing the trigger first holds the write lock through the bounded backfill.
CREATE TRIGGER sync_erasure_audit_members AFTER INSERT OR UPDATE OR DELETE
ON hubuum_control.deletion_authority FOR EACH ROW
EXECUTE FUNCTION hubuum_control.sync_erasure_audit_members();
INSERT INTO hubuum_control.erasure_audit_members
    (event_uuid, operation_uuid, membership_uuid, collection_uuid, resource_uuid, version_uuid)
SELECT member.* FROM hubuum_control.deletion_authority d
CROSS JOIN LATERAL hubuum_control.erasure_audit_members_for(d.material->'intents') AS member;

CREATE FUNCTION public.hubuum_read_erasure_audit_member(requested_event UUID)
RETURNS TABLE(operation UUID, membership UUID, collection UUID, resource UUID, version UUID)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT operation_uuid, membership_uuid, collection_uuid, resource_uuid, version_uuid
    FROM hubuum_control.erasure_audit_members WHERE event_uuid = requested_event
$$;
REVOKE ALL ON FUNCTION public.hubuum_read_erasure_audit_member(UUID) FROM PUBLIC;

-- Filesystem archive handoffs
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The identity and destination already live in immutable claim material. The
-- fixed ledger allowance covers this optional SHA-256 manifest digest.
ALTER TABLE hubuum_control.history_archive_publication_claims
    ADD COLUMN verified_manifest_digest BYTEA,
    ADD COLUMN catalog_generation BIGINT,
    ADD COLUMN catalog_digest BYTEA;

ALTER TABLE hubuum_control.history_archive_publication_claims
    ADD CONSTRAINT history_archive_verified_digest_size CHECK (octet_length(verified_manifest_digest)=32) NOT VALID,
    ADD CONSTRAINT history_archive_handoff_verified CHECK (
        (catalog_generation IS NULL AND catalog_digest IS NULL) OR
        (catalog_generation IS NOT NULL AND catalog_generation > 0 AND verified_manifest_digest IS NOT NULL
         AND catalog_digest IS NOT NULL AND octet_length(catalog_digest)=32)) NOT VALID;

CREATE FUNCTION public.hubuum_history_archive_checkpoint(parent UUID, parent_token UUID,
    child UUID, child_token UUID, runtime UUID, runtime_token UUID,
    original_request BYTEA, original_intent BYTEA, digest BYTEA)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE manifest JSONB; image UUID; deletion BIGINT; subject UUID; cutoff TIMESTAMPTZ;
BEGIN
    -- An older repeatable snapshot could miss the first catalog insertion even
    -- after taking the resource lock. The normal runtime uses READ COMMITTED.
    IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted')
        OR octet_length(digest)<>32 THEN RETURN FALSE; END IF;
    -- These coordinates are immutable. Recheck ownership under locks before
    -- storing evidence. Raw runtime calls go through the same authority gates.
    SELECT convert_from(a.material,'UTF8')::JSONB INTO manifest
      FROM hubuum_control.history_archive_publication_claims a
      WHERE a.publication_id=parent AND a.publication_ownership=parent_token
        AND a.producer_id=child AND a.producer_ownership=child_token
        AND a.request_commitment=original_request AND a.intent_commitment=original_intent;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    image := (manifest #>> '{execution,history,incarnation}')::UUID;
    deletion := (manifest #>> '{execution,history,deletion_revision}')::BIGINT;
    subject := (manifest #>> '{identity,resource}')::UUID;
    cutoff := LEAST((manifest->>'available_until')::TIMESTAMPTZ,
                    (manifest #>> '{execution,deadline}')::TIMESTAMPTZ);
    IF subject IS NULL OR public.hubuum_archive_history_entry(runtime,runtime_token,image,deletion) IS NOT TRUE
        THEN RETURN FALSE; END IF;
    -- Acquire child and parent in the same order as the native transaction
    -- entry. Keep the locking calls in separate statements for raw callers too.
    IF public.hubuum_history_producer_execution(parent,child,child_token) IS NOT TRUE
        THEN RETURN FALSE; END IF;
    IF public.hubuum_history_publication_execution(parent,parent_token,image,deletion,
        (manifest #>> '{execution,history,authority_revision}')::BIGINT,
        (manifest #>> '{execution,generation}')::BIGINT,'archive_read') IS NOT TRUE
        THEN RETURN FALSE; END IF;
    -- Serialize with catalog publication, including its first insertion.
    PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||subject::text,0));
    IF COALESCE((SELECT generation FROM hubuum_control.history_archive_catalogs WHERE resource=subject),0)
            IS DISTINCT FROM (manifest->>'generation')::BIGINT
        OR public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN FALSE; END IF;
    PERFORM 1 FROM hubuum_control.history_archive_publication_claims a
        JOIN hubuum_control.history_archive_captures h ON h.id=a.capture_id
        JOIN hubuum_control.history_publication_owners p ON p.id=a.publication_id
        JOIN hubuum_control.history_publication_producers c ON c.publication_id=p.id
        WHERE a.publication_id=parent AND a.publication_ownership=parent_token
          AND a.producer_id=child AND a.producer_ownership=child_token
          AND a.request_commitment=original_request AND a.intent_commitment=original_intent
          AND (a.verified_manifest_digest IS NULL OR a.verified_manifest_digest=digest)
          AND c.id=child AND c.ownership_token=child_token AND c.publication_claimed
          AND p.runtime_id=runtime AND p.producer_count=1 AND h.publication_claimed
          AND (h.material #>> '{selection,resource}')::UUID=subject
          AND h.material->'generation'=manifest->'generation'
          AND h.material->'execution'=manifest->'execution'
          AND h.expires_at>clock_timestamp()
        FOR UPDATE OF a NOWAIT;
    IF NOT FOUND OR cutoff IS NULL OR cutoff<=clock_timestamp() THEN RETURN FALSE; END IF;
    UPDATE hubuum_control.history_archive_publication_claims
       SET verified_manifest_digest=digest
       WHERE publication_id=parent AND verified_manifest_digest IS NULL;
    RETURN TRUE;
EXCEPTION WHEN lock_not_available THEN RETURN FALSE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_checkpoint(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA) FROM PUBLIC;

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

CREATE TABLE hubuum_control.history_archive_reconciled_handoffs (
    publication_id UUID PRIMARY KEY,
    record JSONB NOT NULL CHECK (jsonb_typeof(record) = 'object'
        AND octet_length(record::text) <= 524288
        AND record #>> '{manifest,execution,parent}' IS NOT NULL
        AND (record #>> '{manifest,execution,parent}')::uuid = publication_id),
    catalog_digest BYTEA NOT NULL CHECK (octet_length(catalog_digest) = 32),
    live_receipt BYTEA
);
REVOKE ALL ON hubuum_control.history_archive_reconciled_handoffs FROM PUBLIC;

-- Only the original live producer may read its committed generation. The adapter
-- checks the verified descriptor against the locked current catalog in this transaction.
CREATE FUNCTION public.hubuum_history_archive_handoff_receipt(
    parent UUID, parent_token UUID, child UUID, child_token UUID, runtime UUID, runtime_token UUID,
    original_request BYTEA, original_intent BYTEA, digest BYTEA)
RETURNS BIGINT LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE manifest JSONB; image UUID; deletion BIGINT; subject UUID; recorded BIGINT;
BEGIN
    IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted')
        THEN RETURN NULL; END IF;
    SELECT convert_from(a.material,'UTF8')::JSONB INTO manifest
      FROM hubuum_control.history_archive_publication_claims a
     WHERE a.publication_id=parent AND a.publication_ownership=parent_token
       AND a.producer_id=child AND a.producer_ownership=child_token
       AND a.request_commitment=original_request AND a.intent_commitment=original_intent
       AND a.verified_manifest_digest=digest AND a.catalog_generation IS NOT NULL;
    IF NOT FOUND THEN RETURN NULL; END IF;
    image := (manifest #>> '{execution,history,incarnation}')::UUID;
    deletion := (manifest #>> '{execution,history,deletion_revision}')::BIGINT;
    subject := (manifest #>> '{identity,resource}')::UUID;
    IF public.hubuum_archive_history_entry(runtime,runtime_token,image,deletion) IS NOT TRUE
        THEN RETURN NULL; END IF;
    IF public.hubuum_history_producer_execution(parent,child,child_token) IS NOT TRUE
        THEN RETURN NULL; END IF;
    IF public.hubuum_history_publication_execution(parent,parent_token,image,deletion,
        (manifest #>> '{execution,history,authority_revision}')::BIGINT,
        (manifest #>> '{execution,generation}')::BIGINT,'archive_read') IS NOT TRUE
        THEN RETURN NULL; END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||subject::TEXT,0));
    IF public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN NULL; END IF;
    SELECT a.catalog_generation INTO recorded
      FROM hubuum_control.history_archive_publication_claims a
      JOIN hubuum_control.history_archive_captures h ON h.id=a.capture_id
      JOIN hubuum_control.history_publication_owners p ON p.id=a.publication_id
      JOIN hubuum_control.history_publication_producers c ON c.publication_id=p.id
     WHERE a.publication_id=parent AND a.publication_ownership=parent_token
       AND a.producer_id=child AND a.producer_ownership=child_token
       AND a.request_commitment=original_request AND a.intent_commitment=original_intent
       AND a.verified_manifest_digest=digest AND a.catalog_digest IS NOT NULL
       AND h.publication_claimed AND h.expires_at>clock_timestamp()
       AND h.material->'execution'=manifest->'execution' AND h.material->'generation'=manifest->'generation'
       AND (h.material #>> '{selection,resource}')::UUID=subject
       AND p.runtime_id=runtime AND p.producer_count=1
       AND c.id=child AND c.ownership_token=child_token AND c.publication_claimed
       AND LEAST((manifest->>'available_until')::TIMESTAMPTZ,
                 (manifest #>> '{execution,deadline}')::TIMESTAMPTZ)>clock_timestamp()
     FOR SHARE OF a NOWAIT;
    RETURN recorded;
EXCEPTION WHEN lock_not_available THEN RETURN NULL;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_handoff_receipt(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA) FROM PUBLIC;

ALTER TABLE hubuum_control.history_archive_reconciled_handoffs
    ADD CONSTRAINT archive_live_receipt_owner CHECK (
        (live_receipt IS NOT NULL) = (record ? 'live_producer')
        AND octet_length(live_receipt)=32) NOT VALID;

-- The record survives a lost commit response. Only the original producer can confirm it.
CREATE FUNCTION public.hubuum_history_archive_live_completed(parent UUID, parent_token UUID,
    child UUID, child_token UUID, runtime UUID, runtime_token UUID,
    original_request BYTEA, original_intent BYTEA, digest BYTEA)
RETURNS BOOLEAN LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT EXISTS(SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs r
        WHERE r.publication_id=parent AND r.live_receipt=sha256(uuid_send(parent)||uuid_send(parent_token)
            ||uuid_send(child)||uuid_send(child_token)||uuid_send(runtime)||uuid_send(runtime_token)
            ||original_request||original_intent||digest)
        AND octet_length(original_request)=32 AND octet_length(original_intent)=32 AND octet_length(digest)=32
        AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims a WHERE a.publication_id=parent))
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_live_completed(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_complete(parent UUID, parent_token UUID,
    child UUID, child_token UUID, runtime UUID, runtime_token UUID,
    original_request BYTEA, original_intent BYTEA, digest BYTEA, observed BIGINT, descriptor JSONB, provider_response BYTEA)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE recorded BIGINT; manifest JSONB; source UUID; domain JSONB; subject UUID;
    material JSONB; catalog_digest BYTEA; verified JSONB; intent JSONB;
BEGIN
    recorded := public.hubuum_history_archive_handoff_receipt(parent,parent_token,child,child_token,
        runtime,runtime_token,original_request,original_intent,digest);
    IF recorded IS NULL OR recorded>observed THEN RETURN FALSE; END IF;
    SELECT convert_from(a.material,'UTF8')::jsonb,a.capture_id,p.isolation,a.catalog_digest
      INTO STRICT manifest,source,domain,catalog_digest
      FROM hubuum_control.history_archive_publication_claims a
      JOIN hubuum_control.history_publication_owners p ON p.id=a.publication_id
     WHERE a.publication_id=parent AND a.catalog_generation=recorded FOR UPDATE OF a NOWAIT;
    IF octet_length(provider_response) <> 32 OR manifest->'live_publication_commitment' IS DISTINCT FROM
        (SELECT jsonb_agg(get_byte(sha256(provider_response),i) ORDER BY i) FROM generate_series(0,31) AS i)
        THEN RETURN FALSE; END IF;
    subject := (manifest #>> '{identity,resource}')::UUID;
    IF domain IS NULL OR recorded IS DISTINCT FROM (manifest->>'generation')::BIGINT+1 THEN RETURN FALSE; END IF;
    SELECT c.material INTO material FROM hubuum_control.history_archive_catalogs c
        WHERE c.resource=subject AND c.generation=observed FOR SHARE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    SELECT jsonb_agg(get_byte(digest,i) ORDER BY i),jsonb_agg(get_byte(original_intent,i) ORDER BY i)
      INTO verified,intent FROM generate_series(0,31) AS i;
    IF descriptor->'identity' IS DISTINCT FROM manifest->'identity'
        OR descriptor #> '{location,identity}' IS DISTINCT FROM manifest->'location'
        OR descriptor #> '{location,manifest_digest}' IS DISTINCT FROM verified THEN RETURN FALSE; END IF;
    IF material IS NOT NULL THEN
        IF (observed=recorded AND sha256(convert_to(material::text,'UTF8'))<>catalog_digest)
            OR NOT EXISTS(SELECT 1 FROM jsonb_array_elements(material->'versions') v WHERE v=descriptor)
            THEN RETURN FALSE; END IF;
    ELSIF observed=recorded THEN
        -- The complete adapter decodes the locked packed generation and verifies the exact member.
        IF NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_catalogs c
            WHERE c.resource=subject AND sha256(c.packed)=catalog_digest) THEN RETURN FALSE; END IF;
    END IF;
    INSERT INTO hubuum_control.history_archive_reconciled_handoffs(publication_id,record,catalog_digest,live_receipt)
        VALUES(parent,jsonb_build_object('manifest',manifest,'intent_digest',intent,
            'verified_digest',verified,'generation',recorded,'live_producer',child,
            'isolation',domain,'reconciled_at',clock_timestamp()),catalog_digest,
            sha256(uuid_send(parent)||uuid_send(parent_token)||uuid_send(child)||uuid_send(child_token)
                ||uuid_send(runtime)||uuid_send(runtime_token)||original_request||original_intent||digest));
    DELETE FROM hubuum_control.history_archive_publication_claims WHERE publication_id=parent;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive claim changed during completion'; END IF;
    DELETE FROM hubuum_control.history_publication_producers
        WHERE publication_id=parent AND id=child AND ownership_token=child_token AND publication_claimed;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive producer changed during completion'; END IF;
    DELETE FROM hubuum_control.history_publication_owners WHERE id=parent AND ownership_token=parent_token;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive owner changed during completion'; END IF;
    UPDATE hubuum_control.history_archive_captures SET publication_claimed=FALSE WHERE id=source AND publication_claimed;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive capture pin changed during completion'; END IF;
    RETURN TRUE;
EXCEPTION WHEN lock_not_available THEN RETURN FALSE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_complete(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,BYTEA,BIGINT,JSONB,BYTEA) FROM PUBLIC;

-- Archive copy inventory
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- At most 1,024 durable captures can be retained at once.
CREATE INDEX history_archive_capture_version ON hubuum_control.history_archive_captures
    ((material #>> '{archive,identity,resource}'), (material #>> '{archive,identity,version}'))
    WHERE material #>> '{archive,identity,version}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- Keep only the exact logical subject and immutable physical reference.
-- Retries by any number of query owners share a single record.
CREATE TABLE hubuum_control.history_archive_reclaimed_pins (
    resource uuid NOT NULL, version uuid NOT NULL, destination uuid NOT NULL,
    artifact uuid NOT NULL, attempt uuid NOT NULL, object_version uuid NOT NULL,
    manifest_digest bytea NOT NULL CHECK (octet_length(manifest_digest)=32),
    catalog_displaced boolean NOT NULL DEFAULT false,
    PRIMARY KEY(resource, version, destination, artifact, attempt, object_version, manifest_digest)
);
REVOKE ALL ON hubuum_control.history_archive_reclaimed_pins FROM PUBLIC;

CREATE FUNCTION hubuum_control.retain_reclaimed_history_archive_pin() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $pin$
DECLARE
    descriptor jsonb := OLD.material->'archive';
    location jsonb := descriptor->'location';
    digest jsonb := location->'manifest_digest';
    digest_bytes bytea;
BEGIN
    IF descriptor IS NULL OR descriptor='null'::jsonb THEN RETURN OLD; END IF;
    IF jsonb_typeof(digest) IS DISTINCT FROM 'array' OR jsonb_array_length(digest)<>32 THEN
        RAISE EXCEPTION 'Invalid retained archive pin manifest digest';
    END IF;
    SELECT decode(string_agg(lpad(to_hex((b.value::text)::integer), 2, '0'), '' ORDER BY b.ordinal), 'hex')
      INTO digest_bytes FROM jsonb_array_elements(digest) WITH ORDINALITY b(value,ordinal)
      WHERE jsonb_typeof(b.value)='number' AND b.value::text ~ '^(0|[1-9][0-9]{0,2})$'
        AND (b.value::text)::integer BETWEEN 0 AND 255;
    INSERT INTO hubuum_control.history_archive_reclaimed_pins
        (resource,version,destination,artifact,attempt,object_version,manifest_digest)
    VALUES ((descriptor #>> '{identity,resource}')::uuid,(descriptor #>> '{identity,version}')::uuid,
            (location #>> '{identity,destination}')::uuid,(location #>> '{identity,artifact}')::uuid,
            (location #>> '{identity,attempt}')::uuid,(location #>> '{identity,version}')::uuid,digest_bytes)
    ON CONFLICT DO NOTHING;
    RETURN OLD;
END $pin$;
REVOKE ALL ON FUNCTION hubuum_control.retain_reclaimed_history_archive_pin() FROM PUBLIC;
CREATE TRIGGER retain_reclaimed_archive_pin AFTER DELETE ON hubuum_control.history_archive_captures
FOR EACH ROW EXECUTE FUNCTION hubuum_control.retain_reclaimed_history_archive_pin();

-- This table must be empty at commit. A publisher that only knows how to
-- replace the catalog cannot discard the prior generation's physical evidence.
CREATE TABLE hubuum_control.history_archive_pending_displacements (
    resource uuid PRIMARY KEY,
    generation bigint NOT NULL CHECK (generation > 1),
    expected_digest bytea CHECK (octet_length(expected_digest)=32)
);
REVOKE ALL ON hubuum_control.history_archive_pending_displacements FROM PUBLIC;

CREATE FUNCTION hubuum_control.archive_displacements_digest(locations jsonb) RETURNS bytea
LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog AS $digest$
    SELECT sha256(convert_to(COALESCE(jsonb_agg(value ORDER BY value),'[]'::jsonb)::text,'UTF8'))
    FROM jsonb_array_elements(locations)
$digest$;
REVOKE ALL ON FUNCTION hubuum_control.archive_displacements_digest(jsonb) FROM PUBLIC;

CREATE FUNCTION hubuum_control.require_archive_catalog_accounting() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $guard$
DECLARE
    expected jsonb;
BEGIN
    IF NEW.resource <> OLD.resource OR NEW.generation <> OLD.generation + 1 THEN
        RAISE EXCEPTION 'Invalid archive catalog generation transition';
    END IF;
    -- The database can independently verify both endpoints for logical JSON.
    -- Packed metadata is decoded and validated by its owning storage adapter.
    IF OLD.material IS NOT NULL AND NEW.material IS NOT NULL THEN
        SELECT COALESCE(jsonb_agg(location),'[]'::jsonb) INTO expected FROM (
            (SELECT jsonb_build_array(v #> '{identity,version}',v->'location') AS location
               FROM jsonb_array_elements(OLD.material->'versions') v)
            EXCEPT
            (SELECT jsonb_build_array(v #> '{identity,version}',v->'location')
               FROM jsonb_array_elements(NEW.material->'versions') v)
            LIMIT 1001
        ) displaced;
        IF jsonb_array_length(expected)>1000 THEN RAISE EXCEPTION 'Too many archive catalog displacements'; END IF;
    END IF;
    INSERT INTO hubuum_control.history_archive_pending_displacements(resource,generation,expected_digest)
        VALUES (NEW.resource,NEW.generation,hubuum_control.archive_displacements_digest(expected));
    RETURN NULL;
END $guard$;
REVOKE ALL ON FUNCTION hubuum_control.require_archive_catalog_accounting() FROM PUBLIC;
CREATE TRIGGER require_archive_catalog_accounting AFTER UPDATE ON hubuum_control.history_archive_catalogs
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.require_archive_catalog_accounting();

CREATE FUNCTION hubuum_control.check_archive_catalog_accounting() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $guard$
BEGIN
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_pending_displacements
              WHERE resource=NEW.resource AND generation=NEW.generation) THEN
        RAISE EXCEPTION 'Archive catalog replacement requires matching displacement evidence';
    END IF;
    RETURN NULL;
END $guard$;
REVOKE ALL ON FUNCTION hubuum_control.check_archive_catalog_accounting() FROM PUBLIC;
CREATE CONSTRAINT TRIGGER check_archive_catalog_accounting
    AFTER INSERT ON hubuum_control.history_archive_pending_displacements
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hubuum_control.check_archive_catalog_accounting();

-- The complete storage adapter owns decoding the installed representation and
-- supplies only former immutable references from its validated catalog update.
CREATE FUNCTION public.hubuum_history_archive_record_displacements(
    subject uuid, committed_generation bigint, locations jsonb,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $record$
DECLARE
    item jsonb;
    location jsonb;
    digest jsonb;
    digest_bytes bytea;
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE THEN RETURN false; END IF;
    IF jsonb_typeof(locations) IS DISTINCT FROM 'array' OR jsonb_array_length(locations)>1000
        OR octet_length(locations::text)>1048576 THEN RAISE EXCEPTION 'Invalid archive catalog displacement batch'; END IF;

    DELETE FROM hubuum_control.history_archive_pending_displacements
        WHERE resource=subject AND generation=committed_generation
          AND (expected_digest IS NULL OR expected_digest=hubuum_control.archive_displacements_digest(locations));
    IF NOT FOUND THEN RETURN false; END IF;
    FOR item IN SELECT value FROM jsonb_array_elements(locations) LOOP
        IF jsonb_typeof(item) IS DISTINCT FROM 'array' OR jsonb_array_length(item)<>2 THEN
            RAISE EXCEPTION 'Invalid archive catalog displacement';
        END IF;
        location := item->1;
        digest := location->'manifest_digest';
        IF jsonb_typeof(digest) IS DISTINCT FROM 'array' OR jsonb_array_length(digest)<>32 THEN
            RAISE EXCEPTION 'Invalid archive catalog manifest digest';
        END IF;
        SELECT decode(string_agg(lpad(to_hex(b.value::text::integer),2,'0'),'' ORDER BY b.i),'hex')
          INTO digest_bytes FROM jsonb_array_elements(digest) WITH ORDINALITY b(value,i)
          WHERE jsonb_typeof(b.value)='number' AND b.value::text ~ '^(0|[1-9][0-9]{0,2})$'
            AND b.value::text::integer BETWEEN 0 AND 255;
        INSERT INTO hubuum_control.history_archive_reclaimed_pins AS history
            (resource,version,destination,artifact,attempt,object_version,manifest_digest,catalog_displaced)
        VALUES (subject,(item->>0)::uuid,(location #>> '{identity,destination}')::uuid,
            (location #>> '{identity,artifact}')::uuid,(location #>> '{identity,attempt}')::uuid,
            (location #>> '{identity,version}')::uuid,digest_bytes,true)
        ON CONFLICT (resource,version,destination,artifact,attempt,object_version,manifest_digest)
        DO UPDATE SET catalog_displaced=true WHERE NOT history.catalog_displaced;
    END LOOP;
    RETURN true;
END $record$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_record_displacements(uuid,bigint,jsonb,uuid,uuid,uuid,bigint) FROM PUBLIC;
