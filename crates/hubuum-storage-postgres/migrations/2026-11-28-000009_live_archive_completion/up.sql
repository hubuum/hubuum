SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE hubuum_control.history_archive_reconciled_handoffs
    ADD COLUMN live_receipt BYTEA;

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
