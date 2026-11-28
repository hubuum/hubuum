SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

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
