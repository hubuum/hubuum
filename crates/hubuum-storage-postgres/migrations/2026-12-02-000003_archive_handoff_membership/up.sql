SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
CREATE INDEX history_archive_handoff_membership
    ON hubuum_control.history_archive_reconciled_handoffs
    (((record #>> '{manifest,identity,resource}')::uuid), ((record #>> '{manifest,identity,version}')::uuid),
     ((record->>'generation')::bigint) DESC, publication_id DESC); -- hubuum-compat: bounded-transactional-index

-- Record physical removal without retaining a collection name or payload.
CREATE TABLE hubuum_control.history_archive_source_retirements (
    publication_id UUID PRIMARY KEY REFERENCES hubuum_control.history_archive_reconciled_handoffs,
    resource_uuid UUID NOT NULL,
    version_uuid UUID NOT NULL,
    removal_xid XID8 NOT NULL,
    retired_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(publication_id, removal_xid)
);
REVOKE ALL ON hubuum_control.history_archive_source_retirements FROM PUBLIC;
-- Built on the new, empty receipt table before the trigger can insert rows.
CREATE INDEX history_archive_latest_source_retirement
    ON hubuum_control.history_archive_source_retirements(resource_uuid, version_uuid, retired_at DESC, publication_id DESC); -- hubuum-compat: bounded-transactional-index

-- Keep erasable historical authorization apart from the permanent handoff record.
CREATE TABLE hubuum_control.history_archive_retired_sources (
    resource_uuid UUID NOT NULL,
    version_uuid UUID NOT NULL,
    publication_id UUID NOT NULL UNIQUE,
    history_id BIGINT NOT NULL,
    removal_xid XID8 NOT NULL,
    material JSONB NOT NULL,
    UNIQUE(history_id, removal_xid),
    FOREIGN KEY(publication_id, removal_xid)
        REFERENCES hubuum_control.history_archive_source_retirements(publication_id, removal_xid)
        DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (resource_uuid, version_uuid),
    CHECK (jsonb_typeof(material) = 'object' AND octet_length(material::text) <= 8192
        AND (material->>'publication')::uuid IS NOT DISTINCT FROM publication_id
        AND (material #>> '{primary,authorization,identity,resource}')::uuid IS NOT DISTINCT FROM resource_uuid
        AND (material #>> '{primary,authorization,identity,version}')::uuid IS NOT DISTINCT FROM version_uuid)
);
REVOKE ALL ON hubuum_control.history_archive_retired_sources FROM PUBLIC;

CREATE FUNCTION hubuum_control.stage_collection_archive_removal()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
BEGIN
    IF TG_OP='UPDATE' THEN RAISE EXCEPTION 'Retired archive source is immutable'; END IF;
    NEW.removal_xid := pg_current_xact_id();
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.stage_collection_archive_removal() FROM PUBLIC;
CREATE TRIGGER stage_collection_archive_removal BEFORE INSERT OR UPDATE ON hubuum_control.history_archive_retired_sources
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.stage_collection_archive_removal();

-- Only a removal of the exact, pre-staged row in this transaction confirms
-- custody. Ordinary expiry/restore deletes perform one indexed lookup. They
-- cannot create a retirement, even if a matching catalog entry exists.
CREATE FUNCTION hubuum_control.confirm_collection_archive_removal()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE staged hubuum_control.history_archive_retired_sources%ROWTYPE;
BEGIN
    SELECT * INTO staged FROM hubuum_control.history_archive_retired_sources
        WHERE history_id=OLD.history_id AND removal_xid=pg_current_xact_id();
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF OLD.valid_to IS NULL OR OLD.op='D'
        OR staged.resource_uuid::text IS DISTINCT FROM OLD.logical_identity #>> '{subject,identity,identity}'
        OR staged.version_uuid::text IS DISTINCT FROM OLD.logical_identity #>> '{subject,version}'
        OR OLD.id IS DISTINCT FROM (staged.material #>> '{primary,authorization,collection}')::integer
        OR OLD.name IS DISTINCT FROM staged.material #>> '{primary,authorization,name}'
        OR OLD.valid_from IS DISTINCT FROM (staged.material #>> '{primary,valid_from}')::timestamptz
        OR OLD.valid_to IS DISTINCT FROM (staged.material #>> '{primary,valid_to}')::timestamptz THEN
        RAISE EXCEPTION 'Removed history differs from the staged archive source';
    END IF;
    INSERT INTO hubuum_control.history_archive_source_retirements(publication_id,resource_uuid,version_uuid,removal_xid)
        SELECT h.publication_id, staged.resource_uuid, staged.version_uuid, staged.removal_xid FROM hubuum_control.history_archive_reconciled_handoffs h
        WHERE h.publication_id=staged.publication_id
          AND h.record #> '{manifest,identity}' = staged.material #> '{primary,authorization,identity}'
          AND (h.record #>> '{manifest,valid_from}')::timestamptz=OLD.valid_from
          AND (h.record #>> '{manifest,valid_to}')::timestamptz=OLD.valid_to
          AND h.record #>> '{manifest,execution,history,incarnation}'=staged.material->>'image';
    IF NOT FOUND THEN RAISE EXCEPTION 'Removed history differs from the settled handoff'; END IF;
    RETURN NULL;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.confirm_collection_archive_removal() FROM PUBLIC;
CREATE TRIGGER confirm_collection_archive_removal AFTER DELETE ON public.collections_history
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.confirm_collection_archive_removal();

CREATE FUNCTION public.hubuum_history_archive_retired_source(
    subject uuid, version uuid, registration uuid, ownership uuid, image uuid, revision bigint
) RETURNS TABLE(source jsonb, handoff jsonb)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE
        OR public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN; END IF;
    RETURN QUERY
    SELECT s.material, jsonb_build_object(
        'publication', h.publication_id, 'identity', h.record #> '{manifest,identity}',
        'valid_from', h.record #> '{manifest,valid_from}', 'valid_to', h.record #> '{manifest,valid_to}',
        'generation', h.record->'generation', 'authorization_digest', h.record #> '{manifest,authorization_digest}',
        'location', jsonb_build_object('identity',h.record #> '{manifest,location}','manifest_digest',h.record->'verified_digest')
    ) FROM hubuum_control.history_archive_retired_sources s
    JOIN hubuum_control.history_archive_source_retirements t USING(publication_id,removal_xid)
    JOIN hubuum_control.history_archive_reconciled_handoffs h USING(publication_id)
    JOIN public.collections c ON c.id=(s.material #>> '{primary,authorization,collection}')::integer
        AND c.logical_identity #>> '{subject,identity,identity}'=subject::text
    WHERE s.resource_uuid=subject AND s.version_uuid=version AND (s.material->>'image')::uuid=image
      AND h.record #> '{manifest,identity}' = s.material #> '{primary,authorization,identity}'
      AND (h.record->>'generation')::numeric = (h.record #>> '{manifest,generation}')::numeric + 1
      AND (
          (h.live_receipt IS NOT NULL AND h.record->>'live_producer' = h.record #>> '{manifest,execution,child}')
          OR (h.live_receipt IS NULL AND h.record #>> '{recovery,incarnation}' <> h.record #>> '{manifest,execution,history,incarnation}')
      )
      AND NOT EXISTS (
          SELECT 1 FROM public.collections_history v
          WHERE v.logical_identity #>> '{subject,identity,identity}'=subject::text AND (
              v.logical_identity #>> '{subject,version}'=version::text OR (
                  v.valid_from < (s.material #>> '{primary,valid_to}')::timestamptz AND
                  (v.valid_to IS NULL OR (s.material #>> '{primary,valid_from}')::timestamptz < v.valid_to))));
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_retired_source(uuid,uuid,uuid,uuid,uuid,bigint) FROM PUBLIC;
