SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.deletion_authority WHERE material->>'format' = '4') THEN
        RAISE EXCEPTION 'Retained archive erasure decisions require deletion control format 4';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION public.hubuum_history_archive_record_displacements(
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
DROP FUNCTION hubuum_control.record_archive_displacements(uuid,bigint,jsonb);

ALTER TABLE hubuum_control.deletion_authority DROP CONSTRAINT deletion_authority_material_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE hubuum_control.deletion_authority
    ADD CONSTRAINT deletion_authority_material_check CHECK ((
        jsonb_typeof(material) = 'object'
        AND octet_length(material::text) <= 4194304
        AND material->>'format' IN ('1', '2', '3')
        AND material ?& ARRAY['lineage', 'epoch', 'revision', 'intents']
        AND (material->>'revision')::bigint >= 0
        AND jsonb_typeof(material->'intents') = 'object'
    ) IS TRUE) NOT VALID;
ALTER TABLE hubuum_control.deletion_authority VALIDATE CONSTRAINT deletion_authority_material_check;

DROP INDEX hubuum_control.history_archive_capture_segment_readers;
