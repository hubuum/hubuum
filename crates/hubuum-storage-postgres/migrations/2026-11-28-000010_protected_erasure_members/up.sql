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
