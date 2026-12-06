SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

-- Offline construction on retained, payload-free authority. Neither ordinary
-- event retention nor deleting a current resource updates these identities.
CREATE INDEX expiry_member_audit_resource ON hubuum_control.history_expiry_members (resource_uuid,version_uuid) INCLUDE (intent_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX expiry_member_audit_version ON hubuum_control.history_expiry_members (version_uuid) INCLUDE (intent_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX erasure_member_audit_version ON hubuum_control.erasure_audit_members (version_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX movement_member_audit_resource ON hubuum_control.archive_movement_audit (resource_uuid,version_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX movement_member_audit_version ON hubuum_control.archive_movement_audit (version_uuid); -- hubuum-compat: bounded-transactional-index

-- Same domain, UUID bytes, version and variant as history_lifecycle::audit::event_identity.
CREATE FUNCTION hubuum_control.history_audit_identity(operation UUID, name TEXT) RETURNS UUID
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $$
    WITH raw AS (SELECT substr(sha256(convert_to('hubuum.history-policy.audit.v1','UTF8') ||
         decode('00','hex') || uuid_send(operation) || convert_to(name,'UTF8')),1,16) AS b)
    SELECT encode(set_byte(set_byte(b,6,(get_byte(b,6) & 15) | 128),8,(get_byte(b,8) & 63) | 128),'hex')::uuid FROM raw
$$;
REVOKE ALL ON FUNCTION hubuum_control.history_audit_identity(UUID,TEXT) FROM PUBLIC;

-- The application intersects these identities with its ordinary event
-- visibility, projection, pagination and retention in the same snapshot.
CREATE FUNCTION public.hubuum_lifecycle_member_events(
    resource UUID, version UUID, visible INTEGER[], include_system BOOLEAN)
RETURNS TABLE(event_uuid UUID)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    WITH scope AS MATERIALIZED (
        SELECT c.logical_identity #>> '{subject,identity,identity}' AS collection
        FROM public.collections c WHERE c.id=ANY(visible)
    ), selected_batches AS MATERIALIZED (
        SELECT DISTINCT m.intent_uuid FROM hubuum_control.history_expiry_members m
        WHERE (resource IS NOT NULL OR version IS NOT NULL)
          AND (resource IS NULL OR m.resource_uuid=resource) AND (version IS NULL OR m.version_uuid=version)
    ), intents AS MATERIALIZED (
        SELECT b.intent_uuid AS batch, i AS intent
        FROM hubuum_control.history_lifecycle_control c
        CROSS JOIN LATERAL jsonb_array_elements(c.material #> '{authority,expiry}') i
        JOIN selected_batches b ON b.intent_uuid=(i #>> '{manifest,identity}')::uuid
        WHERE c.id=1
    ), members AS MATERIALIZED (
        SELECT DISTINCT i.batch, s.collection, m #>> '{target,resource}' AS r, m #>> '{target,version}' AS v
        FROM intents i
        CROSS JOIN LATERAL jsonb_array_elements(i.intent #> '{manifest,members}') m
        CROSS JOIN LATERAL jsonb_array_elements(m->'attributions') a
        JOIN scope s ON s.collection=a->>'collection'
    ), affected AS MATERIALIZED (
        SELECT DISTINCT m.batch,m.collection,
               hubuum_control.history_audit_identity(m.batch,'operation:' || m.collection) AS operation
        FROM members m WHERE (resource IS NULL OR m.r=resource::text) AND (version IS NULL OR m.v=version::text)
    ), batch_events AS (
        SELECT a.operation,n.name
        FROM affected a JOIN intents i USING (batch)
        CROSS JOIN (VALUES ('lifecycle.erasure.requested'),('lifecycle.erasure.access_restricted'),
                           ('lifecycle.erasure.blocked')) n(name)
        WHERE n.name <> 'lifecycle.erasure.blocked' OR jsonb_typeof(i.intent->'cancellation')='object'
    ), removals AS (
        SELECT a.operation,m.r,m.v FROM intents i
        CROSS JOIN LATERAL jsonb_array_elements(i.intent->'removals') receipt
        JOIN members m ON m.batch=i.batch AND m.r=receipt #>> '{target,resource}' AND m.v=receipt #>> '{target,version}'
        JOIN affected a ON a.batch=m.batch AND a.collection=m.collection
        WHERE i.intent->>'membership_encoding' IS NULL
           OR ((resource IS NULL OR m.r=resource::text) AND (version IS NULL OR m.v=version::text))
    )
    SELECT e.event_uuid FROM hubuum_control.erasure_audit_members e
        WHERE include_system AND (resource IS NOT NULL OR version IS NOT NULL)
          AND (resource IS NULL OR e.resource_uuid=resource) AND (version IS NULL OR e.version_uuid=version)
    UNION ALL
    SELECT m.event_id FROM hubuum_control.archive_movement_audit m JOIN scope s ON s.collection=m.resource_uuid::text
        WHERE m.event_id IS NOT NULL AND (resource IS NOT NULL OR version IS NOT NULL)
          AND (resource IS NULL OR m.resource_uuid=resource) AND (version IS NULL OR m.version_uuid=version)
    UNION ALL
    SELECT hubuum_control.history_audit_identity(b.operation,b.name) FROM batch_events b
    UNION ALL
    SELECT hubuum_control.history_audit_identity(
        hubuum_control.history_audit_identity(r.operation,'removed:' || r.r || ':' || r.v),
        'lifecycle.erasure.copy_removed') FROM removals r
$$;
REVOKE ALL ON FUNCTION public.hubuum_lifecycle_member_events(UUID,UUID,INTEGER[],BOOLEAN) FROM PUBLIC;
