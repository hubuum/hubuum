-- Workload capacity and data lifecycle. Stop all writers for this transaction.
-- Section names identify related DDL and focused test fixtures.
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '600s';

-- Begin logical_identities
-- Identity mappings have no cascading dependency on replaceable application
-- rows. They retain evidence for deleted resources and discarded restore paths.

CREATE SCHEMA IF NOT EXISTS hubuum_control;
REVOKE ALL ON SCHEMA hubuum_control FROM PUBLIC;

CREATE TABLE hubuum_control.identity_backfill (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    cohort UUID NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    completed BOOLEAN NOT NULL DEFAULT FALSE
);
INSERT INTO hubuum_control.identity_backfill DEFAULT VALUES;

CREATE TABLE hubuum_control.identity_mapping (
    resource_identity UUID PRIMARY KEY,
    family TEXT NOT NULL,
    cohort UUID,
    legacy_key JSONB,
    CHECK ((cohort IS NULL) = (legacy_key IS NULL)),
    UNIQUE (cohort, family, legacy_key)
);

-- A closed adapter-owned description, never supplied by an application caller.
CREATE FUNCTION hubuum_identity_layout()
RETURNS TABLE (relation_name TEXT, family TEXT, mode TEXT)
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $function$
    VALUES
        ('collections', 'collection', 'resource'),
        ('hubuumclass', 'class', 'resource'),
        ('hubuumobject', 'object', 'resource'),
        ('hubuumclass_relation', 'class_relation', 'resource'),
        ('hubuumobject_relation', 'object_relation', 'resource'),
        ('export_templates', 'export_template', 'resource'),
        ('remote_targets', 'remote_target', 'resource'),
        ('identity_scopes', 'identity_scope', 'resource'),
        ('groups', 'group', 'resource'),
        ('computed_field_definitions', 'computed_definition', 'resource'),
        ('event_sinks', 'event_sink', 'resource'),
        ('event_subscriptions', 'event_subscription', 'resource'),
        ('query_usage_declarations', 'query_usage_declaration', 'resource'),
        ('principals', 'principal', 'principal'),
        ('users', 'principal', 'principal_extension'),
        ('service_accounts', 'principal', 'principal_extension'),
        ('tasks', 'task', 'task'),
        ('collections_history', 'collection', 'history'),
        ('hubuumclass_history', 'class', 'history'),
        ('hubuumobject_history', 'object', 'history'),
        ('hubuumclass_relation_history', 'class_relation', 'history'),
        ('hubuumobject_relation_history', 'object_relation', 'history'),
        ('export_templates_history', 'export_template', 'history'),
        ('remote_targets_history', 'remote_target', 'history'),
        ('computed_field_history', 'class', 'definition_history'),
        ('class_schema_revisions', 'class', 'schema_revision'),
        ('class_schema_history', 'class', 'schema_history'),
        ('group_memberships', 'membership', 'association'),
        ('group_membership_sources', 'membership_source', 'association'),
        ('permissions', 'permission', 'association'),
        ('event_sink_collection_grants', 'event_sink_grant', 'association'),
        ('object_schema_evidence', 'object_schema_evidence', 'association'),
        ('import_task_results', 'import_result', 'association'),
        ('export_task_outputs', 'export_output', 'association'),
        ('backup_task_outputs', 'backup_output', 'association'),
        ('remote_call_results', 'remote_result', 'association'),
        ('schema_profile_outputs', 'schema_profile', 'association'),
        ('schema_validation_work', 'schema_validation', 'association'),
        ('schema_impact_findings', 'schema_impact', 'association'),
        ('schema_repair_reports', 'schema_repair', 'association'),
        ('events', 'event', 'association'),
        ('event_deliveries', 'event_delivery', 'association'),
        ('restore_jobs', 'restore_job', 'association'),
        ('restore_success_receipts', 'restore_receipt', 'association')
$function$;

CREATE FUNCTION hubuum_legacy_resource_identity(identity_family TEXT, source_row JSONB)
RETURNS UUID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE
    source_cohort UUID;
    source_key JSONB;
    result UUID;
BEGIN
    IF source_row->>'id' IS NULL OR source_row->>'created_at' IS NULL THEN
        RAISE EXCEPTION 'Legacy resource identity requires an id and creation timestamp';
    END IF;
    SELECT cohort INTO STRICT source_cohort FROM hubuum_control.identity_backfill WHERE singleton;
    -- Creation instants are evidence, their JSON formatting is not. In
    -- particular, query-usage timestamps include the session timezone while
    -- the other resource families store timezone-free UTC timestamps.
    source_key := jsonb_build_array(source_row->'id',
        CASE WHEN identity_family = 'query_usage_declaration'
            THEN extract(epoch FROM (source_row->>'created_at')::TIMESTAMPTZ)
            ELSE extract(epoch FROM (source_row->>'created_at')::TIMESTAMP)
        END);
    SELECT resource_identity INTO result FROM hubuum_control.identity_mapping
     WHERE cohort = source_cohort AND family = identity_family AND legacy_key = source_key;
    IF result IS NOT NULL THEN RETURN result; END IF;
    INSERT INTO hubuum_control.identity_mapping (resource_identity, family, cohort, legacy_key)
    VALUES (gen_random_uuid(), identity_family, source_cohort, source_key)
    ON CONFLICT (cohort, family, legacy_key) DO NOTHING;
    SELECT resource_identity INTO STRICT result FROM hubuum_control.identity_mapping
     WHERE cohort = source_cohort AND family = identity_family AND legacy_key = source_key;
    RETURN result;
END
$function$;

CREATE FUNCTION hubuum_known_identity(identity UUID)
RETURNS JSONB LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $function$
    SELECT jsonb_build_object('state', 'known', 'identity', identity)
$function$;

CREATE FUNCTION hubuum_unresolved_identity(legacy_id BIGINT, legacy_revision BIGINT DEFAULT NULL)
RETURNS JSONB LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $function$
    SELECT jsonb_build_object('state', 'unresolved', 'legacy',
        jsonb_strip_nulls(jsonb_build_object('cohort', cohort, 'legacy_id', legacy_id, 'revision', legacy_revision)))
    FROM hubuum_control.identity_backfill WHERE singleton
$function$;

-- The JSON evidence is an internal logical contract. It is projected and
-- validated as crate-owned types at the adapter boundary, never as a pool or
-- arbitrary query builder in application code.
DO $columns$
DECLARE layout RECORD;
BEGIN
    FOR layout IN SELECT * FROM public.hubuum_identity_layout() LOOP
        EXECUTE format('ALTER TABLE public.%I ADD COLUMN logical_identity JSONB', layout.relation_name);
    END LOOP;
END
$columns$;

-- Reference descriptors use logical backup field names. Only these explicitly
-- described fields are identities: arbitrary user JSON is never traversed.
CREATE FUNCTION hubuum_identity_reference_layout()
RETURNS TABLE (column_name TEXT, logical_name TEXT, family TEXT)
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $function$
    VALUES
        ('parent_collection_id', 'parent_collection_id', 'collection'),
        ('collection_id', 'collection_id', 'collection'),
        ('hubuum_class_id', 'class_id', 'class'),
        ('class_id', 'class_id', 'class'),
        ('from_hubuum_class_id', 'from_class_id', 'class'),
        ('from_class_id', 'from_class_id', 'class'),
        ('to_hubuum_class_id', 'to_class_id', 'class'),
        ('to_class_id', 'to_class_id', 'class'),
        ('from_hubuum_object_id', 'from_object_id', 'object'),
        ('from_object_id', 'from_object_id', 'object'),
        ('to_hubuum_object_id', 'to_object_id', 'object'),
        ('to_object_id', 'to_object_id', 'object'),
        ('object_id', 'object_id', 'object'),
        ('class_relation_id', 'class_relation_id', 'class_relation'),
        ('identity_scope_id', 'identity_scope_id', 'identity_scope'),
        ('source_scope_id', 'source_scope_id', 'identity_scope'),
        ('group_id', 'group_id', 'group'),
        ('owner_group_id', 'owner_group_id', 'group'),
        ('sink_id', 'sink_id', 'event_sink'),
        ('subscription_id', 'subscription_id', 'event_subscription'),
        ('target_id', 'target_id', 'remote_target'),
        ('principal_id', 'principal_id', 'principal'),
        ('actor_id', 'actor_principal_id', 'principal'),
        ('actor_user_id', 'actor_principal_id', 'principal'),
        ('actor_principal_id', 'actor_principal_id', 'principal'),
        ('initiator_user_id', 'initiator_principal_id', 'principal'),
        ('initiator_principal_id', 'initiator_principal_id', 'principal'),
        ('submitted_by', 'submitted_by', 'principal'),
        ('created_by', 'created_by', 'principal'),
        ('updated_by', 'updated_by', 'principal'),
        ('deleted_by', 'deleted_by', 'principal'),
        ('cancel_requested_by', 'cancel_requested_by', 'principal'),
        ('requested_by', 'requested_by', 'principal'),
        ('owner_user_id', 'owner_principal_id', 'principal'),
        ('task_id', 'task_id', 'task')
$function$;

CREATE FUNCTION hubuum_identity_reference(identity_family TEXT, legacy_id BIGINT, historical BOOLEAN)
RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE layout RECORD; target JSONB; reference JSONB;
BEGIN
    IF NOT historical THEN
        SELECT * INTO STRICT layout FROM public.hubuum_identity_layout()
        WHERE family = identity_family AND mode IN ('resource', 'principal', 'task');
        EXECUTE format('SELECT to_jsonb(t) FROM public.%I t WHERE id = $1', layout.relation_name)
            INTO target USING legacy_id;
        IF target IS NOT NULL THEN
            reference := target #> '{logical_identity,subject,identity}';
            IF reference IS NULL THEN
                reference := public.hubuum_known_identity(
                    public.hubuum_legacy_resource_identity(identity_family, target));
            END IF;
        END IF;
    END IF;
    reference := COALESCE(reference, public.hubuum_unresolved_identity(legacy_id));
    IF identity_family IN ('principal', 'task') THEN
        RETURN jsonb_build_object('kind', identity_family, 'reference', reference);
    END IF;
    RETURN jsonb_build_object('kind', 'resource', 'family', identity_family, 'reference', reference);
END
$function$;

CREATE FUNCTION hubuum_identity_version(identity_family TEXT, legacy_id BIGINT, legacy_revision BIGINT, historical BOOLEAN)
RETURNS JSONB LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE relation_name TEXT; target JSONB; reference JSONB;
BEGIN
    IF NOT historical THEN
        IF identity_family = 'schema' THEN
            relation_name := 'class_schema_revisions';
            SELECT to_jsonb(r) INTO target FROM public.class_schema_revisions r
                WHERE class_id = legacy_id AND revision = legacy_revision;
        ELSE
            SELECT l.relation_name INTO STRICT relation_name FROM public.hubuum_identity_layout() l
                WHERE l.family = identity_family AND mode = 'resource';
            EXECUTE format('SELECT to_jsonb(t) FROM public.%I t WHERE id = $1 AND revision = $2', relation_name)
                INTO target USING legacy_id, legacy_revision;
            IF target IS NULL AND EXISTS (SELECT 1 FROM public.hubuum_identity_layout() l
                WHERE l.family = identity_family AND l.mode = 'history') THEN
                -- A native audit append follows the mutation. Its before-version
                -- is already closed; a deletion may have removed the live row.
                EXECUTE format('SELECT to_jsonb(h) FROM public.%I h WHERE id = $1
                    AND revision = $2 AND op <> ''D'' ORDER BY history_id DESC LIMIT 1', relation_name || '_history')
                    INTO target USING legacy_id, legacy_revision;
                relation_name := relation_name || '_history';
            END IF;
        END IF;
        IF target IS NOT NULL THEN
            reference := public.hubuum_known_identity((COALESCE(NULLIF(target->'logical_identity', 'null'),
                public.hubuum_legacy_identity(relation_name, target)) #>> '{subject,version}')::UUID);
        END IF;
    END IF;
    RETURN jsonb_build_object('kind', 'version', 'reference', COALESCE(reference,
        public.hubuum_unresolved_identity(legacy_id, legacy_revision)));
END
$function$;

CREATE FUNCTION hubuum_capture_identity_references(source_row JSONB, previous_row JSONB, historical BOOLEAN)
RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE descriptor RECORD; result JSONB := '{}'; reference JSONB; path TEXT;
    embedded JSONB; member RECORD; prefix TEXT; nested JSONB; reference_family TEXT;
    pointer TEXT[]; parent_pointer TEXT[]; original JSONB;
BEGIN
    FOR descriptor IN SELECT * FROM public.hubuum_identity_reference_layout() LOOP
        path := '/' || descriptor.logical_name;
        IF source_row->>descriptor.column_name IS NULL THEN
            -- SET NULL removes the compatibility FK, not the captured actor or
            -- task attribution retained by this record.
            reference := previous_row #> ARRAY['logical_identity', 'references', path];
            IF descriptor.family IN ('principal', 'task') AND reference IS NOT NULL AND NOT (result ? path) THEN
                result := result || jsonb_build_object(path, reference);
            END IF;
            CONTINUE;
        END IF;
        reference := NULL;
        IF source_row->descriptor.column_name = previous_row->descriptor.column_name THEN
            reference := previous_row #> ARRAY['logical_identity', 'references', path];
        END IF;
        IF previous_row IS NULL THEN
            reference := COALESCE(reference, source_row #> ARRAY['logical_identity', 'references', path]);
        END IF;
        IF reference IS NULL THEN
            reference := public.hubuum_identity_reference(
                descriptor.family, (source_row->>descriptor.column_name)::BIGINT, historical);
        END IF;
        result := result || jsonb_build_object(path, reference);
    END LOOP;
    IF source_row->>'schema_revision' IS NOT NULL THEN
        result := result || jsonb_build_object('/schema_revision', public.hubuum_identity_version('schema',
            (source_row->>'class_id')::BIGINT, (source_row->>'schema_revision')::BIGINT, historical));
    END IF;
    IF source_row->>'object_revision' IS NOT NULL THEN
        result := result || jsonb_build_object('/object_revision', public.hubuum_identity_version('object',
            (source_row->>'object_id')::BIGINT, (source_row->>'object_revision')::BIGINT, historical));
    END IF;
    IF jsonb_typeof(source_row #> '{include,related_objects}') = 'object' THEN
        FOR member IN SELECT * FROM jsonb_each(source_row #> '{include,related_objects}') LOOP
            prefix := '/include/related_objects/' || replace(replace(member.key, '~', '~0'), '/', '~1');
            FOR descriptor IN SELECT * FROM (VALUES ('class_id', 'class'), ('class_relation_id', 'class_relation')) d(field, family) LOOP
                IF member.value->>descriptor.field IS NOT NULL THEN
                    result := result || jsonb_build_object(prefix || '/' || descriptor.field,
                        public.hubuum_identity_reference(descriptor.family, (member.value->>descriptor.field)::BIGINT, historical));
                END IF;
            END LOOP;
        END LOOP;
    END IF;
    IF jsonb_typeof(source_row->'definitions') = 'array' THEN
        FOR member IN SELECT value, ordinality FROM jsonb_array_elements(source_row->'definitions') WITH ORDINALITY LOOP
            prefix := '/definitions/' || (member.ordinality - 1)::TEXT;
            result := result || jsonb_build_object(
                prefix || '/id', public.hubuum_identity_reference('computed_definition', (member.value->>'id')::BIGINT, historical),
                prefix || '/class_id', public.hubuum_identity_reference('class', (member.value->>'class_id')::BIGINT, historical),
                prefix || '/revision', public.hubuum_identity_version('computed_definition',
                    (member.value->>'id')::BIGINT, (member.value->>'revision')::BIGINT, historical));
        END LOOP;
    END IF;
    IF jsonb_typeof(source_row->'snapshot') = 'object' THEN
        embedded := source_row->'snapshot';
        nested := public.hubuum_capture_identity_references(embedded, NULL, historical);
        FOR member IN SELECT * FROM jsonb_each(nested) LOOP
            result := result || jsonb_build_object('/snapshot' || member.key, member.value);
        END LOOP;
        IF embedded->>'class_id' IS NOT NULL AND embedded->>'revision' IS NOT NULL THEN
            reference := embedded #> '{logical_identity,subject,version}';
            reference := CASE WHEN reference IS NULL THEN
                public.hubuum_identity_version('schema', (embedded->>'class_id')::BIGINT,
                    (embedded->>'revision')::BIGINT, TRUE)
                ELSE jsonb_build_object('kind', 'version', 'reference', jsonb_build_object('state', 'known', 'identity', reference)) END;
            result := result || jsonb_build_object('/snapshot/revision', reference);
        END IF;
    END IF;
    IF jsonb_typeof(source_row #> '{discovery_metadata,data}') = 'object' THEN
        embedded := source_row #> '{discovery_metadata,data}';
        nested := public.hubuum_capture_identity_references(embedded, NULL, historical);
        FOR member IN SELECT * FROM jsonb_each(nested) LOOP
            result := result || jsonb_build_object('/discovery_metadata/data' || member.key, member.value);
        END LOOP;
        FOR descriptor IN SELECT * FROM (VALUES ('template_id', 'export_template'), ('remote_target_id', 'remote_target')) d(field, family) LOOP
            IF embedded->>descriptor.field IS NOT NULL THEN
                result := result || jsonb_build_object('/discovery_metadata/data/' || descriptor.field,
                    public.hubuum_identity_reference(descriptor.family, (embedded->>descriptor.field)::BIGINT, historical));
            END IF;
        END LOOP;
        IF jsonb_typeof(embedded->'target') = 'object' THEN
            nested := public.hubuum_capture_identity_references(embedded->'target', NULL, historical);
            FOR member IN SELECT * FROM jsonb_each(nested) LOOP
                result := result || jsonb_build_object('/discovery_metadata/data/target' || member.key, member.value);
            END LOOP;
            reference_family := embedded #>> '{target,type}';
            IF reference_family IN ('class_relation', 'object_relation') THEN
                result := result || jsonb_build_object('/discovery_metadata/data/target/relation_id',
                    public.hubuum_identity_reference(reference_family, (embedded #>> '{target,relation_id}')::BIGINT, historical));
            END IF;
        END IF;
    END IF;
    FOR descriptor IN SELECT * FROM (VALUES ('entity_id', 'entity_type'), ('subject_id', 'subject_type')) d(field, kind) LOOP
        IF source_row->>descriptor.field IS NULL THEN CONTINUE; END IF;
        reference_family := CASE source_row->>descriptor.kind
            WHEN 'collection' THEN 'collection' WHEN 'class' THEN 'class' WHEN 'class_schema' THEN 'class'
            WHEN 'object' THEN 'object' WHEN 'object_validation' THEN 'object'
            WHEN 'class_relation' THEN 'class_relation' WHEN 'object_relation' THEN 'object_relation'
            WHEN 'group' THEN 'group' WHEN 'user' THEN 'principal' WHEN 'service_account' THEN 'principal'
            WHEN 'export_template' THEN 'export_template' WHEN 'remote_target' THEN 'remote_target'
            WHEN 'task' THEN 'task' WHEN 'event_sink' THEN 'event_sink' WHEN 'event_subscription' THEN 'event_subscription'
            WHEN 'computed_field_definition' THEN 'computed_definition' WHEN 'query_usage_declaration' THEN 'query_usage_declaration'
            ELSE NULL END;
        IF reference_family IS NULL THEN CONTINUE; END IF;
        reference := public.hubuum_identity_reference(reference_family, (source_row->>descriptor.field)::BIGINT, historical);
        IF NOT historical AND reference #>> '{reference,state}' = 'unresolved' THEN
            SELECT l.relation_name INTO prefix FROM public.hubuum_identity_layout() l WHERE l.family = reference_family AND l.mode = 'history';
            IF prefix IS NOT NULL THEN
                EXECUTE format('SELECT logical_identity #> ''{subject,identity}'' FROM public.%I WHERE id = $1 ORDER BY history_id DESC LIMIT 1', prefix)
                    INTO embedded USING (source_row->>descriptor.field)::BIGINT;
                IF embedded IS NOT NULL THEN reference := jsonb_set(reference, '{reference}', embedded); END IF;
            END IF;
        END IF;
        result := result || jsonb_build_object('/' || descriptor.field, reference);
        IF descriptor.field = 'entity_id' AND reference_family NOT IN ('principal', 'task') THEN
            FOREACH path IN ARRAY ARRAY['before_revision', 'after_revision'] LOOP
                IF source_row->>path IS NOT NULL THEN
                    result := result || jsonb_build_object('/' || path, public.hubuum_identity_version(reference_family,
                        (source_row->>'entity_id')::BIGINT, (source_row->>path)::BIGINT, historical));
                END IF;
            END LOOP;
        END IF;
    END LOOP;
    IF jsonb_typeof(source_row->'event_id') = 'number' THEN
        reference := NULL;
        IF NOT historical THEN
            SELECT public.hubuum_known_identity(e.event_id) INTO reference FROM public.events e WHERE id = (source_row->>'event_id')::BIGINT;
        END IF;
        result := result || jsonb_build_object('/event_id', jsonb_build_object('kind', 'event', 'reference',
            COALESCE(reference, public.hubuum_unresolved_identity((source_row->>'event_id')::BIGINT))));
    END IF;
    IF source_row->>'entity_type' = 'restore' AND source_row #>> '{metadata,restore_job_id}' IS NOT NULL THEN
        reference := NULL;
        IF NOT historical THEN
            SELECT j.logical_identity #> '{references,/requested_by}' INTO reference
                FROM public.restore_jobs j WHERE id = (source_row #>> '{metadata,restore_job_id}')::BIGINT;
        END IF;
        IF reference IS NULL AND source_row #>> '{metadata,initiated_by,principal_id}' IS NOT NULL THEN
            reference := public.hubuum_identity_reference('principal', (source_row #>> '{metadata,initiated_by,principal_id}')::BIGINT, TRUE);
        END IF;
        IF reference IS NOT NULL THEN
            result := result || jsonb_build_object('/metadata/initiated_by/principal_id', reference);
        END IF;
    END IF;
    IF source_row->>'entity_type' IS NOT NULL AND jsonb_typeof(source_row->'metadata') = 'object' THEN
        embedded := source_row->'metadata';
        FOR descriptor IN SELECT * FROM public.hubuum_identity_reference_layout() LOOP
            IF jsonb_typeof(embedded->descriptor.column_name) = 'number' THEN
                result := result || jsonb_build_object('/metadata/' || descriptor.column_name,
                    public.hubuum_identity_reference(descriptor.family, (embedded->>descriptor.column_name)::BIGINT, historical));
            END IF;
        END LOOP;
        IF jsonb_typeof(embedded->'related_collection_ids') = 'array' THEN
            FOR member IN SELECT value, ordinality FROM jsonb_array_elements(embedded->'related_collection_ids') WITH ORDINALITY LOOP
                IF jsonb_typeof(member.value) = 'number' THEN
                    result := result || jsonb_build_object('/metadata/related_collection_ids/' || (member.ordinality - 1)::TEXT,
                        public.hubuum_identity_reference('collection', member.value::BIGINT, historical));
                END IF;
            END LOOP;
        END IF;
        FOREACH path IN ARRAY ARRAY['schema', 'before_schema'] LOOP
            IF jsonb_typeof(embedded->path) = 'object' AND embedded #>> ARRAY[path, 'class_id'] IS NOT NULL THEN
                result := result || jsonb_build_object('/metadata/' || path || '/class_id',
                    public.hubuum_identity_reference('class', (embedded #>> ARRAY[path, 'class_id'])::BIGINT, historical),
                    '/metadata/' || path || '/revision', public.hubuum_identity_version('schema',
                        (embedded #>> ARRAY[path, 'class_id'])::BIGINT, (embedded #>> ARRAY[path, 'revision'])::BIGINT, historical));
            END IF;
        END LOOP;
        FOREACH path IN ARRAY ARRAY['schema_revision', 'before_schema_revision'] LOOP
            IF jsonb_typeof(embedded->path) = 'number' THEN
                result := result || jsonb_build_object('/metadata/' || path, public.hubuum_identity_version('schema',
                    COALESCE(embedded->>'class_id', source_row->>'entity_id')::BIGINT, (embedded->>path)::BIGINT, historical));
            END IF;
        END LOOP;
        IF jsonb_typeof(embedded->'object_revision') = 'number' THEN
            result := result || jsonb_build_object('/metadata/object_revision', public.hubuum_identity_version('object',
                (source_row->>'entity_id')::BIGINT, (embedded->>'object_revision')::BIGINT, historical));
        END IF;
        IF jsonb_typeof(embedded->'dependent_rebuild_task_id') = 'number' THEN
            result := result || jsonb_build_object('/metadata/dependent_rebuild_task_id',
                public.hubuum_identity_reference('task', (embedded->>'dependent_rebuild_task_id')::BIGINT, historical));
        END IF;
    END IF;
    -- Only changed dependencies may be recaptured. In particular, a task's
    -- terminal-status update must not rebind unchanged discovery metadata to
    -- integers that happen to exist after restore. Nested snapshots carry their
    -- own captured evidence when first copied into history.
    original := COALESCE(previous_row, source_row);
    FOR member IN SELECT * FROM jsonb_each(COALESCE(original #> '{logical_identity,references}', '{}')) LOOP
        IF member.key NOT LIKE '/definitions/%'
           AND member.key NOT LIKE '/include/%'
           AND member.key NOT LIKE '/snapshot/%'
           AND member.key NOT LIKE '/discovery_metadata/%'
           AND member.key NOT LIKE '/metadata/%'
           AND member.key NOT IN ('/schema_revision', '/object_revision', '/entity_id', '/subject_id', '/event_id', '/before_revision', '/after_revision') THEN CONTINUE; END IF;
        SELECT array_agg(replace(replace(token, '~1', '/'), '~0', '~') ORDER BY ordinal)
          INTO pointer FROM unnest(string_to_array(substring(member.key FROM 2), '/')) WITH ORDINALITY AS p(token, ordinal);
        IF (source_row #> pointer) IS DISTINCT FROM (original #> pointer) THEN CONTINUE; END IF;
        IF member.value->>'kind' = 'version' THEN
            parent_pointer := pointer[1:cardinality(pointer)-1];
            IF (source_row #> (parent_pointer || ARRAY['id'])) IS DISTINCT FROM (original #> (parent_pointer || ARRAY['id']))
               OR (source_row #> (parent_pointer || ARRAY['class_id'])) IS DISTINCT FROM (original #> (parent_pointer || ARRAY['class_id']))
               OR (source_row #> (parent_pointer || ARRAY['object_id'])) IS DISTINCT FROM (original #> (parent_pointer || ARRAY['object_id'])) THEN CONTINUE; END IF;
        END IF;
        result := result || jsonb_build_object(member.key, member.value);
    END LOOP;
    RETURN result;
END
$function$;

-- Legacy version assignment is also authoritative and retry-safe. The key is
-- a retained version's own identifier, never a reusable resource revision alone.
CREATE TABLE hubuum_control.identity_versions (
    version_identity UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    cohort UUID NOT NULL,
    family TEXT NOT NULL,
    legacy_key JSONB NOT NULL,
    UNIQUE (cohort, family, legacy_key)
);

CREATE FUNCTION hubuum_legacy_version_identity(identity_family TEXT, version_key JSONB)
RETURNS UUID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE source_cohort UUID; result UUID;
BEGIN
    SELECT cohort INTO STRICT source_cohort FROM hubuum_control.identity_backfill WHERE singleton;
    INSERT INTO hubuum_control.identity_versions (cohort, family, legacy_key)
    VALUES (source_cohort, identity_family, version_key)
    ON CONFLICT (cohort, family, legacy_key) DO NOTHING;
    SELECT version_identity INTO STRICT result FROM hubuum_control.identity_versions
    WHERE cohort = source_cohort AND family = identity_family AND legacy_key = version_key;
    RETURN result;
END
$function$;

CREATE FUNCTION hubuum_legacy_identity(relation_name TEXT, source_row JSONB)
RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE layout RECORD; subject JSONB; reference JSONB; version UUID; retained_history JSONB;
BEGIN
    IF source_row->'logical_identity' IS NOT NULL AND source_row->'logical_identity' <> 'null' THEN
        RETURN source_row->'logical_identity';
    END IF;
    SELECT * INTO STRICT layout FROM public.hubuum_identity_layout() l WHERE l.relation_name = $1;
    IF layout.mode IN ('resource', 'history', 'principal', 'task') THEN
        reference := public.hubuum_known_identity(
            public.hubuum_legacy_resource_identity(layout.family, source_row));
        IF layout.mode IN ('principal', 'task') THEN
            subject := jsonb_build_object('kind', layout.mode, 'identity', reference);
        ELSE
            -- The live projection and its open historical version share the
            -- version UUID. Closed versions use their own history identifier.
            IF layout.mode = 'resource' AND EXISTS (
                SELECT 1 FROM public.hubuum_identity_layout() h
                WHERE h.family = layout.family AND h.mode = 'history'
            ) THEN
                EXECUTE format('SELECT to_jsonb(h) FROM public.%I h WHERE id = $1
                    AND created_at = $2::timestamp AND valid_to IS NULL ORDER BY history_id DESC LIMIT 1',
                    layout.relation_name || '_history') INTO retained_history
                    USING (source_row->>'id')::INTEGER, source_row->>'created_at';
            END IF;
            IF retained_history IS NOT NULL THEN
                version := (public.hubuum_legacy_identity(layout.relation_name || '_history', retained_history)
                    #>> '{subject,version}')::UUID;
            ELSE
                version := public.hubuum_legacy_version_identity(layout.relation_name,
                    jsonb_build_array(reference, COALESCE(source_row->'history_id', source_row->'revision')));
            END IF;
            subject := jsonb_build_object('kind', 'resource', 'identity', reference, 'version', version);
        END IF;
    ELSIF layout.mode = 'principal_extension' THEN
        reference := public.hubuum_identity_reference('principal', (source_row->>'id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'principal', 'identity', reference->'reference');
    ELSIF layout.mode IN ('definition_history', 'schema_revision', 'schema_history') THEN
        subject := jsonb_build_object('kind', 'resource',
            'identity', public.hubuum_unresolved_identity((source_row->>'class_id')::BIGINT),
            'version', public.hubuum_legacy_version_identity(layout.relation_name,
                jsonb_build_array(source_row->'class_id', source_row->'revision',
                    source_row->'history_id', source_row->'id')));
    ELSIF layout.family = 'event' THEN
        subject := jsonb_build_object('kind', 'event', 'identity', source_row->'event_id');
    END IF;
    RETURN jsonb_build_object('subject', subject, 'references',
        public.hubuum_capture_identity_references(source_row, NULL, TRUE));
END
$function$;

CREATE FUNCTION hubuum_manage_logical_identity()
RETURNS TRIGGER LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE
    layout RECORD;
    source_row JSONB := to_jsonb(NEW);
    previous_row JSONB := CASE WHEN TG_OP = 'UPDATE' THEN to_jsonb(OLD) ELSE NULL END;
    evidence JSONB;
    subject JSONB;
    class_reference JSONB;
    trusted_restore BOOLEAN := current_setting('hubuum.restore_identities', TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user, current_user, 'MEMBER');
BEGIN
    IF trusted_restore THEN
        IF NEW.logical_identity IS NULL THEN
            RAISE EXCEPTION 'Restore requires upgraded logical identity evidence' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO STRICT layout FROM public.hubuum_identity_layout() WHERE relation_name = TG_TABLE_NAME;
    IF TG_OP = 'INSERT' AND NEW.logical_identity IS NOT NULL
        AND layout.mode NOT IN ('history', 'schema_history') THEN
        IF TG_TABLE_NAME = 'restore_success_receipts' AND pg_has_role(session_user, current_user, 'MEMBER') THEN
            -- The executor copies the pre-replacement requester evidence from
            -- its retained stage. It must not resolve that integer after restore.
            RETURN NEW;
        END IF;
        RAISE EXCEPTION 'New records cannot supply logical identity evidence' USING ERRCODE = '23514';
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.logical_identity IS DISTINCT FROM OLD.logical_identity THEN
            RAISE EXCEPTION 'Logical identity evidence cannot be supplied by an update' USING ERRCODE = '23514';
        END IF;
        evidence := COALESCE(OLD.logical_identity, public.hubuum_legacy_identity(TG_TABLE_NAME, previous_row));
        previous_row := jsonb_set(previous_row, '{logical_identity}', evidence);
        subject := evidence->'subject';
        IF layout.mode = 'resource'
            AND (source_row - 'logical_identity') IS DISTINCT FROM (previous_row - 'logical_identity') THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode IN ('resource', 'principal', 'task') THEN
        IF NEW.logical_identity IS NOT NULL THEN
            RAISE EXCEPTION 'New resources must mint a fresh logical identity' USING ERRCODE = '23514';
        END IF;
        subject := jsonb_build_object('kind', CASE WHEN layout.mode = 'resource' THEN 'resource' ELSE layout.mode END,
            'identity', public.hubuum_known_identity(gen_random_uuid()));
        IF layout.mode = 'resource' THEN
            subject := subject || jsonb_build_object('version', gen_random_uuid());
        END IF;
    ELSIF layout.mode = 'history' THEN
        subject := NEW.logical_identity->'subject';
        IF subject IS NULL THEN
            -- Deletion can race a bounded backfill before its live row is visited.
            subject := public.hubuum_legacy_identity(TG_TABLE_NAME, source_row)->'subject';
        END IF;
        IF NEW.op = 'D' THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode = 'principal_extension' THEN
        class_reference := public.hubuum_identity_reference('principal', (source_row->>'id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'principal', 'identity', class_reference->'reference');
    ELSIF layout.mode IN ('definition_history', 'schema_revision', 'schema_history') THEN
        class_reference := public.hubuum_identity_reference('class', (source_row->>'class_id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'resource', 'identity',
            COALESCE(source_row #> '{snapshot,logical_identity,subject,identity}', class_reference->'reference'),
            'version', gen_random_uuid());
    ELSIF layout.family = 'event' THEN
        subject := jsonb_build_object('kind', 'event', 'identity', source_row->'event_id');
    END IF;
    -- Closure changes neither the captured references nor the historical UUID.
    IF TG_OP = 'UPDATE' AND layout.mode IN ('history', 'definition_history', 'schema_history') THEN
        NEW.logical_identity := evidence;
    ELSE
        NEW.logical_identity := jsonb_build_object('subject', subject, 'references',
            public.hubuum_capture_identity_references(source_row, previous_row, FALSE));
    END IF;
    RETURN NEW;
END
$function$;

DO $triggers$
DECLARE layout RECORD; trigger_name TEXT;
BEGIN
    FOR layout IN SELECT * FROM public.hubuum_identity_layout() LOOP
        -- Schema history is emitted by a BEFORE trigger, so assign its source
        -- UUID first. Resource revisions are managed before the other triggers.
        trigger_name := CASE WHEN layout.mode = 'schema_revision' THEN 'a_logical_identity' ELSE 'zz_logical_identity' END;
        EXECUTE format('CREATE TRIGGER %I BEFORE INSERT OR UPDATE ON public.%I
            FOR EACH ROW EXECUTE FUNCTION public.hubuum_manage_logical_identity()', trigger_name, layout.relation_name);
        -- Repeated batches must not rescan an ever-growing assigned prefix.
        EXECUTE format('CREATE INDEX %I ON public.%I ((1)) WHERE logical_identity IS NULL',
            layout.relation_name || '_identity_backfill_pending', layout.relation_name); -- hubuum-compat: bounded-transactional-index
        IF layout.mode IN ('resource', 'principal', 'task') THEN
            EXECUTE format('CREATE UNIQUE INDEX %I ON public.%I ((logical_identity #>> ''{subject,identity,identity}''))',
                layout.relation_name || '_logical_identity_unique', layout.relation_name); -- hubuum-compat: bounded-transactional-index
        END IF;
        IF layout.mode = 'history' THEN
            EXECUTE format('CREATE INDEX %I ON public.%I
                ((logical_identity #>> ''{subject,identity,identity}''), valid_from DESC, history_id DESC)',
                layout.relation_name || '_identity_temporal_lookup', layout.relation_name); -- hubuum-compat: bounded-transactional-index
        END IF;
        IF layout.mode IN ('history', 'definition_history', 'schema_revision', 'schema_history') THEN
            EXECUTE format('CREATE UNIQUE INDEX %I ON public.%I ((logical_identity #>> ''{subject,version}''))',
                layout.relation_name || '_version_identity_unique', layout.relation_name); -- hubuum-compat: bounded-transactional-index
        END IF;
    END LOOP;
END
$triggers$;

-- Each call is one bounded transaction. SKIP LOCKED lets concurrent migrators
-- cooperate; unique mapping keys arbitrate identity assignment across tables.
-- Identity-only updates cannot change topology. Avoid running the legacy
-- graph rebuild and endpoint validator inside catalog-only backfill functions.
CREATE OR REPLACE TRIGGER refresh_class_reachability_cache
AFTER INSERT OR UPDATE OF from_hubuum_class_id,to_hubuum_class_id ON public.hubuumclass_relation
FOR EACH STATEMENT EXECUTE FUNCTION public.refresh_class_reachability_cache();
CREATE OR REPLACE TRIGGER check_object_relation
BEFORE INSERT OR UPDATE OF from_hubuum_object_id,to_hubuum_object_id,class_relation_id ON public.hubuumobject_relation
FOR EACH ROW EXECUTE FUNCTION public.validate_object_relation();

-- Retained task summaries also depend only on their source fields.
CREATE OR REPLACE TRIGGER retain_export_discovery
AFTER INSERT OR UPDATE OF task_id,output_expires_at,warning_count,truncated ON public.export_task_outputs
FOR EACH ROW EXECUTE FUNCTION public.retain_task_output_discovery();
CREATE OR REPLACE TRIGGER retain_backup_discovery
AFTER INSERT OR UPDATE OF task_id,output_expires_at ON public.backup_task_outputs
FOR EACH ROW EXECUTE FUNCTION public.retain_task_output_discovery();
CREATE OR REPLACE TRIGGER retain_schema_profile_output
AFTER INSERT OR UPDATE OF task_id,output_expires_at ON public.schema_profile_outputs
FOR EACH ROW EXECUTE FUNCTION public.retain_schema_profile_output();
CREATE OR REPLACE TRIGGER retain_task_terminal_discovery
BEFORE INSERT OR UPDATE OF kind,status,discovery_metadata,failed_items ON public.tasks
FOR EACH ROW EXECUTE FUNCTION public.retain_task_terminal_discovery();

-- Identity initialization must not change the recorded modification time.
CREATE OR REPLACE FUNCTION public.update_modified_column() RETURNS TRIGGER
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
BEGIN
    IF current_setting('hubuum.restore_identities', TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user, (SELECT relowner FROM pg_class WHERE oid=TG_RELID), 'MEMBER') THEN
        RETURN NEW;
    END IF;
    IF current_setting('hubuum.preserve_imported_timestamps', TRUE) IS DISTINCT FROM 'on' THEN
        NEW.updated_at := now();
    END IF;
    RETURN NEW;
END
$function$;

CREATE OR REPLACE FUNCTION public.update_task_modified_column() RETURNS TRIGGER
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
BEGIN
    IF current_setting('hubuum.restore_identities', TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user, (SELECT relowner FROM pg_class WHERE oid=TG_RELID), 'MEMBER') THEN
        RETURN NEW;
    END IF;
    IF NEW.acknowledged_at IS DISTINCT FROM OLD.acknowledged_at THEN
        NEW.updated_at := OLD.updated_at;
    ELSE
        NEW.updated_at := clock_timestamp() AT TIME ZONE 'UTC';
    END IF;
    RETURN NEW;
END
$function$;

CREATE FUNCTION hubuum_backfill_logical_identities(batch_size INTEGER)
RETURNS INTEGER LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE layout RECORD; candidate RECORD; changed INTEGER := 0;
    previous_history TEXT := current_setting('hubuum.restore_history', TRUE);
    previous_revisions TEXT := current_setting('hubuum.restore_revisions', TRUE);
    previous_events TEXT := current_setting('hubuum.restore_events', TRUE);
    previous_identities TEXT := current_setting('hubuum.restore_identities', TRUE);
    previous_seqscan TEXT := current_setting('enable_seqscan');
    previous_timestamps TEXT := current_setting('hubuum.preserve_imported_timestamps', TRUE);
BEGIN
    IF NOT pg_has_role(session_user, current_user, 'MEMBER') THEN
        RAISE EXCEPTION 'Logical identity backfill requires schema-owner authority' USING ERRCODE = '42501';
    END IF;
    IF batch_size NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'Identity backfill batch size must be between 1 and 1000';
    END IF;
    IF (SELECT completed FROM hubuum_control.identity_backfill WHERE singleton) THEN RETURN 0; END IF;
    PERFORM set_config('hubuum.restore_history', 'on', TRUE),
        set_config('hubuum.restore_revisions', 'on', TRUE), set_config('hubuum.restore_events', 'on', TRUE),
        set_config('hubuum.restore_identities', 'on', TRUE),
        set_config('hubuum.preserve_imported_timestamps', 'on', TRUE);
    -- Statistics describe the pre-upgrade population until autovacuum catches
    -- up. Prefer the pending-row index even before its shrinking size is known.
    PERFORM set_config('enable_seqscan', 'off', TRUE);
    FOR layout IN SELECT * FROM public.hubuum_identity_layout() LOOP
        FOR candidate IN EXECUTE format('SELECT ctid, to_jsonb(t) AS source FROM public.%I t
            WHERE logical_identity IS NULL LIMIT $1 FOR UPDATE SKIP LOCKED', layout.relation_name)
            USING batch_size - changed LOOP
            EXECUTE format('UPDATE public.%I SET logical_identity = $1 WHERE ctid = $2', layout.relation_name)
                USING public.hubuum_legacy_identity(layout.relation_name, candidate.source), candidate.ctid;
            changed := changed + 1;
        END LOOP;
        EXIT WHEN changed = batch_size;
    END LOOP;
    PERFORM set_config('hubuum.restore_history', COALESCE(previous_history, ''), TRUE),
        set_config('hubuum.restore_revisions', COALESCE(previous_revisions, ''), TRUE),
        set_config('hubuum.restore_events', COALESCE(previous_events, ''), TRUE),
        set_config('hubuum.restore_identities', COALESCE(previous_identities, ''), TRUE),
        set_config('enable_seqscan', previous_seqscan, TRUE),
        set_config('hubuum.preserve_imported_timestamps', COALESCE(previous_timestamps, ''), TRUE);
    RETURN changed;
END
$function$;

CREATE FUNCTION hubuum_validate_logical_identities()
RETURNS VOID LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE layout RECORD; missing BOOLEAN; owners_query TEXT := ''; owner_column TEXT;
BEGIN
    IF NOT pg_has_role(session_user, current_user, 'MEMBER') THEN
        RAISE EXCEPTION 'Identity validation requires schema-owner authority' USING ERRCODE = '42501';
    END IF;
    IF (SELECT completed FROM hubuum_control.identity_backfill WHERE singleton) THEN RETURN; END IF;
    FOR layout IN SELECT * FROM public.hubuum_identity_layout() LOOP
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM public.%I WHERE logical_identity IS NULL)', layout.relation_name)
            INTO missing;
        IF missing THEN
            RAISE EXCEPTION 'Logical identity backfill is incomplete for %; retry the upgrade', layout.relation_name;
        END IF;
        -- Scan without accumulating row payloads. Every defined dependency must
        -- be represented by a typed known or explicitly unresolved reference.
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM public.%I t WHERE
            jsonb_typeof(logical_identity->''references'') IS DISTINCT FROM ''object''
            OR EXISTS (
                SELECT 1 FROM jsonb_each(public.hubuum_capture_identity_references(to_jsonb(t), NULL, TRUE)) expected
                WHERE (logical_identity #>> ARRAY[''references'', expected.key, ''kind'']) IS DISTINCT FROM (expected.value->>''kind'')
                   OR (logical_identity #>> ARRAY[''references'', expected.key, ''family'']) IS DISTINCT FROM (expected.value->>''family'')
            ) OR EXISTS (
                SELECT 1 FROM jsonb_each(logical_identity->''references'') actual
                WHERE actual.value->>''kind'' NOT IN (''resource'', ''principal'', ''task'', ''version'', ''event'')
                   OR actual.value #>> ''{reference,state}'' NOT IN (''known'', ''unresolved'')
                   OR CASE actual.value #>> ''{reference,state}''
                      WHEN ''known'' THEN NOT COALESCE(pg_input_is_valid(actual.value #>> ''{reference,identity}'', ''uuid''), FALSE)
                      WHEN ''unresolved'' THEN NOT COALESCE(
                          pg_input_is_valid(actual.value #>> ''{reference,legacy,cohort}'', ''uuid'')
                          AND (actual.value #>> ''{reference,legacy,legacy_id}'')::BIGINT > 0, FALSE)
                      ELSE TRUE END
            ))', layout.relation_name) INTO missing;
        IF missing THEN
            RAISE EXCEPTION 'Logical identity reference coverage is invalid for %', layout.relation_name;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = format('public.%I', layout.relation_name)::regclass
            AND tgname = CASE WHEN layout.mode = 'schema_revision' THEN 'a_logical_identity' ELSE 'zz_logical_identity' END
            AND tgenabled = 'O') THEN
            RAISE EXCEPTION 'Logical identity immutability trigger is unavailable for %', layout.relation_name;
        END IF;
        IF layout.mode <> 'association' THEN
            owner_column := CASE WHEN layout.mode IN ('schema_revision', 'schema_history', 'definition_history')
                THEN 'class_id' ELSE 'id' END;
            IF owners_query <> '' THEN owners_query := owners_query || ' UNION ALL '; END IF;
            owners_query := owners_query || format(
                'SELECT %L::TEXT AS family, %I::BIGINT AS owner_id, %L::TEXT AS mode,
                    logical_identity #>> ''{subject,identity,identity}'' AS identity,
                    logical_identity #>> ''{subject,version}'' AS version,
                    CASE WHEN %L = ''history'' THEN to_jsonb(t)->>''valid_to'' IS NULL ELSE FALSE END AS open_history
                 FROM public.%I t', layout.family, owner_column, layout.mode, layout.mode, layout.relation_name);
        END IF;
    END LOOP;
    -- Per-table unique indexes cannot detect a UUID shared between unrelated
    -- families or between a live row and a different historical owner. Keep
    -- aggregation in PostgreSQL, where it can spill within work_mem bounds.
    EXECUTE 'WITH owners AS (' || owners_query || ')
        SELECT EXISTS (SELECT 1 FROM owners WHERE identity IS NOT NULL GROUP BY identity
            HAVING count(DISTINCT (family, owner_id)) > 1)
        OR EXISTS (SELECT 1 FROM owners WHERE version IS NOT NULL GROUP BY version
            HAVING count(*) > 1 AND NOT (count(*) = 2
                AND count(*) FILTER (WHERE mode = ''resource'') = 1
                AND count(*) FILTER (WHERE mode = ''history'' AND open_history) = 1
                AND count(DISTINCT (family, owner_id, identity)) = 1))' INTO missing;
    IF missing THEN
        RAISE EXCEPTION 'Logical resource or version identity is shared by different owners';
    END IF;
    FOR layout IN SELECT * FROM public.hubuum_identity_layout() WHERE mode = 'history' LOOP
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM public.%I h JOIN public.%I r ON r.id = h.id
            WHERE h.valid_to IS NULL AND h.op <> ''D'' AND (h.logical_identity->''subject'') IS DISTINCT FROM (r.logical_identity->''subject''))',
            layout.relation_name, left(layout.relation_name, -8)) INTO missing;
        IF missing THEN
            RAISE EXCEPTION 'Live and open historical identities disagree for %', layout.relation_name;
        END IF;
    END LOOP;
    UPDATE hubuum_control.identity_backfill SET completed = TRUE WHERE singleton;
END
$function$;

REVOKE ALL ON FUNCTION hubuum_legacy_resource_identity(TEXT, JSONB),
    hubuum_legacy_version_identity(TEXT, JSONB), hubuum_legacy_identity(TEXT, JSONB),
    hubuum_identity_reference(TEXT, BIGINT, BOOLEAN),
    hubuum_identity_version(TEXT, BIGINT, BIGINT, BOOLEAN),
    hubuum_capture_identity_references(JSONB, JSONB, BOOLEAN),
    hubuum_manage_logical_identity(), hubuum_backfill_logical_identities(INTEGER),
    hubuum_validate_logical_identities(),
    hubuum_unresolved_identity(BIGINT, BIGINT) FROM PUBLIC;
-- End logical_identities

-- Begin artifact_staging
-- Independent artifact staging. No foreign keys into replaceable application
-- data: cleanup obligations must survive task purge and logical restore.

CREATE TABLE artifact_destinations (
    id UUID PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    name TEXT NOT NULL UNIQUE CHECK (name ~ '^[A-Za-z0-9_.-]{1,128}$')
);

CREATE TABLE artifact_attempts (
    artifact_id UUID PRIMARY KEY CHECK (artifact_id <> '00000000-0000-0000-0000-000000000000'),
    attempt_id UUID NOT NULL UNIQUE CHECK (attempt_id <> '00000000-0000-0000-0000-000000000000'),
    destination_id UUID NOT NULL REFERENCES artifact_destinations(id) ON DELETE RESTRICT,
    object_version UUID NOT NULL UNIQUE CHECK (object_version <> '00000000-0000-0000-0000-000000000000'),
    state TEXT NOT NULL DEFAULT 'staging' CHECK (state IN ('staging', 'sealed', 'published', 'deleting', 'discarded')),
    block_bytes INT NOT NULL CHECK (block_bytes BETWEEN 1 AND 1048576),
    max_bytes BIGINT NOT NULL CHECK (max_bytes BETWEEN 0 AND 1073741824),
    max_blocks INT NOT NULL CHECK (max_blocks BETWEEN 0 AND 1024),
    max_manifest_bytes INT NOT NULL CHECK (max_manifest_bytes BETWEEN 117 AND 262144),
    byte_size BIGINT NOT NULL DEFAULT 0 CHECK (byte_size BETWEEN 0 AND max_bytes),
    block_count INT NOT NULL DEFAULT 0 CHECK (block_count BETWEEN 0 AND max_blocks),
    manifest BYTEA CHECK (octet_length(manifest) BETWEEN 117 AND max_manifest_bytes),
    manifest_sha256 BYTEA CHECK (octet_length(manifest_sha256) = 32),
    expires_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp() + INTERVAL '1 hour'),
    CHECK (max_bytes <= block_bytes::bigint * max_blocks),
    CHECK (state NOT IN ('sealed', 'published') OR manifest IS NOT NULL),
    CHECK (state <> 'published' OR manifest_sha256 IS NOT NULL)
);
-- This table is empty until this transaction commits; the build is bounded.
CREATE INDEX artifact_attempts_cleanup ON artifact_attempts(expires_at, artifact_id)
    WHERE state IN ('staging', 'sealed', 'deleting'); -- hubuum-compat: bounded-transactional-index

CREATE TABLE artifact_chunks (
    artifact_id UUID NOT NULL REFERENCES artifact_attempts(artifact_id) ON DELETE CASCADE,
    ordinal INT NOT NULL CHECK (ordinal BETWEEN 0 AND 1023),
    content BYTEA NOT NULL CHECK (octet_length(content) BETWEEN 1 AND 1048576),
    PRIMARY KEY (artifact_id, ordinal)
);

CREATE FUNCTION hubuum_guard_artifact_destination() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Artifact destination identities and names are immutable';
END;
$$;
CREATE TRIGGER artifact_destination_immutable BEFORE UPDATE ON artifact_destinations
    FOR EACH ROW EXECUTE FUNCTION hubuum_guard_artifact_destination();

CREATE FUNCTION hubuum_guard_artifact_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'staging' OR NEW.byte_size <> 0 OR NEW.block_count <> 0
            OR NEW.manifest IS NOT NULL OR NEW.manifest_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'An artifact must begin as empty staging';
        END IF;
        RETURN NEW;
    ELSIF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Artifact attempt tombstones preserve cancellation fences';
    END IF;
    IF ROW(NEW.artifact_id, NEW.attempt_id, NEW.destination_id, NEW.object_version,
           NEW.block_bytes, NEW.max_bytes, NEW.max_blocks, NEW.max_manifest_bytes, NEW.expires_at)
       IS DISTINCT FROM
       ROW(OLD.artifact_id, OLD.attempt_id, OLD.destination_id, OLD.object_version,
           OLD.block_bytes, OLD.max_bytes, OLD.max_blocks, OLD.max_manifest_bytes, OLD.expires_at) THEN
        RAISE EXCEPTION 'Artifact identity and limits are immutable';
    END IF;
    IF NOT (NEW.state = OLD.state
        OR (OLD.state = 'staging' AND NEW.state IN ('sealed', 'deleting'))
        OR (OLD.state = 'sealed' AND NEW.state IN ('published', 'deleting'))
        OR (OLD.state = 'deleting' AND NEW.state = 'discarded')) THEN
        RAISE EXCEPTION 'Invalid artifact lifecycle transition';
    END IF;
    IF OLD.state <> 'staging' AND ROW(NEW.byte_size, NEW.block_count) IS DISTINCT FROM ROW(OLD.byte_size, OLD.block_count) THEN
        RAISE EXCEPTION 'Sealed artifact accounting is immutable';
    END IF;
    IF NEW.manifest IS DISTINCT FROM OLD.manifest AND NOT (
        (OLD.state = 'staging' AND NEW.state = 'sealed')
        OR (OLD.state = 'deleting' AND NEW.state = 'discarded' AND NEW.manifest IS NULL)) THEN
        RAISE EXCEPTION 'Sealed artifact manifest is immutable';
    END IF;
    IF NEW.manifest_sha256 IS DISTINCT FROM OLD.manifest_sha256 AND NOT (OLD.state = 'sealed' AND NEW.state = 'published') THEN
        RAISE EXCEPTION 'Published artifact verification is immutable';
    END IF;
    IF NEW.state IN ('sealed', 'published') AND NEW.state <> OLD.state AND OLD.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'Artifact staging expired';
    END IF;
    IF NEW.state = 'discarded' AND (NEW.manifest IS NOT NULL OR EXISTS (
        SELECT 1 FROM artifact_chunks WHERE artifact_id = NEW.artifact_id)) THEN
        RAISE EXCEPTION 'Discarded artifacts cannot retain physical bytes';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER artifact_attempt_guard BEFORE INSERT OR UPDATE OR DELETE ON artifact_attempts
    FOR EACH ROW EXECUTE FUNCTION hubuum_guard_artifact_attempt();

CREATE FUNCTION hubuum_guard_artifact_chunk() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    attempt artifact_attempts%ROWTYPE;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        RAISE EXCEPTION 'Artifact chunks are immutable';
    ELSIF TG_OP = 'DELETE' THEN
        SELECT * INTO STRICT attempt FROM artifact_attempts WHERE artifact_id = OLD.artifact_id FOR UPDATE;
        IF attempt.state <> 'deleting' THEN
            RAISE EXCEPTION 'Artifact cleanup must fence publication first';
        END IF;
        RETURN OLD;
    END IF;
    SELECT * INTO STRICT attempt FROM artifact_attempts WHERE artifact_id = NEW.artifact_id FOR UPDATE;
    IF attempt.state <> 'staging' OR attempt.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'Artifact attempt is not writable';
    END IF;
    IF NEW.ordinal <> attempt.block_count OR octet_length(NEW.content) > attempt.block_bytes
        OR 117 + (NEW.ordinal + 1) * 36 > attempt.max_manifest_bytes
        OR EXISTS (SELECT 1 FROM artifact_chunks WHERE artifact_id = NEW.artifact_id
                   AND ordinal = NEW.ordinal - 1 AND octet_length(content) <> attempt.block_bytes) THEN
        RAISE EXCEPTION 'Artifact block position, length or manifest budget is invalid';
    END IF;
    UPDATE artifact_attempts SET byte_size = byte_size + octet_length(NEW.content), block_count = block_count + 1
        WHERE artifact_id = NEW.artifact_id;
    RETURN NEW;
END;
$$;
CREATE TRIGGER artifact_chunk_guard BEFORE INSERT OR UPDATE OR DELETE ON artifact_chunks
    FOR EACH ROW EXECUTE FUNCTION hubuum_guard_artifact_chunk();
-- End artifact_staging

-- Begin task_capacity
-- The control schema is deliberately absent from logical backup/replay. No
-- control row has a cascading foreign key into replaceable application data.

CREATE TABLE hubuum_control.task_policy (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    revision BIGINT NOT NULL CHECK (revision > 0),
    initialized BOOLEAN NOT NULL DEFAULT FALSE,
    generation BIGINT NOT NULL DEFAULT 0 CHECK (generation >= 0),
    policy JSONB NOT NULL
);

INSERT INTO hubuum_control.task_policy (revision, policy)
SELECT 1, jsonb_build_object(
    'deployment', jsonb_build_object('outstanding', 10000, 'executing', 64, 'resident_bytes', 4294967296::BIGINT),
    'principal', jsonb_build_object('outstanding', 500, 'executing', 16, 'resident_bytes', 1073741824::BIGINT),
    'collection', jsonb_build_object('outstanding', 1000, 'executing', 32, 'resident_bytes', 2147483648::BIGINT),
    'internal', jsonb_build_object('outstanding', 10000, 'executing', 64, 'resident_bytes', 1073741824::BIGINT),
    'kinds', (SELECT jsonb_agg(jsonb_build_object(
        'kind', kind,
        'capacity', jsonb_build_object('outstanding', 5000, 'executing', 64, 'resident_bytes', 4294967296::BIGINT),
        'principal_outstanding', CASE kind WHEN 'backup' THEN 1 WHEN 'schema_profiling' THEN 2 ELSE 100 END
    ) ORDER BY ordinal) FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) WITH ORDINALITY AS kinds(kind, ordinal)),
    'cumulative_input_bytes_per_task', 1099511627776::BIGINT
);

CREATE TABLE hubuum_control.task_accounting (
    task_identity UUID PRIMARY KEY,
    -- Only a current-generation lookup aid. Ownership is always the UUID.
    task_id INTEGER UNIQUE,
    principal_identity UUID,
    collection_identities UUID[] NOT NULL DEFAULT '{}',
    kind TEXT NOT NULL CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling')),
    internal BOOLEAN NOT NULL,
    identity_resolved BOOLEAN NOT NULL DEFAULT TRUE,
    outstanding BOOLEAN NOT NULL,
    lease_token UUID,
    generation BIGINT NOT NULL CHECK (generation >= 0),
    resident_input_bytes BIGINT NOT NULL DEFAULT 0 CHECK (resident_input_bytes >= 0),
    resident_output_bytes BIGINT NOT NULL DEFAULT 0 CHECK (resident_output_bytes >= 0),
    cumulative_input_bytes BIGINT NOT NULL DEFAULT 0 CHECK (cumulative_input_bytes >= 0),
    cumulative_output_bytes BIGINT NOT NULL DEFAULT 0 CHECK (cumulative_output_bytes >= 0),
    cumulative_items BIGINT NOT NULL DEFAULT 0 CHECK (cumulative_items >= 0),
    processed_items INTEGER NOT NULL DEFAULT 0 CHECK (processed_items >= 0)
);
-- These indexes are built on the newly created, empty control table. Bounded
-- backfill runs after the migration, outside this DDL transaction.
CREATE INDEX task_accounting_principal ON hubuum_control.task_accounting (principal_identity) WHERE task_id IS NOT NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX task_accounting_kind ON hubuum_control.task_accounting (internal, kind) WHERE task_id IS NOT NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX task_accounting_collections ON hubuum_control.task_accounting USING GIN (collection_identities) WHERE task_id IS NOT NULL; -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION hubuum_validate_task_policy(candidate JSONB) RETURNS VOID
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
DECLARE scope JSONB; member JSONB; key TEXT; kinds TEXT[];
BEGIN
    IF jsonb_typeof(candidate) IS DISTINCT FROM 'object'
       OR (SELECT count(*) FROM jsonb_object_keys(candidate)) <> 6 THEN
        RAISE EXCEPTION 'Invalid task policy shape';
    END IF;
    FOR scope IN
        SELECT candidate->name FROM unnest(ARRAY['deployment','principal','collection','internal']) AS names(name)
        UNION ALL SELECT value->'capacity' FROM jsonb_array_elements(candidate->'kinds')
    LOOP
        IF jsonb_typeof(scope) IS DISTINCT FROM 'object'
           OR (SELECT count(*) FROM jsonb_object_keys(scope)) <> 3 THEN
            RAISE EXCEPTION 'Invalid task policy scope';
        END IF;
        FOREACH key IN ARRAY ARRAY['outstanding','executing','resident_bytes'] LOOP
            IF jsonb_typeof(scope->key) IS DISTINCT FROM 'number'
               OR (scope->>key) !~ '^[1-9][0-9]*$' OR (scope->>key)::NUMERIC > 9223372036854775807 THEN
                RAISE EXCEPTION 'Invalid task policy capacity';
            END IF;
        END LOOP;
    END LOOP;
    IF jsonb_array_length(candidate->'kinds') IS DISTINCT FROM 7 THEN
        RAISE EXCEPTION 'Task policy must contain every task kind';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(candidate->'kinds');
    IF kinds IS DISTINCT FROM ARRAY['backup','export','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
        RAISE EXCEPTION 'Task policy must contain every task kind exactly once';
    END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(candidate->'kinds') LOOP
        IF (SELECT count(*) FROM jsonb_object_keys(member)) <> 3
           OR jsonb_typeof(member->'principal_outstanding') IS DISTINCT FROM 'number'
           OR (member->>'principal_outstanding') !~ '^[1-9][0-9]*$'
           OR (member->>'principal_outstanding')::NUMERIC > 9223372036854775807 THEN
            RAISE EXCEPTION 'Invalid per-principal kind capacity';
        END IF;
    END LOOP;
    IF jsonb_typeof(candidate->'cumulative_input_bytes_per_task') IS DISTINCT FROM 'number'
       OR (candidate->>'cumulative_input_bytes_per_task') !~ '^[1-9][0-9]*$'
       OR (candidate->>'cumulative_input_bytes_per_task')::NUMERIC > 9223372036854775807 THEN
        RAISE EXCEPTION 'Invalid cumulative task byte capacity';
    END IF;
END
$function$;

CREATE FUNCTION hubuum_task_policy_read() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    SELECT jsonb_build_object('revision', revision, 'policy', policy)
    FROM hubuum_control.task_policy WHERE singleton
$function$;

CREATE FUNCTION hubuum_task_policy_initialize(candidate JSONB) RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
BEGIN
    PERFORM public.hubuum_validate_task_policy(candidate);
    PERFORM 1 FROM hubuum_control.task_policy WHERE singleton FOR UPDATE;
    IF EXISTS (SELECT 1 FROM public.tasks t WHERE NOT EXISTS (
        SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::UUID
            AND a.task_id=t.id
    )) THEN RAISE EXCEPTION 'task_capacity_reconciliation_required'; END IF;
    UPDATE hubuum_control.task_policy SET policy=candidate, initialized=TRUE WHERE singleton AND NOT initialized;
    RETURN public.hubuum_task_policy_read();
END
$function$;

CREATE FUNCTION hubuum_task_policy_replace(expected BIGINT, candidate JSONB) RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
BEGIN
    PERFORM public.hubuum_validate_task_policy(candidate);
    UPDATE hubuum_control.task_policy SET policy=candidate, initialized=TRUE, revision=revision+1
    WHERE singleton AND revision=expected;
    IF NOT FOUND THEN RETURN NULL; END IF;
    RETURN public.hubuum_task_policy_read();
END
$function$;

-- One short coordination lock orders policy changes and capacity acquisition.
-- Releases only lock their accounting row: cascading deletion must not retain
-- this lock while waiting for unrelated graph locks. Until a release commits,
-- admission conservatively sees its old occupancy. Claim selection takes the
-- coordination lock before FOR UPDATE SKIP LOCKED and never waits on a task row.
CREATE FUNCTION hubuum_task_capacity_lock() RETURNS VOID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
BEGIN
    PERFORM 1 FROM hubuum_control.task_policy WHERE singleton FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'task_capacity_reconciliation_required'; END IF;
END
$function$;

CREATE FUNCTION hubuum_task_scope_rejection(limits JSONB, active BIGINT, occupied BIGINT, bytes NUMERIC,
    next_active BIGINT, next_occupied BIGINT, next_bytes BIGINT, reason TEXT,
    check_outstanding BOOLEAN, check_execution BOOLEAN, check_resident BOOLEAN) RETURNS TEXT
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $function$
    SELECT CASE
        WHEN check_outstanding AND active + next_active > (limits->>'outstanding')::BIGINT THEN reason
        WHEN check_execution AND occupied + next_occupied > (limits->>'executing')::BIGINT THEN reason
        WHEN check_resident AND bytes + next_bytes > (limits->>'resident_bytes')::BIGINT THEN 'task_capacity_resident_bytes'
        ELSE NULL END
$function$;

CREATE FUNCTION hubuum_task_capacity_rejection(candidate hubuum_control.task_accounting,
    check_outstanding BOOLEAN, check_execution BOOLEAN, check_resident BOOLEAN) RETURNS TEXT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE policy JSONB; limits JSONB; scope RECORD; member UUID; rejection TEXT;
    next_active BIGINT := CASE WHEN candidate.outstanding THEN 1 ELSE 0 END;
    next_occupied BIGINT := CASE WHEN candidate.lease_token IS NOT NULL THEN 1 ELSE 0 END;
    next_bytes BIGINT := candidate.resident_input_bytes + candidate.resident_output_bytes;
BEGIN
    SELECT p.policy INTO STRICT policy FROM hubuum_control.task_policy p WHERE singleton;
    IF candidate.internal THEN
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
        FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND internal;
        RETURN public.hubuum_task_scope_rejection(policy->'internal',scope.active,scope.occupied,scope.bytes,
            next_active,next_occupied,next_bytes,'task_capacity_internal',check_outstanding,check_execution,check_resident);
    END IF;
    IF check_outstanding AND EXISTS(SELECT 1 FROM hubuum_control.task_accounting WHERE outstanding AND NOT identity_resolved AND NOT internal) THEN
        RETURN 'task_capacity_reconciliation_required';
    END IF;
    SELECT count(*) FILTER (WHERE outstanding) AS active,
        count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
        COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
    FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal;
    rejection := public.hubuum_task_scope_rejection(policy->'deployment',scope.active,scope.occupied,scope.bytes,
        next_active,next_occupied,next_bytes,'task_capacity_deployment',check_outstanding,check_execution,check_resident);
    IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    IF candidate.principal_identity IS NOT NULL THEN
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
        FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal
            AND principal_identity=candidate.principal_identity;
        rejection := public.hubuum_task_scope_rejection(policy->'principal',scope.active,scope.occupied,scope.bytes,
            next_active,next_occupied,next_bytes,'task_capacity_principal',check_outstanding,check_execution,check_resident);
        IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    END IF;
    SELECT value INTO STRICT limits FROM jsonb_array_elements(policy->'kinds') WHERE value->>'kind'=candidate.kind;
    SELECT count(*) FILTER (WHERE outstanding) AS active,
        count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
        COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes,
        count(*) FILTER (WHERE outstanding AND principal_identity=candidate.principal_identity) AS principal_active INTO scope
    FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal AND kind=candidate.kind;
    rejection := public.hubuum_task_scope_rejection(limits->'capacity',scope.active,scope.occupied,scope.bytes,
        next_active,next_occupied,next_bytes,'task_capacity_kind',check_outstanding,check_execution,check_resident);
    IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    IF check_outstanding AND scope.principal_active + next_active > (limits->>'principal_outstanding')::BIGINT THEN
        RETURN 'task_capacity_principal_kind';
    END IF;
    FOREACH member IN ARRAY candidate.collection_identities LOOP
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
        FROM hubuum_control.task_accounting WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal
            AND collection_identities @> ARRAY[member];
        rejection := public.hubuum_task_scope_rejection(policy->'collection',scope.active,scope.occupied,scope.bytes,
            next_active,next_occupied,next_bytes,'task_capacity_collection',check_outstanding,check_execution,check_resident);
        IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    END LOOP;
    RETURN NULL;
END
$function$;

-- Resolve through captured UUIDs, never through a possibly reused compatibility
-- integer. Membership is captured once when a logical reservation is acquired.
CREATE FUNCTION hubuum_task_collection_identities(evidence JSONB) RETURNS UUID[]
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE result UUID[] := '{}'; reference RECORD; identity UUID; collection UUID; endpoint_count INTEGER;
BEGIN
    FOR reference IN SELECT value FROM jsonb_each(evidence->'references')
        WHERE value->>'kind'='resource' AND value->>'family' IN ('collection','class','object','class_relation','object_relation') LOOP
        IF reference.value #>> '{reference,state}' IS DISTINCT FROM 'known' THEN
            RAISE EXCEPTION 'task_capacity_identity_unavailable';
        END IF;
        identity := (reference.value #>> '{reference,identity}')::UUID;
        IF reference.value->>'family'='collection' THEN result := array_append(result, identity);
        ELSIF reference.value->>'family'='class' THEN
            SELECT (owner.logical_identity #>> '{subject,identity,identity}')::UUID INTO collection
            FROM public.hubuumclass c JOIN public.collections owner ON owner.id=c.collection_id
            WHERE c.logical_identity #>> '{subject,identity,identity}'=identity::TEXT;
            IF collection IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
            result := array_append(result, collection);
        ELSIF reference.value->>'family'='object' THEN
            SELECT (owner.logical_identity #>> '{subject,identity,identity}')::UUID INTO collection
            FROM public.hubuumobject o JOIN public.collections owner ON owner.id=o.collection_id
            WHERE o.logical_identity #>> '{subject,identity,identity}'=identity::TEXT;
            IF collection IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
            result := array_append(result, collection);
        ELSE
            -- Resolve the captured relation UUID first, then follow its current
            -- foreign keys. Legacy restore deliberately leaves historical
            -- reference evidence unresolved; live membership is authoritative
            -- for newly admitted work and does not assert historical identity.
            endpoint_count := 0;
            FOR collection IN
                SELECT (owner.logical_identity #>> '{subject,identity,identity}')::UUID
                FROM public.hubuumclass_relation r
                JOIN public.hubuumclass c ON c.id IN (r.from_hubuum_class_id,r.to_hubuum_class_id)
                JOIN public.collections owner ON owner.id=c.collection_id
                WHERE reference.value->>'family'='class_relation' AND r.logical_identity #>> '{subject,identity,identity}'=identity::TEXT
                UNION ALL
                SELECT (owner.logical_identity #>> '{subject,identity,identity}')::UUID
                FROM public.hubuumobject_relation r
                JOIN public.hubuumobject o ON o.id IN (r.from_hubuum_object_id,r.to_hubuum_object_id)
                JOIN public.collections owner ON owner.id=o.collection_id
                WHERE reference.value->>'family'='object_relation' AND r.logical_identity #>> '{subject,identity,identity}'=identity::TEXT
            LOOP
                IF collection IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
                endpoint_count := endpoint_count+1;
                result := array_append(result,collection);
            END LOOP;
            IF endpoint_count<>2 THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        END IF;
    END LOOP;
    IF EXISTS (SELECT 1 FROM unnest(result) AS captured(identity) WHERE NOT EXISTS (
        SELECT 1 FROM public.collections c WHERE c.logical_identity #>> '{subject,identity,identity}'=captured.identity::TEXT
    )) THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
    RETURN ARRAY(SELECT DISTINCT value FROM unnest(result) value ORDER BY value);
END
$function$;

CREATE FUNCTION hubuum_account_task() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE candidate hubuum_control.task_accounting; previous hubuum_control.task_accounting;
    current_generation BIGINT; policy JSONB; rejection TEXT; identity UUID; restoring BOOLEAN; reconciling BOOLEAN;
BEGIN
    restoring := current_setting('hubuum.restore_identities',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF restoring THEN RETURN NULL; END IF;
    reconciling := current_setting('hubuum.reconcile_task_capacity',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF TG_OP='UPDATE' AND (NEW.status,NEW.request_payload,NEW.lease_token,NEW.processed_items)
        IS NOT DISTINCT FROM (OLD.status,OLD.request_payload,OLD.lease_token,OLD.processed_items) THEN RETURN NULL; END IF;
    IF TG_OP='DELETE' THEN
        UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0
        WHERE task_identity=(OLD.logical_identity #>> '{subject,identity,identity}')::UUID;
        RETURN NULL;
    END IF;
    identity := (NEW.logical_identity #>> '{subject,identity,identity}')::UUID;
    IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
    IF TG_OP='UPDATE' AND NEW.status NOT IN ('queued','validating','running')
        AND COALESCE(octet_length(NEW.request_payload::TEXT),0) <= COALESCE(octet_length(OLD.request_payload::TEXT),0) THEN
        -- Terminalization/redaction only releases capacity. Preserve work
        -- history and serialize on this owner without taking the policy lock.
        UPDATE hubuum_control.task_accounting SET outstanding=FALSE,lease_token=NULL,
            resident_input_bytes=COALESCE(octet_length(NEW.request_payload::TEXT),0),
            cumulative_items=cumulative_items+GREATEST(NEW.processed_items-processed_items,0),
            processed_items=NEW.processed_items
        WHERE task_identity=identity AND task_id=NEW.id;
        IF FOUND THEN RETURN NULL; END IF;
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT p.generation,p.policy INTO STRICT current_generation,policy FROM hubuum_control.task_policy p WHERE singleton;
    SELECT * INTO previous FROM hubuum_control.task_accounting WHERE task_identity=identity;
    candidate := previous;
    IF candidate.task_identity IS NULL THEN
        candidate.task_identity := identity;
        candidate.principal_identity := (NEW.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        IF NEW.status IN ('queued','validating','running') AND NEW.submitted_by IS NOT NULL AND candidate.principal_identity IS NULL THEN
            RAISE EXCEPTION 'task_capacity_identity_unavailable';
        END IF;
        candidate.collection_identities := CASE WHEN NEW.status IN ('queued','validating','running') THEN public.hubuum_task_collection_identities(NEW.logical_identity) ELSE '{}' END;
        candidate.kind := NEW.kind;
        candidate.internal := NEW.kind IN ('reindex','schema_validation');
        candidate.identity_resolved := TRUE;
        candidate.resident_output_bytes := 0;
        candidate.cumulative_input_bytes := 0;
        candidate.cumulative_output_bytes := 0;
        candidate.cumulative_items := 0;
        candidate.processed_items := NEW.processed_items;
    END IF;
    candidate.task_id := NEW.id;
    candidate.generation := current_generation;
    candidate.outstanding := NEW.status IN ('queued','validating','running');
    candidate.lease_token := CASE WHEN NEW.status IN ('validating','running') THEN NEW.lease_token ELSE NULL END;
    candidate.resident_input_bytes := COALESCE(octet_length(NEW.request_payload::TEXT),0);
    IF candidate.lease_token IS NOT NULL AND candidate.lease_token IS DISTINCT FROM previous.lease_token THEN
        candidate.cumulative_input_bytes := candidate.cumulative_input_bytes + candidate.resident_input_bytes;
        IF candidate.cumulative_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
            RAISE EXCEPTION 'task_capacity_cumulative_work';
        END IF;
    END IF;
    candidate.cumulative_items := candidate.cumulative_items + GREATEST(NEW.processed_items-candidate.processed_items,0);
    candidate.processed_items := NEW.processed_items;
    IF NOT reconciling AND candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE)
        AND candidate.cumulative_input_bytes::NUMERIC+candidate.resident_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
        RAISE EXCEPTION 'task_capacity_cumulative_work';
    END IF;
    IF NOT reconciling AND (
       (candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE))
       OR (candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL)
       OR candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0)) THEN
        rejection := public.hubuum_task_capacity_rejection(candidate,
            candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE),
            candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL,
            candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0));
        IF rejection IS NOT NULL THEN RAISE EXCEPTION '%',rejection; END IF;
    END IF;
    INSERT INTO hubuum_control.task_accounting SELECT candidate.*
    ON CONFLICT (task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,outstanding=EXCLUDED.outstanding,
        lease_token=EXCLUDED.lease_token,generation=EXCLUDED.generation,resident_input_bytes=EXCLUDED.resident_input_bytes,
        cumulative_input_bytes=EXCLUDED.cumulative_input_bytes,cumulative_items=EXCLUDED.cumulative_items,processed_items=EXCLUDED.processed_items;
    RETURN NULL;
END
$function$;

CREATE TRIGGER task_capacity_accounting AFTER INSERT OR UPDATE OR DELETE ON tasks
FOR EACH ROW EXECUTE FUNCTION hubuum_account_task();

-- Compute execution eligibility once per claim decision. Repeating aggregate
-- scans for every queued row would make a saturated queue quadratic.
CREATE FUNCTION hubuum_task_claimable_tasks() RETURNS SETOF INTEGER
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    WITH policy AS MATERIALIZED (SELECT policy,generation FROM hubuum_control.task_policy WHERE singleton),
    occupied AS MATERIALIZED (
        SELECT a.* FROM hubuum_control.task_accounting a JOIN policy p USING(generation)
        WHERE lease_token IS NOT NULL
    ), totals AS (
        SELECT count(*) FILTER (WHERE NOT internal) AS ordinary,
               count(*) FILTER (WHERE internal) AS internal FROM occupied
    ), principals AS (
        SELECT principal_identity,count(*) AS used FROM occupied WHERE NOT internal GROUP BY principal_identity
    ), kinds AS (
        SELECT kind,count(*) AS used FROM occupied WHERE NOT internal GROUP BY kind
    ), collections AS (
        SELECT identity,count(*) AS used FROM occupied CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE NOT internal GROUP BY identity
    )
    SELECT a.task_id FROM hubuum_control.task_accounting a
    JOIN policy p USING(generation) CROSS JOIN totals
    LEFT JOIN principals ON principals.principal_identity IS NOT DISTINCT FROM a.principal_identity
    LEFT JOIN kinds ON kinds.kind=a.kind
    CROSS JOIN LATERAL (SELECT value FROM jsonb_array_elements(p.policy->'kinds') WHERE value->>'kind'=a.kind) k
    WHERE a.outstanding AND a.identity_resolved AND a.lease_token IS NULL
        AND a.cumulative_input_bytes::NUMERIC+a.resident_input_bytes <= (p.policy->>'cumulative_input_bytes_per_task')::BIGINT
        AND (
            (a.internal AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (NOT a.internal
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT
                AND coalesce(kinds.used,0) < (k.value #>> '{capacity,executing}')::BIGINT
                AND NOT EXISTS (SELECT 1 FROM collections c WHERE c.identity=ANY(a.collection_identities)
                    AND c.used >= (p.policy #>> '{collection,executing}')::BIGINT))
        )
$function$;

CREATE FUNCTION hubuum_task_output_bytes(candidate_id INTEGER) RETURNS BIGINT
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    SELECT COALESCE(sum(bytes),0)::BIGINT FROM (
        SELECT COALESCE(octet_length(json_output::TEXT),0)::BIGINT + COALESCE(octet_length(text_output),0)
            + octet_length(meta_json::TEXT) + octet_length(warnings_json::TEXT) AS bytes
        FROM public.export_task_outputs WHERE task_id=candidate_id
        UNION ALL SELECT octet_length(document)::BIGINT FROM public.backup_task_outputs WHERE task_id=candidate_id
        UNION ALL SELECT octet_length(report::TEXT)::BIGINT FROM public.schema_profile_outputs WHERE task_id=candidate_id
        UNION ALL SELECT octet_length(document::TEXT)::BIGINT FROM public.schema_repair_reports WHERE task_id=candidate_id
        UNION ALL SELECT COALESCE(octet_length(response_headers::TEXT),0)::BIGINT + COALESCE(octet_length(response_body_preview),0)
            FROM public.remote_call_results WHERE task_id=candidate_id
    ) outputs
$function$;

CREATE FUNCTION hubuum_account_task_output() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE candidate hubuum_control.task_accounting; previous_bytes BIGINT; rejection TEXT; candidate_id INTEGER; written_bytes BIGINT := 0; changed BOOLEAN := FALSE;
BEGIN
    IF current_setting('hubuum.restore_identities',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER') THEN RETURN NULL; END IF;
    candidate_id := CASE WHEN TG_OP='DELETE' THEN OLD.task_id ELSE NEW.task_id END;
    IF TG_OP <> 'DELETE' THEN PERFORM public.hubuum_task_capacity_lock(); END IF;
    -- Serialize output changes for this owner before recomputing resident
    -- bytes, including concurrent removal from a different output table.
    SELECT * INTO candidate FROM hubuum_control.task_accounting WHERE task_id=candidate_id FOR UPDATE;
    IF candidate.task_identity IS NULL THEN
        IF TG_OP='DELETE' THEN RETURN NULL; END IF;
        RAISE EXCEPTION 'task_capacity_identity_unavailable';
    END IF;
    previous_bytes := candidate.resident_output_bytes;
    candidate.resident_output_bytes := public.hubuum_task_output_bytes(candidate_id);
    IF candidate.resident_output_bytes > previous_bytes THEN
        rejection := public.hubuum_task_capacity_rejection(candidate,FALSE,FALSE,TRUE);
        IF rejection IS NOT NULL THEN RAISE EXCEPTION '%',rejection; END IF;
    END IF;
    -- Charge newly published content, including replacement with equal or
    -- smaller content. Identity backfill and retention metadata are not work.
    IF TG_OP <> 'DELETE' THEN
        CASE TG_TABLE_NAME
        WHEN 'export_task_outputs' THEN
            changed := TG_OP='INSERT' OR (NEW.json_output,NEW.text_output,NEW.meta_json,NEW.warnings_json)
                IS DISTINCT FROM (OLD.json_output,OLD.text_output,OLD.meta_json,OLD.warnings_json);
            written_bytes := COALESCE(octet_length(NEW.json_output::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.text_output),0)
                + octet_length(NEW.meta_json::TEXT) + octet_length(NEW.warnings_json::TEXT);
        WHEN 'backup_task_outputs' THEN
            changed := TG_OP='INSERT' OR NEW.document IS DISTINCT FROM OLD.document;
            written_bytes := octet_length(NEW.document);
        WHEN 'schema_profile_outputs' THEN
            changed := TG_OP='INSERT' OR NEW.report IS DISTINCT FROM OLD.report;
            written_bytes := octet_length(NEW.report::TEXT);
        WHEN 'schema_repair_reports' THEN
            changed := TG_OP='INSERT' OR NEW.document IS DISTINCT FROM OLD.document;
            written_bytes := octet_length(NEW.document::TEXT);
        WHEN 'remote_call_results' THEN
            changed := TG_OP='INSERT' OR (NEW.response_headers,NEW.response_body_preview)
                IS DISTINCT FROM (OLD.response_headers,OLD.response_body_preview);
            written_bytes := COALESCE(octet_length(NEW.response_headers::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.response_body_preview),0);
        END CASE;
    END IF;
    UPDATE hubuum_control.task_accounting SET resident_output_bytes=candidate.resident_output_bytes,
        cumulative_output_bytes=cumulative_output_bytes+CASE WHEN changed THEN written_bytes ELSE 0 END
    WHERE task_identity=candidate.task_identity;
    RETURN NULL;
END
$function$;

DO $triggers$
DECLARE relation_name TEXT;
BEGIN
    FOREACH relation_name IN ARRAY ARRAY['export_task_outputs','backup_task_outputs','schema_profile_outputs','schema_repair_reports','remote_call_results'] LOOP
        EXECUTE format('CREATE TRIGGER task_output_capacity AFTER INSERT OR UPDATE OR DELETE ON public.%I FOR EACH ROW EXECUTE FUNCTION public.hubuum_account_task_output()', relation_name);
    END LOOP;
END
$triggers$;

CREATE FUNCTION hubuum_backfill_task_capacity(batch_limit INTEGER) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; principal UUID; collections UUID[]; resolved BOOLEAN;
    current_generation BIGINT; changed INTEGER := 0;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    IF batch_limit NOT BETWEEN 1 AND 1000 THEN RAISE EXCEPTION 'Task backfill batch must be between 1 and 1000'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT generation INTO STRICT current_generation FROM hubuum_control.task_policy WHERE singleton;
    FOR task IN SELECT t.* FROM public.tasks t
        WHERE NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::UUID)
        ORDER BY t.id FOR UPDATE OF t SKIP LOCKED LIMIT batch_limit LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        principal := (task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        resolved := task.submitted_by IS NULL OR principal IS NOT NULL;
        collections := '{}';
        IF task.status IN ('queued','validating','running') THEN
            BEGIN
                collections := public.hubuum_task_collection_identities(task.logical_identity);
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'task_capacity_identity_unavailable' THEN RAISE; END IF;
                resolved := FALSE;
            END;
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,collection_identities,kind,internal,identity_resolved,
             outstanding,lease_token,generation,resident_input_bytes,resident_output_bytes,processed_items,cumulative_items)
        VALUES (identity,task.id,principal,collections,task.kind,task.kind IN ('reindex','schema_validation'),resolved,
            task.status IN ('queued','validating','running'),task.lease_token,current_generation,
            COALESCE(octet_length(task.request_payload::TEXT),0),public.hubuum_task_output_bytes(task.id),task.processed_items,task.processed_items);
        changed := changed+1;
    END LOOP;
    RETURN changed;
END
$function$;

-- Replay calls this after replacing application rows and before creating repair
-- work. Old owners lose current-generation lookup and occupancy, not their work
-- history. No UUID correspondence is inferred from the integer task_id.
CREATE FUNCTION hubuum_reconcile_task_capacity() RETURNS VOID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; current_generation BIGINT;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    UPDATE hubuum_control.task_policy SET generation=generation+1 WHERE singleton RETURNING generation INTO current_generation;
    UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0;
    FOR task IN SELECT * FROM public.tasks ORDER BY id LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        -- Only terminal tasks are currently restorable. New repair work is
        -- admitted after reconciliation using fresh identities and leases.
        IF task.status IN ('queued','validating','running') OR task.lease_token IS NOT NULL THEN
            RAISE EXCEPTION 'task_capacity_reconciliation_required';
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,kind,internal,outstanding,generation,resident_input_bytes,resident_output_bytes,processed_items)
        VALUES (identity,task.id,(task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            task.kind,task.kind IN ('reindex','schema_validation'),FALSE,current_generation,
            COALESCE(octet_length(task.request_payload::TEXT),0),public.hubuum_task_output_bytes(task.id),task.processed_items)
        ON CONFLICT(task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,generation=EXCLUDED.generation,
            resident_input_bytes=EXCLUDED.resident_input_bytes,resident_output_bytes=EXCLUDED.resident_output_bytes,processed_items=EXCLUDED.processed_items;
    END LOOP;
END
$function$;

-- Backfill is performed after #505's resumable identity backfill has completed.
-- It must not route historical rows through current admission ceilings.
REVOKE ALL ON TABLE hubuum_control.task_policy, hubuum_control.task_accounting FROM PUBLIC;
REVOKE ALL ON FUNCTION hubuum_task_policy_read(), hubuum_task_policy_initialize(JSONB),
    hubuum_task_policy_replace(BIGINT,JSONB), hubuum_task_capacity_lock(),
    hubuum_task_capacity_rejection(hubuum_control.task_accounting,BOOLEAN,BOOLEAN,BOOLEAN), hubuum_task_collection_identities(JSONB),
    hubuum_account_task(), hubuum_task_claimable_tasks(), hubuum_reconcile_task_capacity() FROM PUBLIC;
REVOKE ALL ON FUNCTION hubuum_backfill_task_capacity(INTEGER), hubuum_task_output_bytes(INTEGER),
    hubuum_account_task_output() FROM PUBLIC;

CREATE FUNCTION hubuum_task_capacity_snapshot() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    WITH lanes AS (SELECT FALSE AS internal UNION ALL SELECT TRUE), usage AS (
        SELECT lanes.internal, jsonb_build_object(
            'outstanding',count(*) FILTER (WHERE a.outstanding),
            'executing',count(*) FILTER (WHERE a.lease_token IS NOT NULL),
            'resident_bytes',coalesce(sum(a.resident_input_bytes::NUMERIC+a.resident_output_bytes),0),
            'cumulative_input_bytes',coalesce(sum(a.cumulative_input_bytes),0),
            'cumulative_output_bytes',coalesce(sum(a.cumulative_output_bytes),0),
            'cumulative_items',coalesce(sum(a.cumulative_items),0)) AS value
        FROM lanes LEFT JOIN hubuum_control.task_accounting a USING(internal) GROUP BY lanes.internal
    ) SELECT jsonb_build_object(
        'policy',jsonb_build_object('revision',p.revision,'policy',p.policy),
        'generation',p.generation,
        'ordinary',(SELECT value FROM usage WHERE NOT internal),
        'internal',(SELECT value FROM usage WHERE internal),
        'blocked_owners',(SELECT count(*) FROM hubuum_control.task_accounting WHERE outstanding AND NOT identity_resolved),
        'work_budget_blocked',(SELECT count(*) FROM hubuum_control.task_accounting WHERE outstanding AND lease_token IS NULL
            AND cumulative_input_bytes::NUMERIC+resident_input_bytes > (p.policy->>'cumulative_input_bytes_per_task')::BIGINT)
    ) FROM hubuum_control.task_policy p WHERE singleton
$function$;
REVOKE ALL ON FUNCTION hubuum_task_capacity_snapshot() FROM PUBLIC;
-- End task_capacity

-- Begin artifact_outputs
ALTER TABLE artifact_attempts DROP CONSTRAINT artifact_attempts_max_bytes_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE artifact_attempts ADD CONSTRAINT artifact_attempts_max_bytes_check CHECK(max_bytes BETWEEN 0 AND 68719476736) NOT VALID;
ALTER TABLE artifact_attempts VALIDATE CONSTRAINT artifact_attempts_max_bytes_check;
ALTER TABLE artifact_attempts DROP CONSTRAINT artifact_attempts_max_blocks_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE artifact_attempts ADD CONSTRAINT artifact_attempts_max_blocks_check CHECK(max_blocks BETWEEN 0 AND 65536) NOT VALID;
ALTER TABLE artifact_attempts VALIDATE CONSTRAINT artifact_attempts_max_blocks_check;
ALTER TABLE artifact_attempts DROP CONSTRAINT artifact_attempts_max_manifest_bytes_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE artifact_attempts ADD CONSTRAINT artifact_attempts_max_manifest_bytes_check CHECK(max_manifest_bytes BETWEEN 117 AND 4194304) NOT VALID;
ALTER TABLE artifact_attempts VALIDATE CONSTRAINT artifact_attempts_max_manifest_bytes_check;
ALTER TABLE artifact_chunks DROP CONSTRAINT artifact_chunks_ordinal_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE artifact_chunks ADD CONSTRAINT artifact_chunks_ordinal_check CHECK(ordinal BETWEEN 0 AND 65535) NOT VALID;
ALTER TABLE artifact_chunks VALIDATE CONSTRAINT artifact_chunks_ordinal_check;
-- Durable ownership and reservations outlive application tasks. Deliberately
-- no task foreign key: task purge/restore cannot erase a physical obligation.
CREATE TABLE artifact_task_owners (
    artifact_id UUID PRIMARY KEY REFERENCES artifact_attempts(artifact_id),
    task_identity UUID NOT NULL,
    task_id INTEGER NOT NULL,
    lease_token UUID NOT NULL,
    worker_identity UUID NOT NULL,
    spool_bytes BIGINT NOT NULL CHECK(spool_bytes >= 0),
    cleanup_after TIMESTAMPTZ,
    reserved_bytes BIGINT NOT NULL CHECK(reserved_bytes >= 0),
    output_expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX artifact_task_owners_worker ON artifact_task_owners(worker_identity); -- hubuum-compat: bounded-transactional-index
CREATE INDEX artifact_task_owners_task ON artifact_task_owners(task_identity); -- hubuum-compat: bounded-transactional-index


ALTER TABLE export_task_outputs ADD COLUMN artifact_reference JSONB;
ALTER TABLE export_task_outputs DROP CONSTRAINT export_task_outputs_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE export_task_outputs ADD CONSTRAINT export_task_outputs_content CHECK (
    (artifact_reference IS NULL AND ((json_output IS NOT NULL AND text_output IS NULL)
        OR (json_output IS NULL AND text_output IS NOT NULL)))
    OR (artifact_reference IS NOT NULL AND json_output IS NULL AND text_output IS NULL)
) NOT VALID;
ALTER TABLE backup_task_outputs ADD COLUMN artifact_reference JSONB;
ALTER TABLE backup_task_outputs DROP CONSTRAINT backup_task_outputs_size_matches_document; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE backup_task_outputs ADD CONSTRAINT backup_task_outputs_size_matches_document CHECK (
    (artifact_reference IS NULL AND byte_size = octet_length(document))
    OR (artifact_reference IS NOT NULL AND octet_length(document) = 0)
) NOT VALID;

-- Bind the catalog reference to a published attempt and this exact task
-- incarnation. Integer IDs can be reused by logical restore.
CREATE FUNCTION hubuum_check_task_artifact_reference() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE artifact UUID; expected_task_identity UUID;
BEGIN
    IF NEW.artifact_reference IS NULL THEN RETURN NEW; END IF;
    artifact := (NEW.artifact_reference #>> '{identity,artifact}')::UUID;
    SELECT (logical_identity #>> '{subject,identity,identity}')::UUID INTO STRICT expected_task_identity
        FROM tasks WHERE id=NEW.task_id;
    IF NOT EXISTS (SELECT 1 FROM artifact_attempts a JOIN artifact_task_owners o USING(artifact_id)
        WHERE a.artifact_id=artifact AND a.state='published' AND o.task_identity=expected_task_identity
          AND a.attempt_id=(NEW.artifact_reference #>> '{identity,attempt}')::UUID
          AND a.destination_id=(NEW.artifact_reference #>> '{identity,destination}')::UUID
          AND a.object_version=(NEW.artifact_reference #>> '{identity,version}')::UUID
          AND to_jsonb(ARRAY(SELECT get_byte(a.manifest_sha256,i) FROM generate_series(0,31) i))=NEW.artifact_reference->'manifest_digest') THEN
        RAISE EXCEPTION 'Task output requires its published artifact';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER export_artifact_reference BEFORE INSERT OR UPDATE ON export_task_outputs
    FOR EACH ROW EXECUTE FUNCTION hubuum_check_task_artifact_reference();
CREATE TRIGGER backup_artifact_reference BEFORE INSERT OR UPDATE ON backup_task_outputs
    FOR EACH ROW EXECUTE FUNCTION hubuum_check_task_artifact_reference();


-- Include physical obligations even after their originating task is purged.
-- Task accounting retains the stable principal/collection ownership metadata.
CREATE VIEW hubuum_control.capacity_occupancy AS
SELECT * FROM hubuum_control.task_accounting
UNION ALL SELECT o.artifact_id, o.task_id, a.principal_identity, a.collection_identities,
    a.kind, a.internal, a.identity_resolved, FALSE, NULL::UUID, a.generation,
    0::BIGINT, o.reserved_bytes, 0::BIGINT, 0::BIGINT, 0::BIGINT, 0
FROM public.artifact_task_owners o JOIN hubuum_control.task_accounting a USING(task_identity);
REVOKE ALL ON hubuum_control.capacity_occupancy FROM PUBLIC;

CREATE OR REPLACE FUNCTION hubuum_task_capacity_rejection(candidate hubuum_control.task_accounting,
    check_outstanding BOOLEAN, check_execution BOOLEAN, check_resident BOOLEAN) RETURNS TEXT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE policy JSONB; limits JSONB; scope RECORD; member UUID; rejection TEXT;
    next_active BIGINT := CASE WHEN candidate.outstanding THEN 1 ELSE 0 END;
    next_occupied BIGINT := CASE WHEN candidate.lease_token IS NOT NULL THEN 1 ELSE 0 END;
    next_bytes BIGINT := candidate.resident_input_bytes + candidate.resident_output_bytes;
BEGIN
    SELECT p.policy INTO STRICT policy FROM hubuum_control.task_policy p WHERE singleton;
    IF candidate.internal THEN
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
        FROM hubuum_control.capacity_occupancy WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND internal;
        RETURN public.hubuum_task_scope_rejection(policy->'internal',scope.active,scope.occupied,scope.bytes,
            next_active,next_occupied,next_bytes,'task_capacity_internal',check_outstanding,check_execution,check_resident);
    END IF;
    IF check_outstanding AND EXISTS(SELECT 1 FROM hubuum_control.capacity_occupancy WHERE outstanding AND NOT identity_resolved AND NOT internal) THEN
        RETURN 'task_capacity_reconciliation_required';
    END IF;
    SELECT count(*) FILTER (WHERE outstanding) AS active,
        count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
        COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
    FROM hubuum_control.capacity_occupancy WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal;
    rejection := public.hubuum_task_scope_rejection(policy->'deployment',scope.active,scope.occupied,scope.bytes,
        next_active,next_occupied,next_bytes,'task_capacity_deployment',check_outstanding,check_execution,check_resident);
    IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    IF candidate.principal_identity IS NOT NULL THEN
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
        FROM hubuum_control.capacity_occupancy WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal
            AND principal_identity=candidate.principal_identity;
        rejection := public.hubuum_task_scope_rejection(policy->'principal',scope.active,scope.occupied,scope.bytes,
            next_active,next_occupied,next_bytes,'task_capacity_principal',check_outstanding,check_execution,check_resident);
        IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    END IF;
    SELECT value INTO STRICT limits FROM jsonb_array_elements(policy->'kinds') WHERE value->>'kind'=candidate.kind;
    SELECT count(*) FILTER (WHERE outstanding) AS active,
        count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
        COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes,
        count(*) FILTER (WHERE outstanding AND principal_identity=candidate.principal_identity) AS principal_active INTO scope
    FROM hubuum_control.capacity_occupancy WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal AND kind=candidate.kind;
    rejection := public.hubuum_task_scope_rejection(limits->'capacity',scope.active,scope.occupied,scope.bytes,
        next_active,next_occupied,next_bytes,'task_capacity_kind',check_outstanding,check_execution,check_resident);
    IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    IF check_outstanding AND scope.principal_active + next_active > (limits->>'principal_outstanding')::BIGINT THEN
        RETURN 'task_capacity_principal_kind';
    END IF;
    FOREACH member IN ARRAY candidate.collection_identities LOOP
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes INTO scope
        FROM hubuum_control.capacity_occupancy WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND NOT internal
            AND collection_identities @> ARRAY[member];
        rejection := public.hubuum_task_scope_rejection(policy->'collection',scope.active,scope.occupied,scope.bytes,
            next_active,next_occupied,next_bytes,'task_capacity_collection',check_outstanding,check_execution,check_resident);
        IF rejection IS NOT NULL THEN RETURN rejection; END IF;
    END LOOP;
    RETURN NULL;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_task_capacity_snapshot() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    WITH lanes AS (SELECT FALSE AS internal UNION ALL SELECT TRUE), usage AS (
        SELECT lanes.internal, jsonb_build_object(
            'outstanding',count(*) FILTER (WHERE a.outstanding),
            'executing',count(*) FILTER (WHERE a.lease_token IS NOT NULL),
            'resident_bytes',coalesce(sum(a.resident_input_bytes::NUMERIC+a.resident_output_bytes),0),
            'cumulative_input_bytes',coalesce(sum(a.cumulative_input_bytes),0),
            'cumulative_output_bytes',coalesce(sum(a.cumulative_output_bytes),0),
            'cumulative_items',coalesce(sum(a.cumulative_items),0)) AS value
        FROM lanes LEFT JOIN hubuum_control.capacity_occupancy a USING(internal) GROUP BY lanes.internal
    ) SELECT jsonb_build_object(
        'policy',jsonb_build_object('revision',p.revision,'policy',p.policy),
        'generation',p.generation,
        'ordinary',(SELECT value FROM usage WHERE NOT internal),
        'internal',(SELECT value FROM usage WHERE internal),
        'blocked_owners',(SELECT count(*) FROM hubuum_control.task_accounting WHERE outstanding AND NOT identity_resolved),
        'work_budget_blocked',(SELECT count(*) FROM hubuum_control.task_accounting WHERE outstanding AND lease_token IS NULL
            AND cumulative_input_bytes::NUMERIC+resident_input_bytes > (p.policy->>'cumulative_input_bytes_per_task')::BIGINT)
    ) FROM hubuum_control.task_policy p WHERE singleton
$function$;

CREATE FUNCTION hubuum_bind_task_artifact(artifact UUID, attempt UUID, owner_id INTEGER,
    claim UUID, worker UUID, spool BIGINT, worker_limit BIGINT, expires TIMESTAMPTZ) RETURNS VOID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE owner hubuum_control.task_accounting; staged public.artifact_attempts;
    reservation BIGINT; rejection TEXT; worker_used NUMERIC;
BEGIN
    IF spool<0 OR worker_limit<=0 OR worker='00000000-0000-0000-0000-000000000000'::UUID OR expires<=clock_timestamp() THEN
        RAISE EXCEPTION 'Invalid artifact admission settings';
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    PERFORM 1 FROM public.tasks t WHERE t.id=owner_id AND t.lease_token=claim
        AND t.lease_expires_at>clock_timestamp() AND t.status IN ('running','validating')
        AND t.cancel_requested_at IS NULL AND (t.execution_deadline_at IS NULL OR t.execution_deadline_at>clock_timestamp()) FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Artifact claim is not live'; END IF;
    SELECT * INTO STRICT owner FROM hubuum_control.task_accounting WHERE task_id=owner_id AND lease_token=claim;
    SELECT * INTO STRICT staged FROM public.artifact_attempts WHERE artifact_id=artifact AND attempt_id=attempt
        AND state='staging' AND expires_at>clock_timestamp() FOR UPDATE;
    reservation := staged.max_bytes + staged.max_manifest_bytes + spool;
    SELECT coalesce(sum(o.reserved_bytes),0) INTO worker_used FROM public.artifact_task_owners o
        JOIN public.artifact_attempts a USING(artifact_id) WHERE o.worker_identity=worker AND a.state<>'published';
    IF worker_used + reservation > worker_limit THEN RAISE EXCEPTION 'Artifact worker resident capacity exhausted'; END IF;
    INSERT INTO public.artifact_task_owners(artifact_id,task_identity,task_id,lease_token,worker_identity,spool_bytes,reserved_bytes,output_expires_at)
        VALUES(artifact,owner.task_identity,owner_id,claim,worker,spool,reservation,expires);
    rejection := public.hubuum_task_capacity_rejection(owner,FALSE,FALSE,TRUE);
    IF rejection IS NOT NULL THEN RAISE EXCEPTION '%',rejection; END IF;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_bind_task_artifact(UUID,UUID,INTEGER,UUID,UUID,BIGINT,BIGINT,TIMESTAMPTZ) FROM PUBLIC;

CREATE FUNCTION hubuum_account_published_artifact() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
BEGIN
    IF NEW.state='published' AND OLD.state<>'published' THEN
        UPDATE hubuum_control.task_accounting SET cumulative_output_bytes=cumulative_output_bytes+NEW.byte_size
        WHERE task_identity=(SELECT task_identity FROM public.artifact_task_owners WHERE artifact_id=NEW.artifact_id);
    END IF;
    RETURN NULL;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_account_published_artifact() FROM PUBLIC;
CREATE TRIGGER artifact_publication_accounting AFTER UPDATE ON artifact_attempts
    FOR EACH ROW EXECUTE FUNCTION hubuum_account_published_artifact();

CREATE OR REPLACE FUNCTION hubuum_guard_artifact_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'staging' OR NEW.byte_size <> 0 OR NEW.block_count <> 0
            OR NEW.manifest IS NOT NULL OR NEW.manifest_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'An artifact must begin as empty staging';
        END IF;
        RETURN NEW;
    ELSIF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Artifact attempt tombstones preserve cancellation fences';
    END IF;
    IF ROW(NEW.artifact_id, NEW.attempt_id, NEW.destination_id, NEW.object_version,
           NEW.block_bytes, NEW.max_bytes, NEW.max_blocks, NEW.max_manifest_bytes, NEW.expires_at)
       IS DISTINCT FROM
       ROW(OLD.artifact_id, OLD.attempt_id, OLD.destination_id, OLD.object_version,
           OLD.block_bytes, OLD.max_bytes, OLD.max_blocks, OLD.max_manifest_bytes, OLD.expires_at) THEN
        RAISE EXCEPTION 'Artifact identity and limits are immutable';
    END IF;
    IF NOT (NEW.state = OLD.state
        OR (OLD.state = 'staging' AND NEW.state IN ('sealed', 'deleting'))
        OR (OLD.state = 'sealed' AND NEW.state IN ('published', 'deleting'))
        OR (OLD.state = 'deleting' AND NEW.state = 'discarded')
        OR (OLD.state = 'published' AND NEW.state = 'deleting' AND EXISTS (
            SELECT 1 FROM artifact_task_owners o WHERE o.artifact_id=OLD.artifact_id AND (
                o.output_expires_at <= clock_timestamp()
                OR (NOT EXISTS (SELECT 1 FROM export_task_outputs e WHERE (e.artifact_reference #>> '{identity,artifact}')::UUID=OLD.artifact_id)
                    AND NOT EXISTS (SELECT 1 FROM backup_task_outputs b WHERE (b.artifact_reference #>> '{identity,artifact}')::UUID=OLD.artifact_id))
                OR NOT EXISTS (SELECT 1 FROM tasks t
                WHERE t.id=o.task_id AND t.deleted_at IS NULL AND
                (t.logical_identity #>> '{subject,identity,identity}')::UUID=o.task_identity))))) THEN
        RAISE EXCEPTION 'Invalid artifact lifecycle transition';
    END IF;
    IF OLD.state <> 'staging' AND ROW(NEW.byte_size, NEW.block_count) IS DISTINCT FROM ROW(OLD.byte_size, OLD.block_count) THEN
        RAISE EXCEPTION 'Sealed artifact accounting is immutable';
    END IF;
    IF NEW.manifest IS DISTINCT FROM OLD.manifest AND NOT (
        (OLD.state = 'staging' AND NEW.state = 'sealed')
        OR (OLD.state = 'deleting' AND NEW.state = 'discarded' AND NEW.manifest IS NULL)) THEN
        RAISE EXCEPTION 'Sealed artifact manifest is immutable';
    END IF;
    IF NEW.manifest_sha256 IS DISTINCT FROM OLD.manifest_sha256 AND NOT (OLD.state = 'sealed' AND NEW.state = 'published') THEN
        RAISE EXCEPTION 'Published artifact verification is immutable';
    END IF;
    IF NEW.state IN ('sealed', 'published') AND NEW.state <> OLD.state AND OLD.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'Artifact staging expired';
    END IF;
    IF NEW.state = 'discarded' AND (NEW.manifest IS NOT NULL OR EXISTS (
        SELECT 1 FROM artifact_chunks WHERE artifact_id = NEW.artifact_id)) THEN
        RAISE EXCEPTION 'Discarded artifacts cannot retain physical bytes';
    END IF;
    RETURN NEW;
END;
$$;
-- End artifact_outputs

-- Begin deletion_authority
-- This control ledger is excluded from logical replacement. There are no
-- references into replaceable application tables and no runtime write grants.
CREATE TABLE hubuum_control.deletion_authority (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    material JSONB NOT NULL CHECK ((
        jsonb_typeof(material) = 'object'
        AND octet_length(material::text) <= 4194304
        AND material->>'format' = '1'
        AND material ?& ARRAY['lineage', 'epoch', 'revision', 'intents']
        AND (material->>'revision')::bigint >= 0
        AND jsonb_typeof(material->'intents') = 'object'
    ) IS TRUE)
);
INSERT INTO hubuum_control.deletion_authority (id, material)
VALUES (1, jsonb_build_object('format', 1, 'lineage', gen_random_uuid(),
    'epoch', gen_random_uuid(), 'revision', 0, 'intents', '{}'::jsonb));
REVOKE ALL ON hubuum_control.deletion_authority FROM PUBLIC;

CREATE FUNCTION public.hubuum_check_deletion_restore_gate() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    -- Lock against a concurrent authority transition until replacement commits.
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id = 1 FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Deletion authority is unavailable; keep recovery quarantined';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.deletion_authority
               WHERE material->'intents' <> '{}'::jsonb) THEN
        RAISE EXCEPTION 'Deletion authority requires reapplication before logical restore; keep recovery quarantined';
    END IF;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_check_deletion_restore_gate() FROM PUBLIC;
-- End deletion_authority

-- Begin deletion_recovery_gate
-- Runtime receives read-only capabilities, never direct control-table grants.
CREATE FUNCTION public.hubuum_deletion_control_read() RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority jsonb;
BEGIN
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id = 1;
    RETURN authority;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_deletion_control_read() FROM PUBLIC;

-- This deliberately restricts the entire deployment until individual lifecycle
-- consumers can reapply retained decisions. Missing authority raises an error.
CREATE FUNCTION public.hubuum_deletion_exposure_allowed() RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT (public.hubuum_deletion_control_read()->'intents') = '{}'::jsonb
$$;
REVOKE ALL ON FUNCTION public.hubuum_deletion_exposure_allowed() FROM PUBLIC;
-- End deletion_recovery_gate

-- Begin deletion_execution_fence
-- Productive task transactions take this lock before task or domain rows.
-- Committing a deletion intent takes the conflicting authority-row write lock:
-- either the transaction finishes first, or it observes recovery quarantine.
CREATE FUNCTION public.hubuum_deletion_execution_allowed() RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority jsonb;
BEGIN
    SELECT material INTO STRICT authority
    FROM hubuum_control.deletion_authority WHERE id = 1 FOR SHARE;
    RETURN (authority->'intents') = '{}'::jsonb;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_deletion_execution_allowed() FROM PUBLIC;
-- End deletion_execution_fence

-- Begin managed_deletion_cleanup
-- V1 material remains byte-compatible with existing signed checkpoints. V2
-- adds explicit managed-copy bindings and receipts; old copies stay unbound.
ALTER TABLE hubuum_control.deletion_authority DROP CONSTRAINT deletion_authority_material_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE hubuum_control.deletion_authority
    ADD CONSTRAINT deletion_authority_material_check CHECK ((
        jsonb_typeof(material) = 'object'
        AND octet_length(material::text) <= 4194304
        AND material->>'format' IN ('1', '2')
        AND material ?& ARRAY['lineage', 'epoch', 'revision', 'intents']
        AND (material->>'revision')::bigint >= 0
        AND jsonb_typeof(material->'intents') = 'object'
    ) IS TRUE) NOT VALID;
ALTER TABLE hubuum_control.deletion_authority VALIDATE CONSTRAINT deletion_authority_material_check;

-- No expiry, heartbeat heuristic, foreign key or logical-restore replacement.
-- An uncertain/crashed runtime blocks cleanup until a future fenced recovery.
CREATE TABLE hubuum_control.runtime_registrations (
    id UUID PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    ownership_token UUID NOT NULL CHECK (ownership_token <> '00000000-0000-0000-0000-000000000000')
);
REVOKE ALL ON hubuum_control.runtime_registrations FROM PUBLIC;

CREATE FUNCTION public.hubuum_register_runtime(registration UUID, ownership UUID)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority JSONB;
BEGIN
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id = 1 FOR UPDATE;
    IF authority->'intents' <> '{}'::jsonb
        OR (SELECT count(*) FROM hubuum_control.runtime_registrations) >= 1024 THEN
        RETURN FALSE;
    END IF;
    INSERT INTO hubuum_control.runtime_registrations (id, ownership_token) VALUES (registration, ownership);
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_register_runtime(UUID, UUID) FROM PUBLIC;

CREATE FUNCTION public.hubuum_unregister_runtime(registration UUID, ownership UUID)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id = 1 FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Deletion authority is unavailable; retain runtime registration';
    END IF;
    DELETE FROM hubuum_control.runtime_registrations WHERE id = registration AND ownership_token = ownership;
    RETURN NOT EXISTS (SELECT 1 FROM hubuum_control.runtime_registrations WHERE id = registration);
END $$;
REVOKE ALL ON FUNCTION public.hubuum_unregister_runtime(UUID, UUID) FROM PUBLIC;

-- Compare parsed identities, including valid alternate UUID spellings retained
-- by an imported snapshot. Ambiguous or malformed identity material fails the
-- upgrade instead of allowing cleanup to claim a matching copy is absent.
CREATE UNIQUE INDEX hubuumobject_history_cleanup_version_uuid
    ON public.hubuumobject_history (((logical_identity #>> '{subject,version}')::uuid)); -- hubuum-compat: bounded-transactional-index
-- End managed_deletion_cleanup

-- Begin application_reapplication
CREATE TABLE hubuum_control.application_control (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    incarnation UUID NOT NULL CHECK (incarnation <> '00000000-0000-0000-0000-000000000000'),
    -- Only logical replacement rotates the dataset. A new application
    -- incarnation still invalidates every previously issued reader.
    archive_dataset UUID NOT NULL DEFAULT gen_random_uuid()
        CHECK (archive_dataset <> '00000000-0000-0000-0000-000000000000'),
    -- Logical replacement and physical quarantine both rotate incarnation.
    -- Retain its initial value even when logical restore discards every slot.
    delivery_origin UUID NOT NULL CHECK (delivery_origin <> '00000000-0000-0000-0000-000000000000'),
    reapplication_revision BIGINT CHECK (reapplication_revision >= 0),
    released_revision BIGINT CHECK (released_revision >= 0),
    checkpoint TEXT CHECK (checkpoint ~ '^[0-9a-f]{64}$'),
    pending_restore BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK ((checkpoint IS NULL OR (released_revision IS NOT NULL AND reapplication_revision = released_revision)) IS TRUE)
);
WITH initial AS (SELECT gen_random_uuid() AS image)
INSERT INTO hubuum_control.application_control (id, incarnation, delivery_origin, released_revision)
    SELECT 1, image, image, CASE WHEN material->'intents' = '{}'::jsonb THEN (material->>'revision')::bigint END
    FROM hubuum_control.deletion_authority CROSS JOIN initial WHERE id=1;
REVOKE ALL ON hubuum_control.application_control FROM PUBLIC;

-- Expose only the assessment. A missing control row must never mean continuity.
CREATE FUNCTION public.hubuum_lifecycle_delivery_recovery_gap() RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT incarnation <> delivery_origin FROM hubuum_control.application_control WHERE id=1
$$;
REVOKE ALL ON FUNCTION public.hubuum_lifecycle_delivery_recovery_gap() FROM PUBLIC;
ALTER TABLE hubuum_control.runtime_registrations ADD COLUMN isolation JSONB;
ALTER TABLE hubuum_control.runtime_registrations ADD COLUMN drained_incarnation UUID;
ALTER TABLE hubuum_control.runtime_registrations ADD COLUMN drained_revision BIGINT;
ALTER TABLE hubuum_control.runtime_registrations ADD CONSTRAINT runtime_drain_pair_check
    CHECK (((drained_incarnation IS NULL AND drained_revision IS NULL) OR
            (drained_incarnation IS NOT NULL AND drained_revision >= 0)) IS TRUE) NOT VALID;
ALTER TABLE hubuum_control.runtime_registrations VALIDATE CONSTRAINT runtime_drain_pair_check;

-- Ordinary transactions lock their owner row before domain access. Retirement
-- deletes that physical tuple, fencing even older repeatable-read snapshots
-- without waiting for unrelated owners' long-running transactions.
CREATE OR REPLACE FUNCTION public.hubuum_unregister_runtime(registration UUID, ownership UUID)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Deletion authority is unavailable; retain runtime registration'; END IF;
    DELETE FROM hubuum_control.runtime_registrations WHERE id=registration AND ownership_token=ownership;
    RETURN NOT EXISTS (SELECT 1 FROM hubuum_control.runtime_registrations WHERE id=registration);
END $$;

CREATE FUNCTION public.hubuum_application_control_read() RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT jsonb_build_object('incarnation', a.incarnation, 'revision', (d.material->>'revision')::bigint,
        'reapplication_revision', a.reapplication_revision, 'released_revision', a.released_revision,
        'checkpoint', a.checkpoint)
    FROM hubuum_control.application_control a CROSS JOIN hubuum_control.deletion_authority d
    WHERE a.id=1 AND d.id=1
$$;
REVOKE ALL ON FUNCTION public.hubuum_application_control_read() FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_deletion_exposure_allowed() RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT COALESCE(a.released_revision = (d.material->>'revision')::bigint
        AND (d.material->'intents' = '{}'::jsonb OR
             (a.reapplication_revision = a.released_revision AND a.checkpoint IS NOT NULL)), FALSE)
    FROM hubuum_control.application_control a CROSS JOIN hubuum_control.deletion_authority d
    WHERE a.id=1 AND d.id=1
$$;
CREATE OR REPLACE FUNCTION public.hubuum_deletion_execution_allowed() RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    RETURN public.hubuum_deletion_exposure_allowed();
END $$;

CREATE FUNCTION public.hubuum_application_execution_allowed(registration UUID, ownership UUID, image UUID, revision BIGINT)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    IF registration IS NOT NULL OR ownership IS NOT NULL THEN
        PERFORM 1 FROM hubuum_control.runtime_registrations
          WHERE id=registration AND ownership_token=ownership FOR KEY SHARE;
        IF NOT FOUND THEN RETURN FALSE; END IF;
    END IF;
    RETURN public.hubuum_deletion_exposure_allowed()
       AND EXISTS (SELECT 1 FROM hubuum_control.application_control a CROSS JOIN hubuum_control.deletion_authority d
                   WHERE a.id=1 AND d.id=1 AND a.incarnation=image AND (d.material->>'revision')::bigint=revision);
END $$;
REVOKE ALL ON FUNCTION public.hubuum_application_execution_allowed(UUID, UUID, UUID, BIGINT) FROM PUBLIC;

CREATE FUNCTION public.hubuum_register_runtime_isolated(registration UUID, ownership UUID, isolation_domain JSONB)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Deletion authority is unavailable; runtime startup denied'; END IF;
    -- Serialize capacity checks without excluding ordinary authority readers.
    -- Touch the tuple so an old repeatable-read registration cannot count an
    -- obsolete registry after another registration has committed.
    UPDATE hubuum_control.application_control SET incarnation=incarnation WHERE id=1;
    IF NOT FOUND THEN RAISE EXCEPTION 'Application control is unavailable; runtime startup denied'; END IF;
    IF public.hubuum_deletion_exposure_allowed() IS NOT TRUE OR
       (SELECT count(*) FROM hubuum_control.runtime_registrations) >= 1024 THEN RETURN FALSE; END IF;
    INSERT INTO hubuum_control.runtime_registrations (id, ownership_token, isolation)
        VALUES (registration, ownership, isolation_domain);
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_register_runtime_isolated(UUID, UUID, JSONB) FROM PUBLIC;
CREATE OR REPLACE FUNCTION public.hubuum_register_runtime(registration UUID, ownership UUID)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT public.hubuum_register_runtime_isolated(registration, ownership, NULL)
$$;

CREATE FUNCTION public.hubuum_capture_application_execution(registration UUID, ownership UUID) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    IF public.hubuum_deletion_exposure_allowed() IS NOT TRUE THEN
        RETURN NULL;
    END IF;
    UPDATE hubuum_control.runtime_registrations SET drained_incarnation=NULL, drained_revision=NULL
      WHERE id=registration AND ownership_token=ownership AND drained_revision IS NOT NULL;
    IF registration IS NOT NULL OR ownership IS NOT NULL THEN
        PERFORM 1 FROM hubuum_control.runtime_registrations
          WHERE id=registration AND ownership_token=ownership FOR KEY SHARE;
        IF NOT FOUND THEN RETURN NULL; END IF;
    END IF;
    RETURN public.hubuum_application_control_read();
END $$;
REVOKE ALL ON FUNCTION public.hubuum_capture_application_execution(UUID, UUID) FROM PUBLIC;

CREATE FUNCTION public.hubuum_acknowledge_runtime_drain(registration UUID, ownership UUID, image UUID, revision BIGINT)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    IF public.hubuum_deletion_exposure_allowed() OR NOT EXISTS (
        SELECT 1 FROM hubuum_control.application_control a CROSS JOIN hubuum_control.deletion_authority d
        WHERE a.id=1 AND d.id=1 AND a.incarnation=image AND (d.material->>'revision')::bigint=revision) THEN RETURN FALSE; END IF;
    UPDATE hubuum_control.runtime_registrations SET drained_incarnation=image, drained_revision=revision
       WHERE id=registration AND ownership_token=ownership;
    RETURN FOUND;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_acknowledge_runtime_drain(UUID, UUID, UUID, BIGINT) FROM PUBLIC;

CREATE TABLE hubuum_control.task_execution_claims (
    task_id INTEGER PRIMARY KEY,
    lease_token UUID NOT NULL,
    incarnation UUID NOT NULL,
    revision BIGINT NOT NULL CHECK (revision >= 0)
);
REVOKE ALL ON hubuum_control.task_execution_claims FROM PUBLIC;
CREATE FUNCTION public.hubuum_record_task_execution_claim(task INTEGER, token UUID) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE material JSONB;
BEGIN
    IF NOT public.hubuum_deletion_execution_allowed() THEN RAISE EXCEPTION 'Application is quarantined'; END IF;
    material := public.hubuum_application_control_read();
    INSERT INTO hubuum_control.task_execution_claims(task_id, lease_token, incarnation, revision)
       VALUES(task, token, (material->>'incarnation')::uuid, (material->>'revision')::bigint)
       ON CONFLICT (task_id) DO UPDATE SET lease_token=EXCLUDED.lease_token, incarnation=EXCLUDED.incarnation, revision=EXCLUDED.revision;
    RETURN material;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_record_task_execution_claim(INTEGER, UUID) FROM PUBLIC;
CREATE FUNCTION public.hubuum_task_execution_claim_allowed(task INTEGER, token UUID) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF NOT public.hubuum_deletion_execution_allowed() THEN RETURN FALSE; END IF;
    RETURN EXISTS (SELECT 1 FROM hubuum_control.task_execution_claims c
        CROSS JOIN hubuum_control.application_control a CROSS JOIN hubuum_control.deletion_authority d
        WHERE c.task_id=task AND c.lease_token=token AND a.id=1 AND d.id=1
          AND c.incarnation=a.incarnation AND c.revision=(d.material->>'revision')::bigint);
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_execution_claim_allowed(INTEGER, UUID) FROM PUBLIC;
CREATE FUNCTION public.hubuum_forget_task_execution_claim() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    DELETE FROM hubuum_control.task_execution_claims WHERE task_id=OLD.id;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_forget_task_execution_claim() FROM PUBLIC;
CREATE TRIGGER task_execution_claim_delete AFTER DELETE ON public.tasks
FOR EACH ROW EXECUTE FUNCTION public.hubuum_forget_task_execution_claim();
CREATE TRIGGER task_execution_claim_settle AFTER UPDATE OF lease_token ON public.tasks
FOR EACH ROW WHEN (NEW.lease_token IS NULL) EXECUTE FUNCTION public.hubuum_forget_task_execution_claim();

-- Logical restore changes the application image; protected authority and runtime
-- ownership survive. Empty authority can safely release without a repository.
CREATE FUNCTION public.hubuum_rotate_application_for_restore() RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority JSONB; empty_authority BOOLEAN;
BEGIN
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE;
    UPDATE hubuum_control.deletion_authority SET material=material WHERE id=1;
    empty_authority := authority->'intents' = '{}'::jsonb;
    UPDATE hubuum_control.application_control SET incarnation=gen_random_uuid(),archive_dataset=gen_random_uuid(), reapplication_revision=NULL,
        released_revision=CASE WHEN empty_authority THEN (authority->>'revision')::bigint END,
        checkpoint=NULL, pending_restore=NOT empty_authority WHERE id=1;
    RETURN empty_authority;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_rotate_application_for_restore() FROM PUBLIC;

CREATE FUNCTION public.hubuum_pending_restore_job() RETURNS bigint
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT r.id FROM public.restore_success_receipts r
    WHERE EXISTS (SELECT 1 FROM hubuum_control.application_control WHERE id=1 AND pending_restore)
    LIMIT 1
$$;
REVOKE ALL ON FUNCTION public.hubuum_pending_restore_job() FROM PUBLIC;

-- Preserve restored source provenance when copying or refreshing a version.
CREATE OR REPLACE FUNCTION public.hubuum_manage_logical_identity()
RETURNS TRIGGER LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE
    layout RECORD;
    source_row JSONB := to_jsonb(NEW);
    previous_row JSONB := CASE WHEN TG_OP = 'UPDATE' THEN to_jsonb(OLD) ELSE NULL END;
    evidence JSONB;
    subject JSONB;
    class_reference JSONB;
    restored_sources JSONB;
    trusted_restore BOOLEAN := current_setting('hubuum.restore_identities', TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user, current_user, 'MEMBER');
BEGIN
    IF trusted_restore THEN
        IF NEW.logical_identity IS NULL THEN
            RAISE EXCEPTION 'Restore requires upgraded logical identity evidence' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO STRICT layout FROM public.hubuum_identity_layout() WHERE relation_name = TG_TABLE_NAME;
    IF TG_OP = 'INSERT' AND NEW.logical_identity IS NOT NULL
        AND layout.mode NOT IN ('history', 'schema_history') THEN
        IF TG_TABLE_NAME = 'restore_success_receipts' AND pg_has_role(session_user, current_user, 'MEMBER') THEN
            -- The executor copies the pre-replacement requester evidence from
            -- its retained stage. It must not resolve that integer after restore.
            RETURN NEW;
        END IF;
        RAISE EXCEPTION 'New records cannot supply logical identity evidence' USING ERRCODE = '23514';
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.logical_identity IS DISTINCT FROM OLD.logical_identity THEN
            RAISE EXCEPTION 'Logical identity evidence cannot be supplied by an update' USING ERRCODE = '23514';
        END IF;
        evidence := COALESCE(OLD.logical_identity, public.hubuum_legacy_identity(TG_TABLE_NAME, previous_row));
        previous_row := jsonb_set(previous_row, '{logical_identity}', evidence);
        subject := evidence->'subject';
        IF layout.mode = 'resource'
            AND (source_row - 'logical_identity') IS DISTINCT FROM (previous_row - 'logical_identity') THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode IN ('resource', 'principal', 'task') THEN
        IF NEW.logical_identity IS NOT NULL THEN
            RAISE EXCEPTION 'New resources must mint a fresh logical identity' USING ERRCODE = '23514';
        END IF;
        subject := jsonb_build_object('kind', CASE WHEN layout.mode = 'resource' THEN 'resource' ELSE layout.mode END,
            'identity', public.hubuum_known_identity(gen_random_uuid()));
        IF layout.mode = 'resource' THEN
            subject := subject || jsonb_build_object('version', gen_random_uuid());
        END IF;
    ELSIF layout.mode = 'history' THEN
        subject := NEW.logical_identity->'subject';
        IF subject IS NULL THEN
            -- Deletion can race a bounded backfill before its live row is visited.
            subject := public.hubuum_legacy_identity(TG_TABLE_NAME, source_row)->'subject';
        END IF;
        IF NEW.op = 'D' THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode = 'principal_extension' THEN
        class_reference := public.hubuum_identity_reference('principal', (source_row->>'id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'principal', 'identity', class_reference->'reference');
    ELSIF layout.mode IN ('definition_history', 'schema_revision', 'schema_history') THEN
        class_reference := public.hubuum_identity_reference('class', (source_row->>'class_id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'resource', 'identity',
            COALESCE(source_row #> '{snapshot,logical_identity,subject,identity}', class_reference->'reference'),
            'version', gen_random_uuid());
    ELSIF layout.family = 'event' THEN
        subject := jsonb_build_object('kind', 'event', 'identity', source_row->'event_id');
    END IF;
    -- Closure changes neither the captured references nor the historical UUID.
    IF TG_OP = 'UPDATE' AND layout.mode IN ('history', 'definition_history', 'schema_history') THEN
        NEW.logical_identity := evidence;
    ELSE
        -- A history snapshot and a refresh of the same immutable version must
        -- retain the sources represented by its payload. A genuinely authored
        -- version has a new UUID and intentionally starts a new ancestry.
        evidence := COALESCE(evidence, source_row->'logical_identity');
        IF (TG_OP = 'INSERT' AND layout.mode = 'history')
            OR subject->>'version' = evidence #>> '{subject,version}' THEN
            SELECT jsonb_object_agg(key, value) INTO restored_sources
            FROM jsonb_each(COALESCE(evidence->'references', '{}'::jsonb))
            WHERE key LIKE '/restore_source_versions/%'
               OR key LIKE '/restore_unknown_source_versions/%';
        END IF;
        NEW.logical_identity := jsonb_build_object('subject', subject, 'references',
            public.hubuum_capture_identity_references(source_row, previous_row, FALSE)
                || COALESCE(restored_sources, '{}'::jsonb));
    END IF;
    RETURN NEW;
END
$function$;
-- End application_reapplication

-- Begin protected_deletion_audit
-- This is an offline writer boundary. Existing signed v1/v2 checkpoints keep
-- their exact bytes; newly audited decisions use v3 with minimum event evidence.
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
-- End protected_deletion_audit

-- Begin task_scheduling
-- Policy and service history survive logical replacement. Worker leases do not.
CREATE TABLE hubuum_control.task_scheduler (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    successful_claims BIGINT NOT NULL DEFAULT 0 CHECK (successful_claims >= 0),
    promoted_claims BIGINT NOT NULL DEFAULT 0 CHECK (promoted_claims >= 0),
    last_promoted_at BIGINT NOT NULL DEFAULT 0 CHECK (last_promoted_at >= 0),
    ordinary_position INTEGER NOT NULL DEFAULT 0 CHECK (ordinary_position >= 0)
);
INSERT INTO hubuum_control.task_scheduler (singleton) VALUES (TRUE);

CREATE TABLE hubuum_control.task_principal_service (
    kind TEXT NOT NULL,
    principal_identity UUID NOT NULL,
    last_served BIGINT NOT NULL DEFAULT 0 CHECK (last_served >= 0),
    PRIMARY KEY (kind, principal_identity)
);

-- Locate a principal's oldest queued task without scanning its backlog. This
-- index is built offline; service history is protected control-plane state.
CREATE INDEX tasks_scheduler_queue ON public.tasks (
    kind, (coalesce((logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
        '00000000-0000-0000-0000-000000000000'::UUID)), created_at, id
) WHERE status='queued'; -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION hubuum_register_task_principal() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
BEGIN
    IF NEW.status='queued' THEN
        INSERT INTO hubuum_control.task_principal_service(kind,principal_identity)
        VALUES (NEW.kind,coalesce((NEW.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            '00000000-0000-0000-0000-000000000000'::UUID)) ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END
$function$;
CREATE TRIGGER task_scheduler_group AFTER INSERT OR UPDATE ON public.tasks
FOR EACH ROW EXECUTE FUNCTION hubuum_register_task_principal();
INSERT INTO hubuum_control.task_principal_service(kind,principal_identity)
SELECT DISTINCT kind,coalesce((logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
    '00000000-0000-0000-0000-000000000000'::UUID) FROM public.tasks WHERE status='queued';

-- Claims inspect occupied slots, not all outstanding reservations. Admission
-- and resident-byte mutations retain their original aggregate checks.
ALTER FUNCTION hubuum_task_capacity_rejection(hubuum_control.task_accounting,BOOLEAN,BOOLEAN,BOOLEAN)
    RENAME TO hubuum_task_capacity_rejection_before_scheduling; -- hubuum-compat: reviewed-offline-function-rename
CREATE FUNCTION hubuum_task_capacity_rejection(candidate hubuum_control.task_accounting,
    check_outstanding BOOLEAN, check_execution BOOLEAN, check_resident BOOLEAN) RETURNS TEXT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE policy JSONB; occupied BIGINT; limit_value BIGINT;
BEGIN
    IF NOT check_execution OR check_outstanding OR check_resident THEN
        RETURN public.hubuum_task_capacity_rejection_before_scheduling(candidate,check_outstanding,check_execution,check_resident);
    END IF;
    SELECT p.policy INTO STRICT policy FROM hubuum_control.task_policy p WHERE singleton;
    SELECT count(*) INTO occupied FROM hubuum_control.task_accounting
        WHERE generation=candidate.generation AND lease_token IS NOT NULL
            AND task_identity<>candidate.task_identity AND internal=candidate.internal;
    IF occupied >= (policy #>> ARRAY[CASE WHEN candidate.internal THEN 'internal' ELSE 'deployment' END,'executing'])::BIGINT THEN
        RETURN CASE WHEN candidate.internal THEN 'task_capacity_internal' ELSE 'task_capacity_deployment' END;
    END IF;
    SELECT (value #>> '{capacity,executing}')::BIGINT INTO limit_value
        FROM jsonb_array_elements(policy->'kinds') WHERE value->>'kind'=candidate.kind;
    SELECT count(*) INTO occupied FROM hubuum_control.task_accounting
        WHERE generation=candidate.generation AND lease_token IS NOT NULL AND task_identity<>candidate.task_identity AND kind=candidate.kind;
    IF occupied >= limit_value THEN RETURN 'task_capacity_kind'; END IF;
    IF candidate.internal THEN RETURN NULL; END IF;
    SELECT count(*) INTO occupied FROM hubuum_control.task_accounting
        WHERE generation=candidate.generation AND lease_token IS NOT NULL AND NOT internal
            AND task_identity<>candidate.task_identity AND principal_identity=candidate.principal_identity;
    IF occupied >= (policy #>> '{principal,executing}')::BIGINT THEN RETURN 'task_capacity_principal'; END IF;
    IF EXISTS (SELECT identity FROM hubuum_control.task_accounting CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE generation=candidate.generation AND lease_token IS NOT NULL AND NOT internal
            AND task_identity<>candidate.task_identity AND identity=ANY(candidate.collection_identities)
        GROUP BY identity HAVING count(*) >= (policy #>> '{collection,executing}')::BIGINT) THEN
        RETURN 'task_capacity_collection';
    END IF;
    RETURN NULL;
END
$function$;

CREATE TABLE hubuum_control.task_workers (
    worker_identity UUID PRIMARY KEY,
    kinds TEXT[] NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    generation BIGINT NOT NULL,
    task_identity UUID,
    lease_token UUID,
    last_lock_wait_us BIGINT NOT NULL DEFAULT 0,
    last_claim_sequence BIGINT NOT NULL DEFAULT 0,
    last_claim_promoted BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX task_workers_claim ON hubuum_control.task_workers (lease_token) WHERE lease_token IS NOT NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX task_accounting_occupied ON hubuum_control.task_accounting (generation) WHERE lease_token IS NOT NULL; -- hubuum-compat: bounded-transactional-index

UPDATE hubuum_control.task_policy SET policy = policy || jsonb_build_object('scheduling', jsonb_build_object(
    'execution_slots',64,'internal_reserved_slots',1,'promotion_interval',8,'overdue_seconds',300,
    'weights',(SELECT jsonb_agg(jsonb_build_object('kind',kind,'weight',1) ORDER BY ordinal)
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) WITH ORDINALITY AS kinds(kind,ordinal))
));

ALTER FUNCTION hubuum_validate_task_policy(JSONB) RENAME TO hubuum_validate_task_admission_policy; -- hubuum-compat: reviewed-offline-function-rename
CREATE FUNCTION hubuum_validate_task_policy(candidate JSONB) RETURNS VOID
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
DECLARE s JSONB; member JSONB; key TEXT; kinds TEXT[]; slots INTEGER; reserved INTEGER;
BEGIN
    PERFORM public.hubuum_validate_task_admission_policy(candidate - 'scheduling');
    s := candidate->'scheduling';
    IF jsonb_typeof(s) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(s)) <> 5 THEN
        RAISE EXCEPTION 'Invalid scheduling policy shape';
    END IF;
    FOREACH key IN ARRAY ARRAY['execution_slots','internal_reserved_slots','promotion_interval','overdue_seconds'] LOOP
        IF jsonb_typeof(s->key) IS DISTINCT FROM 'number' OR (s->>key) !~ '^[1-9][0-9]*$'
            OR (s->>key)::NUMERIC > 604800 THEN RAISE EXCEPTION 'Invalid scheduling limit'; END IF;
    END LOOP;
    slots := (s->>'execution_slots')::INTEGER;
    reserved := (s->>'internal_reserved_slots')::INTEGER;
    IF slots > 1024 OR reserved > slots OR (slots > 1 AND reserved = slots)
        OR (s->>'promotion_interval')::INTEGER NOT BETWEEN 2 AND 1024 THEN
        RAISE EXCEPTION 'Scheduling reservation must leave ordinary capacity; one slot uses shared mode';
    END IF;
    IF jsonb_typeof(s->'weights') IS DISTINCT FROM 'array' OR jsonb_array_length(s->'weights') <> 7 THEN
        RAISE EXCEPTION 'Every task kind requires a scheduling weight';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(s->'weights');
    IF kinds IS DISTINCT FROM ARRAY['backup','export','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
        RAISE EXCEPTION 'Scheduling weights must contain every kind exactly once';
    END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(s->'weights') LOOP
        IF jsonb_typeof(member) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(member)) <> 2
            OR jsonb_typeof(member->'weight') IS DISTINCT FROM 'number' OR (member->>'weight') !~ '^[1-9][0-9]*$'
            OR (member->>'weight')::NUMERIC > 32 THEN RAISE EXCEPTION 'Scheduling weight must be between 1 and 32'; END IF;
    END LOOP;
END
$function$;

CREATE FUNCTION hubuum_task_scheduling_snapshot() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    WITH policy AS MATERIALIZED (SELECT policy->'scheduling' AS settings,generation FROM hubuum_control.task_policy WHERE singleton),
    live AS MATERIALIZED (SELECT w.* FROM hubuum_control.task_workers w JOIN policy p USING(generation) WHERE expires_at > clock_timestamp()),
    pool AS (SELECT least(count(*),(SELECT (settings->>'execution_slots')::BIGINT FROM policy)) AS slots,
        count(*) FILTER (WHERE kinds && ARRAY['reindex','schema_validation']) AS internal,
        count(*) FILTER (WHERE kinds && ARRAY['import','export','backup','remote_call','schema_profiling']) AS ordinary FROM live),
    mode AS (SELECT CASE
        WHEN (settings->>'execution_slots')::INTEGER=1 THEN 'single_slot'
        WHEN slots <= (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_workers'
        WHEN internal < (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_internal_workers'
        WHEN ordinary=0 THEN 'no_ordinary_workers' END AS reason FROM pool CROSS JOIN policy)
    SELECT jsonb_build_object(
        'mode',CASE WHEN reason IS NULL THEN jsonb_build_object('mode','reserved') ELSE jsonb_build_object('mode','shared','reason',reason) END,
        'eligible_slots',slots,'internal_capable_slots',internal,
        'unsupported_kinds',(SELECT coalesce(jsonb_agg(kind),'[]') FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) kind
            WHERE NOT EXISTS (SELECT 1 FROM live WHERE kind=ANY(kinds))),
        'successful_claims',s.successful_claims,'promoted_claims',s.promoted_claims,'ordinary_position',s.ordinary_position)
    FROM hubuum_control.task_scheduler s CROSS JOIN pool CROSS JOIN mode WHERE singleton
$function$;

CREATE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 7
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling'] THEN
        RAISE EXCEPTION 'Invalid worker registration';
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    lock_wait := (extract(epoch FROM clock_timestamp()-started)*1000000)::BIGINT;
    SELECT * INTO STRICT p FROM hubuum_control.task_policy WHERE singleton;
    SELECT * INTO STRICT s FROM hubuum_control.task_scheduler WHERE singleton;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_workers w JOIN hubuum_control.task_accounting a
        ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.worker_identity=worker) THEN RETURN NULL; END IF;
    DELETE FROM hubuum_control.task_workers w WHERE (expires_at <= clock_timestamp() OR generation <> p.generation)
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation);
    INSERT INTO hubuum_control.task_workers(worker_identity,kinds,expires_at,generation,last_lock_wait_us)
        VALUES(worker,supported,clock_timestamp()+lease_ms*interval '1 millisecond',p.generation,
            lock_wait)
        ON CONFLICT(worker_identity) DO UPDATE SET kinds=EXCLUDED.kinds,expires_at=EXCLUDED.expires_at,generation=EXCLUDED.generation,
            task_identity=NULL,lease_token=NULL,last_lock_wait_us=EXCLUDED.last_lock_wait_us;
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) WITH ORDINALITY AS kinds(kind,ordinal)
        JOIN jsonb_array_elements(settings->'weights') w ON w->>'kind'=kind
        CROSS JOIN LATERAL generate_series(1,(w->>'weight')::INTEGER) weight_slot;
    pos := s.ordinary_position % cardinality(rotation);
    promote := s.successful_claims+1-s.last_promoted_at >= (settings->>'promotion_interval')::BIGINT;
    overdue_before := (clock_timestamp() AT TIME ZONE 'UTC')-(settings->>'overdue_seconds')::INTEGER*interval '1 second';
    IF promote THEN
        -- The existing status/created_at index proves absence cheaply. A due
        -- promotion must not force every ordinary poll to inspect all heads
        -- while the queue is still young. Eligibility is checked below.
        SELECT coalesce(min(created_at)<=overdue_before,FALSE) INTO promote
            FROM public.tasks WHERE status='queued';
    END IF;
    WITH occupied AS MATERIALIZED (
        SELECT * FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL
    ), totals AS (SELECT count(*) FILTER (WHERE internal) AS internal,
        count(*) FILTER (WHERE NOT internal) AS ordinary FROM occupied),
    principals AS (SELECT principal_identity,count(*) AS used FROM occupied WHERE NOT internal GROUP BY principal_identity),
    kinds AS (SELECT kind,count(*) AS used FROM occupied GROUP BY kind),
    collections AS (SELECT identity FROM occupied CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE NOT internal GROUP BY identity HAVING count(*) >= (p.policy #>> '{collection,executing}')::BIGINT),
    distances AS (SELECT kind,min((ordinal-1-pos+cardinality(rotation)) % cardinality(rotation)) AS distance
        FROM unnest(rotation) WITH ORDINALITY AS kinds(kind,ordinal) GROUP BY kind),
    groups AS NOT MATERIALIZED (
        SELECT service.*,d.distance,
            CASE WHEN promote THEN 0 ELSE d.distance END AS lane_distance,
            CASE WHEN promote THEN 0 ELSE service.last_served END AS lane_served
        FROM hubuum_control.task_principal_service service
        JOIN distances d USING(kind) CROSS JOIN totals
        LEFT JOIN principals ON principals.principal_identity=service.principal_identity
        LEFT JOIN kinds ON kinds.kind=service.kind
        JOIN jsonb_array_elements(p.policy->'kinds') limits ON limits->>'kind'=service.kind
        WHERE service.kind=ANY(supported)
        AND coalesce(kinds.used,0) < (limits #>> '{capacity,executing}')::BIGINT
        AND ((service.kind IN ('reindex','schema_validation') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
                    '00000000-0000-0000-0000-000000000000'::UUID)=g.principal_identity
                -- Keep eligibility as a per-row lookup so LIMIT can stop the
                -- ordered queue index. A join can sort the entire backlog first.
                AND (SELECT a.identity_resolved AND a.lease_token IS NULL
                    AND a.cumulative_input_bytes::NUMERIC+a.resident_input_bytes <= (p.policy->>'cumulative_input_bytes_per_task')::BIGINT
                    AND (a.internal OR NOT EXISTS (SELECT 1 FROM collections c WHERE c.identity=ANY(a.collection_identities)))
                    FROM hubuum_control.task_accounting a WHERE a.task_id=t.id AND a.generation=p.generation)
            ORDER BY t.created_at,t.id FOR UPDATE OF t SKIP LOCKED LIMIT 1
        ) candidate
    CROSS JOIN LATERAL (SELECT promote AND candidate.created_at <= overdue_before AS promoted) promotion
    -- Preserve the sorted group prefix so ordinary claims can stop after the
    -- first eligible service-history tie. Promotion compares every queue head
    -- by age instead: both prefix keys are zero on those turns.
    ORDER BY g.lane_distance,g.lane_served,promotion.promoted DESC,
        CASE WHEN promotion.promoted THEN candidate.created_at END,CASE WHEN promotion.promoted THEN candidate.id END,
        g.distance,g.last_served,candidate.created_at,candidate.id LIMIT 1;
    IF NOT FOUND THEN RETURN NULL; END IF;
    UPDATE hubuum_control.task_scheduler SET successful_claims=successful_claims+1,
        promoted_claims=promoted_claims+CASE WHEN selected.promoted THEN 1 ELSE 0 END,
        last_promoted_at=CASE WHEN selected.promoted THEN successful_claims+1 ELSE last_promoted_at END,
        ordinary_position=CASE WHEN selected.promoted THEN ordinary_position ELSE (pos+selected.distance+1) % cardinality(rotation) END WHERE singleton;
    INSERT INTO hubuum_control.task_principal_service VALUES(selected.kind,selected.principal,s.successful_claims+1)
        ON CONFLICT(kind,principal_identity) DO UPDATE SET last_served=EXCLUDED.last_served;
    UPDATE hubuum_control.task_workers SET last_claim_sequence=s.successful_claims+1,last_claim_promoted=selected.promoted,
        task_identity=(SELECT task_identity FROM hubuum_control.task_accounting WHERE task_id=selected.id AND generation=p.generation)
        WHERE worker_identity=worker;
    RETURN selected.id;
END
$function$;

-- The selected pending slot binds to the task's token in the same statement
-- that acquires execution. Failed updates roll back selection and registration.
CREATE FUNCTION hubuum_renew_task_worker() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
BEGIN
    IF NEW.lease_token IS NOT NULL AND NEW.lease_expires_at IS DISTINCT FROM OLD.lease_expires_at THEN
        UPDATE hubuum_control.task_workers SET expires_at=NEW.lease_expires_at AT TIME ZONE 'UTC',lease_token=NEW.lease_token
        WHERE (lease_token IS NULL OR lease_token=NEW.lease_token) AND task_identity=(NEW.logical_identity #>> '{subject,identity,identity}')::UUID;
    END IF;
    RETURN NULL;
END
$function$;
CREATE TRIGGER task_worker_heartbeat AFTER UPDATE ON tasks FOR EACH ROW EXECUTE FUNCTION hubuum_renew_task_worker();

ALTER FUNCTION hubuum_task_capacity_snapshot() RENAME TO hubuum_task_capacity_snapshot_without_scheduling; -- hubuum-compat: reviewed-offline-function-rename
CREATE FUNCTION hubuum_task_capacity_snapshot() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    SELECT public.hubuum_task_capacity_snapshot_without_scheduling() || jsonb_build_object('scheduling',public.hubuum_task_scheduling_snapshot())
$function$;

-- The generation join already fences old worker leases during replay. Remove
-- them as part of the same restore transaction, preserving service history.
ALTER FUNCTION hubuum_reconcile_task_capacity() RENAME TO hubuum_reconcile_task_capacity_without_scheduling; -- hubuum-compat: reviewed-offline-function-rename
CREATE FUNCTION hubuum_reconcile_task_capacity() RETURNS VOID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
BEGIN
    PERFORM public.hubuum_reconcile_task_capacity_without_scheduling();
    DELETE FROM hubuum_control.task_workers;
END
$function$;

REVOKE ALL ON TABLE hubuum_control.task_scheduler,hubuum_control.task_principal_service,hubuum_control.task_workers FROM PUBLIC;
REVOKE ALL ON FUNCTION hubuum_schedule_task(UUID,TEXT[],BIGINT),
    hubuum_task_scheduling_snapshot(),hubuum_task_capacity_snapshot(),hubuum_renew_task_worker(),hubuum_reconcile_task_capacity(),
    hubuum_register_task_principal(),
    hubuum_task_capacity_rejection(hubuum_control.task_accounting,BOOLEAN,BOOLEAN,BOOLEAN) FROM PUBLIC;
-- End task_scheduling

-- Begin task_retention
-- Protected cleanup calls these invoker triggers from a pg_catalog-only
-- capability. Resolve their existing unqualified application tables explicitly;
-- keep temporary schemas last so they cannot shadow the protected relations.
ALTER FUNCTION public.hubuum_guard_artifact_attempt() SET search_path = pg_catalog, public, pg_temp;
ALTER FUNCTION public.hubuum_guard_artifact_chunk() SET search_path = pg_catalog, public, pg_temp;

-- This authority is deliberately outside the logical restore replacement set.
-- Runtime access is restricted to the operation-shaped functions below.
CREATE TABLE hubuum_control.task_retention_control (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
    hold_release_revision BIGINT NOT NULL DEFAULT 0 CHECK (hold_release_revision >= 0 AND hold_release_revision <= revision),
    activation JSONB NOT NULL DEFAULT '{"state":"disabled"}',
    receipt_expiry_floor TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01 UTC',
    current_policy_revision BIGINT,
    receipt_count INTEGER NOT NULL DEFAULT 0 CHECK (receipt_count BETWEEN 0 AND 16384),
    receipt_bytes BIGINT NOT NULL DEFAULT 0 CHECK (receipt_bytes BETWEEN 0 AND 12582912),
    retention_bytes BIGINT NOT NULL DEFAULT 0 CHECK (retention_bytes BETWEEN 0 AND 4194304),
    reapplied_incarnation UUID,
    reapplied_revision BIGINT,
    CHECK ((reapplied_incarnation IS NULL) = (reapplied_revision IS NULL))
);
INSERT INTO hubuum_control.task_retention_control (id) VALUES (1);

CREATE TABLE hubuum_control.task_retention_policies (
    revision BIGINT PRIMARY KEY CHECK (revision >= 0),
    material JSONB NOT NULL,
    encoded_bytes INTEGER NOT NULL CHECK (encoded_bytes > 0)
);
INSERT INTO hubuum_control.task_retention_policies(revision,material,encoded_bytes)
    SELECT 0, policy::jsonb, octet_length(policy) FROM (VALUES
    ('{"revision":0,"deduplication_after_terminal_secs":604800,"details_after_terminal_secs":null,"pending_protection_timeout_secs":300,"max_receipts":16384,"max_receipt_bytes":12582912,"cleanup_budget":{"max_rows":1000,"max_bytes":16777216}}')) initial(policy);
UPDATE hubuum_control.task_retention_control SET current_policy_revision=0,
    retention_bytes=(SELECT octet_length(jsonb_build_object('policies',jsonb_build_object('0',material),'holds','{}'::jsonb,'purge_batches','{}'::jsonb)::text) FROM hubuum_control.task_retention_policies WHERE revision=0) WHERE id=1;
CREATE TABLE hubuum_control.task_receipts (
    task_identity UUID PRIMARY KEY CHECK (task_identity <> '00000000-0000-0000-0000-000000000000'),
    principal_identity UUID NOT NULL CHECK (principal_identity <> '00000000-0000-0000-0000-000000000000'),
    protected_key TEXT NOT NULL CHECK (protected_key ~ '^[0-9a-f]{64}$'),
    generation UUID NOT NULL UNIQUE CHECK (generation <> '00000000-0000-0000-0000-000000000000'),
    material JSONB NOT NULL,
    encoded_bytes INTEGER NOT NULL CHECK (encoded_bytes BETWEEN 1 AND 1024),
    expires_at TIMESTAMPTZ,
    UNIQUE (principal_identity, protected_key)
);
CREATE INDEX task_receipts_expiry ON hubuum_control.task_receipts (expires_at, task_identity)
    WHERE expires_at IS NOT NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX task_receipts_recovery ON hubuum_control.task_receipts(task_identity)
    WHERE material #>> '{outcome,state}'='may_execute'; -- hubuum-compat: bounded-transactional-index
CREATE TABLE hubuum_control.task_retention_holds (
    id UUID PRIMARY KEY,
    task_identity UUID NOT NULL,
    material JSONB NOT NULL,
    encoded_bytes INTEGER NOT NULL CHECK (encoded_bytes > 0)
);
CREATE INDEX task_retention_holds_task ON hubuum_control.task_retention_holds (task_identity); -- hubuum-compat: bounded-transactional-index
CREATE TABLE hubuum_control.task_purge_batches (
    id UUID PRIMARY KEY,
    last_attempted_at TIMESTAMPTZ,
    material JSONB NOT NULL,
    encoded_bytes INTEGER NOT NULL CHECK (encoded_bytes > 0)
);
CREATE TABLE hubuum_control.task_purge_targets (
    task_identity UUID NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('task_details','expired_outputs')),
    batch_id UUID NOT NULL REFERENCES hubuum_control.task_purge_batches(id) ON DELETE RESTRICT,
    PRIMARY KEY(task_identity,scope)
);
CREATE INDEX task_purge_targets_batch ON hubuum_control.task_purge_targets (batch_id); -- hubuum-compat: bounded-transactional-index
REVOKE ALL ON hubuum_control.task_retention_control, hubuum_control.task_retention_policies,
    hubuum_control.task_receipts, hubuum_control.task_retention_holds,
    hubuum_control.task_purge_batches, hubuum_control.task_purge_targets FROM PUBLIC;

-- Replaceable admission bookkeeping is not part of signed receipt material.
ALTER TABLE public.tasks ADD COLUMN receipt_generation UUID;
ALTER TABLE public.tasks ADD COLUMN receipt_incarnation UUID;
ALTER TABLE public.tasks ADD COLUMN receipt_created_revision BIGINT;
ALTER TABLE public.tasks ADD COLUMN receipt_protection_deadline TIMESTAMP;
ALTER TABLE public.tasks ADD COLUMN receipt_checkpoint TEXT;
ALTER TABLE public.tasks ADD COLUMN receipt_legacy BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE public.tasks ADD COLUMN admission_event JSONB;
ALTER TABLE public.tasks ADD COLUMN retention_policy_revision BIGINT;
ALTER TABLE public.tasks ADD COLUMN detail_expires_at TIMESTAMP;
ALTER TABLE public.tasks ADD COLUMN details_purge_pending BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE public.tasks ADD COLUMN recovery_unavailable BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE public.tasks ADD CONSTRAINT task_receipt_admission_pair CHECK (
    ((receipt_generation IS NULL AND receipt_incarnation IS NULL AND receipt_created_revision IS NULL
       AND receipt_protection_deadline IS NULL AND receipt_checkpoint IS NULL)
     OR (receipt_generation IS NOT NULL AND receipt_incarnation IS NOT NULL
       AND receipt_created_revision > 0 AND receipt_protection_deadline IS NOT NULL
       AND (receipt_checkpoint IS NULL OR receipt_checkpoint ~ '^[0-9a-f]{64}$'))) IS TRUE
) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT task_receipt_admission_pair;
ALTER TABLE public.tasks DROP CONSTRAINT tasks_submitted_by_idempotency_key_key; -- hubuum-compat: reviewed-offline-drop
CREATE UNIQUE INDEX task_legacy_submission_key ON public.tasks (submitted_by, idempotency_key)
    WHERE receipt_generation IS NULL AND idempotency_key IS NOT NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX task_retention_eligible ON public.tasks (detail_expires_at, id)
    WHERE detail_expires_at IS NOT NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX task_stable_identity ON public.tasks ((logical_identity #>> '{subject,identity,identity}')); -- hubuum-compat: bounded-transactional-index
CREATE INDEX task_claim_order ON public.tasks (status, kind, created_at, id); -- hubuum-compat: bounded-transactional-index
CREATE INDEX import_task_results_purge ON public.import_task_results (task_id, id); -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION public.hubuum_task_retention_read() RETURNS JSONB
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT jsonb_build_object('revision', c.revision, 'activation', c.activation,
       'receipt_expiry_floor', c.receipt_expiry_floor, 'policy', p.material,
       'receipt_count', c.receipt_count, 'receipt_bytes', c.receipt_bytes,
       'retention_bytes', c.retention_bytes,
       'lineage', d.material->'lineage', 'epoch', d.material->'epoch')
    FROM hubuum_control.task_retention_control c
    CROSS JOIN hubuum_control.deletion_authority d
    LEFT JOIN hubuum_control.task_retention_policies p ON p.revision=c.current_policy_revision
    WHERE c.id=1 AND d.id=1
$$;
REVOKE ALL ON FUNCTION public.hubuum_task_retention_read() FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_retention_lock() RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Deletion authority is unavailable'; END IF;
    PERFORM 1 FROM hubuum_control.task_retention_control WHERE id=1 FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Task retention authority is unavailable'; END IF;
    RETURN public.hubuum_task_retention_read();
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_retention_lock() FROM PUBLIC;

-- Activation changes only its exact task row. Shared control locks keep the
-- generation, policy and recovery authority stable without serializing unrelated
-- activations. Receipt/retention mutations retain the exclusive control lock.
CREATE FUNCTION public.hubuum_task_admission_lock() RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Deletion authority is unavailable'; END IF;
    PERFORM 1 FROM hubuum_control.task_retention_control WHERE id=1 FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Task retention authority is unavailable'; END IF;
    RETURN public.hubuum_task_retention_read();
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_admission_lock() FROM PUBLIC;

-- Called under the retention lock before ordinary artifact locks. Published
-- task results require protected purge; abandoned staging retains its existing
-- lease-fenced cleanup path without bypassing a newly committed hold.
CREATE FUNCTION public.hubuum_task_artifact_cleanup_allowed(artifact UUID) RETURNS BOOLEAN
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT c.activation->>'state'='disabled' OR NOT EXISTS (
        SELECT 1 FROM public.artifact_attempts a JOIN public.artifact_task_owners o USING(artifact_id)
        WHERE a.artifact_id=artifact AND (a.manifest_sha256 IS NOT NULL OR EXISTS (
            SELECT 1 FROM hubuum_control.task_retention_holds h WHERE h.task_identity=o.task_identity
            AND h.material->>'released_at' IS NULL
            AND (h.material->>'expires_at' IS NULL OR (h.material->>'expires_at')::timestamptz>clock_timestamp()))))
    FROM hubuum_control.task_retention_control c WHERE c.id=1
$$;
REVOKE ALL ON FUNCTION public.hubuum_task_artifact_cleanup_allowed(UUID) FROM PUBLIC;

-- Complete snapshots cross the adapter boundary as JSON text. Avoid rebuilding
-- their stored JSONB records into multiple nested binary trees.
CREATE FUNCTION public.hubuum_task_control_read() RETURNS JSON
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
REVOKE ALL ON FUNCTION public.hubuum_task_control_read() FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_control_capture() RETURNS JSON
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $$
    WITH position AS MATERIALIZED (SELECT pg_current_wal_insert_lsn() AS lsn)
    SELECT json_build_object('task_control',public.hubuum_task_control_read(),
        'deletion',d.material,'application',public.hubuum_application_control_read(),
        'system_identifier',(pg_control_system()).system_identifier::text,
        'wal_file',pg_walfile_name(position.lsn),'lsn',position.lsn::text,
        'task_reapplication',CASE WHEN c.reapplied_revision<=c.revision AND c.reapplied_incarnation=a.incarnation
           THEN json_build_object('incarnation',c.reapplied_incarnation,'task_revision',c.reapplied_revision) END)
    FROM hubuum_control.deletion_authority d CROSS JOIN hubuum_control.task_retention_control c
    CROSS JOIN hubuum_control.application_control a CROSS JOIN position
    WHERE d.id=1 AND c.id=1 AND a.id=1
$$;
REVOKE ALL ON FUNCTION public.hubuum_task_control_capture() FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_receipt_read(owner UUID, protected_key TEXT) RETURNS JSONB
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT material FROM hubuum_control.task_receipts
    WHERE principal_identity=owner AND task_receipts.protected_key=$2
$$;
REVOKE ALL ON FUNCTION public.hubuum_task_receipt_read(UUID, TEXT) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_receipt_for_task(task UUID) RETURNS JSONB
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT material FROM hubuum_control.task_receipts WHERE task_identity=task
$$;
REVOKE ALL ON FUNCTION public.hubuum_task_receipt_for_task(UUID) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_details_visible(task INTEGER) RETURNS BOOLEAN
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT EXISTS (SELECT 1 FROM public.tasks t WHERE t.id=task AND NOT t.details_purge_pending AND NOT t.recovery_unavailable
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_purge_targets p
            WHERE p.scope='task_details' AND p.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid))
$$;
REVOKE ALL ON FUNCTION public.hubuum_task_details_visible(INTEGER) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_outputs_visible(task INTEGER) RETURNS BOOLEAN
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT public.hubuum_task_details_visible(task) AND NOT EXISTS (
        SELECT 1 FROM hubuum_control.task_purge_targets p JOIN public.tasks t
          ON p.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid
        WHERE t.id=task AND p.scope='expired_outputs')
$$;
REVOKE ALL ON FUNCTION public.hubuum_task_outputs_visible(INTEGER) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_admission_allowed(task INTEGER) RETURNS BOOLEAN
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT EXISTS (SELECT 1 FROM public.tasks t CROSS JOIN hubuum_control.application_control a
        CROSS JOIN hubuum_control.task_retention_control c
        WHERE t.id=task AND a.id=1 AND c.id=1 AND public.hubuum_task_details_visible(t.id)
        AND ((t.receipt_generation IS NULL AND (t.idempotency_key IS NULL OR c.activation->>'state'='disabled'))
          OR (t.receipt_checkpoint IS NOT NULL AND c.activation->>'state'='protected'
            AND t.receipt_incarnation=a.incarnation AND EXISTS (
                SELECT 1 FROM hubuum_control.task_receipts r
                WHERE r.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid
                  AND r.generation=t.receipt_generation
                  AND r.material #>> '{outcome,state}'='may_execute'))))
$$;
REVOKE ALL ON FUNCTION public.hubuum_task_admission_allowed(INTEGER) FROM PUBLIC;

CREATE FUNCTION public.hubuum_guard_task_detail_write() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE task INTEGER; parent public.tasks;
BEGIN
    IF current_setting('hubuum.restore_identities', TRUE) IS NOT DISTINCT FROM 'on'
       AND pg_has_role(session_user, current_user, 'MEMBER') THEN RETURN NEW; END IF;
    task := (to_jsonb(NEW)->>CASE WHEN TG_TABLE_NAME='class_computation_state' THEN 'active_task_id' ELSE 'task_id' END)::INTEGER;
    IF task IS NULL THEN RETURN NEW; END IF;
    -- Purge preparation and removal both take FOR UPDATE on the parent.
    -- KEY SHARE excludes those operations without blocking cancellation or
    -- lease renewal while an import still holds uncommitted child receipts.
    SELECT * INTO parent FROM public.tasks WHERE id=task FOR KEY SHARE;
    IF NOT FOUND OR parent.details_purge_pending OR NOT public.hubuum_task_details_visible(task)
       OR (TG_TABLE_NAME IN ('export_task_outputs','backup_task_outputs','schema_profile_outputs')
           AND NOT public.hubuum_task_outputs_visible(task)) THEN
        RAISE EXCEPTION 'Task detail retention prevents new references' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_guard_task_detail_write() FROM PUBLIC;
CREATE TRIGGER task_retention_guard BEFORE INSERT OR UPDATE ON public.import_task_results
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_guard_task_detail_write();
CREATE TRIGGER task_retention_guard BEFORE INSERT OR UPDATE ON public.export_task_outputs
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_guard_task_detail_write();
CREATE TRIGGER task_retention_guard BEFORE INSERT OR UPDATE ON public.backup_task_outputs
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_guard_task_detail_write();
CREATE TRIGGER task_retention_guard BEFORE INSERT OR UPDATE ON public.schema_profile_outputs
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_guard_task_detail_write();
CREATE TRIGGER task_retention_guard BEFORE INSERT OR UPDATE ON public.remote_call_results
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_guard_task_detail_write();
CREATE TRIGGER task_retention_guard BEFORE INSERT OR UPDATE ON public.schema_validation_work
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_guard_task_detail_write();
CREATE TRIGGER task_retention_guard BEFORE INSERT OR UPDATE ON public.schema_impact_findings
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_guard_task_detail_write();
CREATE TRIGGER task_retention_guard BEFORE INSERT OR UPDATE ON public.schema_repair_reports
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_guard_task_detail_write();
CREATE TRIGGER task_retention_guard BEFORE INSERT OR UPDATE OF active_task_id ON public.class_computation_state
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_guard_task_detail_write();

CREATE FUNCTION public.hubuum_task_receipt_admit(task INTEGER, expected_revision BIGINT,
    canonical TEXT, key_fingerprint TEXT) RETURNS BOOLEAN
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE c hubuum_control.task_retention_control; t public.tasks; policy JSONB;
    r JSONB := canonical::jsonb; bytes INTEGER := octet_length(canonical);
    identity UUID; owner UUID; generation UUID; image UUID;
BEGIN
    PERFORM public.hubuum_task_retention_lock();
    SELECT * INTO STRICT c FROM hubuum_control.task_retention_control WHERE id=1;
    IF c.revision<>expected_revision OR c.activation->>'state'<>'protected'
       OR c.activation->>'key_fingerprint' IS DISTINCT FROM key_fingerprint THEN
        RAISE EXCEPTION 'Task receipt authority changed or is unavailable' USING ERRCODE='40001';
    END IF;
    SELECT * INTO STRICT t FROM public.tasks WHERE id=task FOR UPDATE;
    SELECT incarnation INTO STRICT image FROM hubuum_control.application_control WHERE id=1;
    SELECT material INTO STRICT policy FROM hubuum_control.task_retention_policies WHERE revision=c.current_policy_revision;
    identity := (r #>> '{ticket,receipt,task}')::uuid;
    owner := (r #>> '{ticket,receipt,submission,principal}')::uuid;
    generation := (r #>> '{ticket,receipt,generation}')::uuid;
    IF (bytes BETWEEN 1 AND 1024 AND t.status='queued' AND t.receipt_generation IS NULL
        AND t.lease_token IS NULL AND NOT t.details_purge_pending
        AND r->>'kind'=t.kind AND r #>> '{outcome,state}'='may_execute'
        AND identity::text=t.logical_identity #>> '{subject,identity,identity}'
        AND owner::text=t.logical_identity #>> '{references,/submitted_by,reference,identity}'
        AND (r #>> '{ticket,created_revision}')::bigint=c.revision+1
        AND (r #>> '{ticket,admitted_incarnation}')::uuid=image
        AND (r->>'policy_revision')::bigint=c.current_policy_revision
        AND (r->>'window_secs')::bigint=(policy->>'deduplication_after_terminal_secs')::bigint
        AND r->'details_after_terminal_secs' IS NOT DISTINCT FROM policy->'details_after_terminal_secs'
        AND (r->>'admitted_at')::timestamptz=t.created_at AT TIME ZONE 'UTC'
        AND (r #>> '{ticket,protection_deadline}')::timestamptz=
            (t.created_at AT TIME ZONE 'UTC') + make_interval(secs=>(policy->>'pending_protection_timeout_secs')::double precision)
        AND r->'fingerprint'->>'version'='canonical_v1'
        AND r->'fingerprint'->>'digest' ~ '^[0-9a-f]{64}$') IS NOT TRUE THEN
        RAISE EXCEPTION 'Task receipt does not match the exact pending task admission' USING ERRCODE='23514';
    END IF;
    -- Reserve each complete record envelope, including list framing, so a
    -- terminal/failure settlement never requires new receipt capacity.
    IF c.receipt_count >= (policy->>'max_receipts')::integer
       OR 2+(c.receipt_count::bigint+1)*1025 > (policy->>'max_receipt_bytes')::bigint THEN
        RAISE EXCEPTION 'Task receipt capacity is exhausted' USING ERRCODE='53100';
    END IF;
    INSERT INTO hubuum_control.task_receipts(task_identity,principal_identity,protected_key,generation,material,encoded_bytes)
        VALUES(identity,owner,r #>> '{ticket,receipt,submission,protected_key}',generation,r,bytes);
    UPDATE hubuum_control.task_retention_control SET revision=revision+1,
        receipt_count=receipt_count+1,receipt_bytes=receipt_bytes+bytes WHERE id=1;
    UPDATE public.tasks SET receipt_generation=generation,receipt_incarnation=image,
        receipt_created_revision=c.revision+1,
        receipt_protection_deadline=(r #>> '{ticket,protection_deadline}')::timestamptz AT TIME ZONE 'UTC',
        retention_policy_revision=c.current_policy_revision,idempotency_key=NULL WHERE id=task;
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_receipt_admit(INTEGER, BIGINT, TEXT, TEXT) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_receipt_settle(task INTEGER, expected_revision BIGINT, canonical TEXT)
RETURNS BOOLEAN LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE c hubuum_control.task_retention_control; t public.tasks; previous hubuum_control.task_receipts;
    next JSONB := canonical::jsonb; bytes INTEGER := octet_length(canonical); expiry TIMESTAMPTZ;
BEGIN
    PERFORM public.hubuum_task_retention_lock();
    SELECT * INTO STRICT c FROM hubuum_control.task_retention_control WHERE id=1;
    IF c.revision<>expected_revision THEN RAISE EXCEPTION 'Task receipt authority changed' USING ERRCODE='40001'; END IF;
    SELECT * INTO STRICT t FROM public.tasks WHERE id=task FOR UPDATE;
    SELECT * INTO STRICT previous FROM hubuum_control.task_receipts
        WHERE task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid;
    IF previous.material=next THEN RETURN FALSE; END IF;
    IF (bytes BETWEEN 1 AND 1024 AND previous.generation=t.receipt_generation
        AND (previous.material-'outcome')=(next-'outcome')
        AND previous.material #>> '{outcome,state}'='may_execute'
        AND next #>> '{outcome,state}'='terminal'
        AND t.status IN ('succeeded','partially_succeeded','failed','cancelled')
        AND next #>> '{outcome,status}'=t.status
        AND (next #>> '{outcome,finished_at}')::timestamptz=t.finished_at AT TIME ZONE 'UTC'
        AND ((t.kind<>'remote_call' AND next #>> '{outcome,remote_side_effect}' IS NULL)
          OR (t.kind='remote_call' AND next #>> '{outcome,remote_side_effect}'=CASE WHEN t.remote_dispatched_at IS NOT NULL THEN 'possibly_sent' WHEN t.execution_deadline_at IS NOT NULL THEN 'not_sent' ELSE 'legacy_unknown' END))) IS NOT TRUE THEN
        RAISE EXCEPTION 'Task receipt settlement does not match the immutable terminal outcome' USING ERRCODE='23514';
    END IF;
    expiry := (next #>> '{outcome,finished_at}')::timestamptz + make_interval(secs=>(next->>'window_secs')::double precision);
    UPDATE hubuum_control.task_receipts SET material=next,encoded_bytes=bytes,expires_at=expiry
        WHERE task_identity=previous.task_identity;
    UPDATE hubuum_control.task_retention_control SET revision=revision+1,
        receipt_bytes=receipt_bytes-previous.encoded_bytes+bytes WHERE id=1;
    UPDATE public.tasks SET detail_expires_at=CASE WHEN next->>'details_after_terminal_secs' IS NULL THEN NULL ELSE
        t.finished_at+make_interval(secs=>(next->>'details_after_terminal_secs')::double precision) END
        WHERE id=task;
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_receipt_settle(INTEGER, BIGINT, TEXT) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_receipt_activate(task INTEGER, generation UUID, image UUID,
    created_revision BIGINT, covered_revision BIGINT, lineage UUID, epoch UUID, checkpoint TEXT)
RETURNS BOOLEAN LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE c hubuum_control.task_retention_control; t public.tasks; authority JSONB; receipt JSONB;
BEGIN
    PERFORM public.hubuum_task_admission_lock();
    SELECT * INTO STRICT c FROM hubuum_control.task_retention_control WHERE id=1;
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1;
    SELECT * INTO STRICT t FROM public.tasks WHERE id=task FOR UPDATE;
    SELECT material INTO receipt FROM hubuum_control.task_receipts
        WHERE task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid
          AND task_receipts.generation=$2;
    IF (c.activation->>'state' IN ('backfilling','protected') AND receipt IS NOT NULL
        AND t.receipt_generation=$2 AND t.receipt_incarnation=image
        AND t.receipt_created_revision=created_revision AND covered_revision>=created_revision
        AND covered_revision<=c.revision AND authority->>'lineage'=lineage::text
        AND authority->>'epoch'=epoch::text AND checkpoint ~ '^[0-9a-f]{64}$'
        AND EXISTS (SELECT 1 FROM hubuum_control.application_control a WHERE a.id=1 AND a.incarnation=image)
        AND public.hubuum_deletion_exposure_allowed()) IS NOT TRUE THEN
        RAISE EXCEPTION 'Task admission generation is no longer activatable' USING ERRCODE='40001';
    END IF;
    IF t.receipt_checkpoint IS NOT NULL THEN RETURN FALSE; END IF;
    IF receipt #>> '{outcome,state}' IS DISTINCT FROM 'may_execute'
       OR NOT (t.status='queued' OR (t.receipt_legacy AND t.status IN ('validating','running'))) THEN
        RAISE EXCEPTION 'Task admission already settled without activation' USING ERRCODE='23514';
    END IF;
    IF t.receipt_protection_deadline <= clock_timestamp() AT TIME ZONE 'UTC' THEN
        RAISE EXCEPTION 'Task admission protection deadline expired' USING ERRCODE='23514';
    END IF;
    UPDATE public.tasks SET receipt_checkpoint=checkpoint WHERE id=task;
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_receipt_activate(INTEGER, UUID, UUID, BIGINT, BIGINT, UUID, UUID, TEXT) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_rotate_application_for_restore()
RETURNS BOOLEAN LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority JSONB; empty_authority BOOLEAN; task_activation JSONB;
BEGIN
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE;
    UPDATE hubuum_control.deletion_authority SET material=material WHERE id=1;
    SELECT activation INTO STRICT task_activation FROM hubuum_control.task_retention_control WHERE id=1 FOR UPDATE;
    UPDATE hubuum_control.task_retention_control SET reapplied_incarnation=NULL,reapplied_revision=NULL WHERE id=1;
    empty_authority := authority->'intents'='{}'::jsonb AND task_activation->>'state'='disabled';
    UPDATE hubuum_control.application_control SET incarnation=gen_random_uuid(),archive_dataset=gen_random_uuid(),reapplication_revision=NULL,
        released_revision=CASE WHEN empty_authority THEN (authority->>'revision')::bigint END,
        checkpoint=NULL,pending_restore=NOT empty_authority WHERE id=1;
    RETURN empty_authority;
END $$;

CREATE FUNCTION public.hubuum_pin_task_retention_policy() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE policy JSONB;
BEGIN
    IF current_setting('hubuum.restore_identities',TRUE) IS NOT DISTINCT FROM 'on'
       AND pg_has_role(session_user,current_user,'MEMBER') THEN RETURN NEW; END IF;
    IF TG_OP='INSERT' AND NEW.retention_policy_revision IS NULL THEN
        SELECT current_policy_revision INTO NEW.retention_policy_revision
          FROM hubuum_control.task_retention_control WHERE id=1 AND activation->>'state'='protected';
    END IF;
    IF NEW.finished_at IS NOT NULL AND NEW.retention_policy_revision IS NOT NULL THEN
        SELECT material INTO STRICT policy FROM hubuum_control.task_retention_policies WHERE revision=NEW.retention_policy_revision;
        NEW.detail_expires_at := CASE WHEN policy->>'details_after_terminal_secs' IS NULL THEN NULL ELSE
            NEW.finished_at+make_interval(secs=>(policy->>'details_after_terminal_secs')::double precision) END;
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_pin_task_retention_policy() FROM PUBLIC;
CREATE TRIGGER task_retention_policy BEFORE INSERT OR UPDATE OF finished_at ON public.tasks
    FOR EACH ROW EXECUTE FUNCTION public.hubuum_pin_task_retention_policy();

CREATE FUNCTION public.hubuum_task_receipts_expired(batch_limit INTEGER) RETURNS SETOF JSONB
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF batch_limit<1 OR batch_limit>1000 THEN RAISE EXCEPTION 'Invalid receipt expiry batch bound'; END IF;
    RETURN QUERY SELECT material FROM hubuum_control.task_receipts
       WHERE expires_at<=clock_timestamp() ORDER BY expires_at,task_identity LIMIT batch_limit;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_receipts_expired(INTEGER) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_admissions_pending(batch_limit INTEGER) RETURNS SETOF JSONB
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF batch_limit<1 OR batch_limit>64 THEN RAISE EXCEPTION 'Invalid pending admission batch bound'; END IF;
    RETURN QUERY SELECT r.material->'ticket' FROM hubuum_control.task_receipts r
       JOIN public.tasks t ON t.receipt_generation=r.generation
       JOIN hubuum_control.application_control a ON a.id=1 AND a.incarnation=t.receipt_incarnation
       WHERE t.receipt_checkpoint IS NULL AND r.material #>> '{outcome,state}'='may_execute'
         AND t.status IN ('queued','validating','running')
         AND t.receipt_protection_deadline>clock_timestamp() AT TIME ZONE 'UTC'
       ORDER BY r.principal_identity,r.protected_key LIMIT batch_limit;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_admissions_pending(INTEGER) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_receipts_expire(selected_revision BIGINT, expiry_floor TIMESTAMPTZ,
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
REVOKE ALL ON FUNCTION public.hubuum_task_receipts_expire(BIGINT, TIMESTAMPTZ, JSONB, BIGINT, UUID, UUID) FROM PUBLIC;

-- Child attachment guards pin the parent row. Cleanup deliberately uses a fresh
-- READ COMMITTED view after that pin; an inherited historical snapshot cannot
-- establish absence of a child which committed while the parent was locked.
CREATE FUNCTION public.hubuum_task_purge_block(task UUID, scope TEXT, cutoff TIMESTAMPTZ)
RETURNS TEXT LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE t public.tasks;
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.task_retention_holds h WHERE h.task_identity=task
        AND h.material->>'released_at' IS NULL
        AND (h.material->>'expires_at' IS NULL OR (h.material->>'expires_at')::timestamptz>clock_timestamp())) THEN RETURN 'held'; END IF;
    IF EXISTS (SELECT 1 FROM public.artifact_task_owners o JOIN public.artifact_attempts a USING(artifact_id)
        WHERE o.task_identity=task AND a.state='published' AND o.output_expires_at>cutoff) THEN RETURN 'output_available'; END IF;
    IF (SELECT count(*) FROM public.tasks WHERE logical_identity #>> '{subject,identity,identity}'=task::text)>1 THEN
        RETURN 'unknown_identity';
    END IF;
    SELECT * INTO t FROM public.tasks WHERE logical_identity #>> '{subject,identity,identity}'=task::text;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF t.logical_identity #>> '{subject,kind}' IS DISTINCT FROM 'task'
       OR t.logical_identity #>> '{subject,identity,state}' IS DISTINCT FROM 'known' THEN RETURN 'unknown_identity'; END IF;
    IF t.status NOT IN ('succeeded','failed','partially_succeeded','cancelled') OR t.finished_at IS NULL THEN RETURN 'nonterminal'; END IF;
    IF t.lease_token IS NOT NULL OR EXISTS (SELECT 1 FROM hubuum_control.task_execution_claims WHERE task_id=t.id)
       OR EXISTS (SELECT 1 FROM public.class_computation_state WHERE active_task_id=t.id)
       OR EXISTS (SELECT 1 FROM public.schema_validation_work WHERE task_id=t.id AND active) THEN RETURN 'dependency'; END IF;
    IF scope='task_details' AND EXISTS (SELECT 1 FROM public.schema_repair_reports WHERE task_id=t.id) THEN RETURN 'output_available'; END IF;
    IF EXISTS (SELECT 1 FROM public.export_task_outputs WHERE task_id=t.id AND output_expires_at>cutoff AT TIME ZONE 'UTC')
       OR EXISTS (SELECT 1 FROM public.backup_task_outputs WHERE task_id=t.id AND output_expires_at>cutoff AT TIME ZONE 'UTC')
       OR EXISTS (SELECT 1 FROM public.schema_profile_outputs WHERE task_id=t.id AND output_expires_at>cutoff AT TIME ZONE 'UTC') THEN RETURN 'output_available'; END IF;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_purge_block(UUID,TEXT,TIMESTAMPTZ) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_purge_prepare(batch UUID, scope TEXT, max_tasks INTEGER)
RETURNS JSONB LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE c hubuum_control.task_retention_control; candidate public.tasks; selected UUID[] := '{}';
    identity UUID; policy BIGINT; cutoff TIMESTAMPTZ := clock_timestamp(); ticket JSONB; decision JSONB;
    bytes INTEGER; pending INTEGER; batches INTEGER;
BEGIN
    IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'Task purge requires READ COMMITTED' USING ERRCODE='25001'; END IF;
    IF scope NOT IN ('task_details','expired_outputs') OR max_tasks NOT BETWEEN 1 AND 64 OR batch IS NULL
       OR batch='00000000-0000-0000-0000-000000000000' THEN RAISE EXCEPTION 'Invalid bounded task purge request' USING ERRCODE='22023'; END IF;
    PERFORM public.hubuum_task_retention_lock();
    SELECT * INTO STRICT c FROM hubuum_control.task_retention_control WHERE id=1;
    IF c.activation->>'state'<>'protected' THEN RAISE EXCEPTION 'Task retention is not activated'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    FOR candidate IN SELECT * FROM public.tasks t WHERE t.status IN ('succeeded','failed','partially_succeeded','cancelled')
        AND t.finished_at IS NOT NULL
        AND t.logical_identity #>> '{subject,identity,state}'='known'
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_purge_targets p
            WHERE p.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid AND p.scope=$2)
        AND ((scope='task_details' AND t.detail_expires_at<=cutoff AT TIME ZONE 'UTC')
          OR (scope='expired_outputs' AND (
             EXISTS (SELECT 1 FROM public.export_task_outputs WHERE task_id=t.id AND output_expires_at<=cutoff AT TIME ZONE 'UTC')
             OR EXISTS (SELECT 1 FROM public.backup_task_outputs WHERE task_id=t.id AND output_expires_at<=cutoff AT TIME ZONE 'UTC')
             OR EXISTS (SELECT 1 FROM public.schema_profile_outputs WHERE task_id=t.id AND output_expires_at<=cutoff AT TIME ZONE 'UTC')
             OR EXISTS (SELECT 1 FROM public.artifact_task_owners o JOIN public.artifact_attempts a USING(artifact_id)
                 WHERE o.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid
                 AND (a.state<>'published' OR o.output_expires_at<=cutoff)))))
        AND public.hubuum_task_purge_block((t.logical_identity #>> '{subject,identity,identity}')::uuid,scope,cutoff) IS NULL
        ORDER BY t.id LIMIT max_tasks FOR UPDATE OF t
    LOOP
        identity := (candidate.logical_identity #>> '{subject,identity,identity}')::uuid;
        -- Recheck after locking, including children which committed while waiting.
        IF public.hubuum_task_purge_block(identity,scope,cutoff) IS NOT NULL THEN CONTINUE; END IF;
        IF policy IS NULL THEN policy:=COALESCE(candidate.retention_policy_revision,c.current_policy_revision); END IF;
        IF scope='task_details' AND candidate.retention_policy_revision IS DISTINCT FROM policy THEN CONTINUE; END IF;
        selected := array_append(selected,identity);
        -- Touch the physical tuple for both scopes. A writer using an older
        -- repeatable-read snapshot must fail rather than miss a new output
        -- tombstone after acquiring its parent lock.
        UPDATE public.tasks SET details_purge_pending=details_purge_pending OR scope='task_details'
            WHERE id=candidate.id;
    END LOOP;
    IF cardinality(selected)=0 THEN RETURN NULL; END IF;
    SELECT array_agg(value ORDER BY value) INTO selected FROM unnest(selected) value;
    ticket:=jsonb_build_object('manifest',jsonb_build_object('id',batch,'scope',scope,'tasks',to_jsonb(selected),
        'policy_revision',policy,'eligible_at',cutoff),'generation',1,'prepared_revision',c.revision+1);
    decision:=jsonb_build_object('ticket',ticket,'removed',NULL);
    bytes:=octet_length(decision::text);
    SELECT count(*),count(*) FILTER(WHERE material->>'removed' IS NULL) INTO batches,pending FROM hubuum_control.task_purge_batches;
    IF batches>=1024 OR c.retention_bytes+bytes+39+(pending+1)*512>4194304 THEN RAISE EXCEPTION 'Task retention obligation capacity is exhausted'; END IF;
    INSERT INTO hubuum_control.task_purge_batches(id,material,encoded_bytes) VALUES(batch,decision,bytes);
    INSERT INTO hubuum_control.task_purge_targets(task_identity,scope,batch_id) SELECT value,scope,batch FROM unnest(selected) value;
    UPDATE hubuum_control.task_retention_control SET revision=revision+1,retention_bytes=retention_bytes+bytes+39 WHERE id=1;
    RETURN ticket;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_purge_prepare(UUID,TEXT,INTEGER) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_purges_pending(max_batches INTEGER) RETURNS SETOF JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF max_batches NOT BETWEEN 1 AND 64 THEN RAISE EXCEPTION 'Invalid task purge list bound' USING ERRCODE='22023'; END IF;
    RETURN QUERY SELECT material->'ticket' FROM hubuum_control.task_purge_batches
        WHERE material->>'removed' IS NULL ORDER BY last_attempted_at NULLS FIRST,id LIMIT max_batches;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_purges_pending(INTEGER) FROM PUBLIC;

CREATE FUNCTION public.hubuum_task_purge_execute(request_ticket JSONB, checkpoint JSONB, max_rows INTEGER, max_bytes BIGINT)
RETURNS JSONB LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE c hubuum_control.task_retention_control; d JSONB; b hubuum_control.task_purge_batches;
    scope TEXT; cutoff TIMESTAMPTZ; task UUID; v_task_id INTEGER; blocker TEXT; first_block TEXT;
    relation TEXT; child RECORD; used_rows INTEGER:=0; used_bytes BIGINT:=0; remaining BOOLEAN:=FALSE;
    relations TEXT[]; old_bytes INTEGER; next_material JSONB; row_bytes BIGINT; found_parent BOOLEAN;
    artifact RECORD;
BEGIN
    IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'Task purge requires READ COMMITTED' USING ERRCODE='25001'; END IF;
    IF max_rows NOT BETWEEN 1 AND 1000 OR max_bytes NOT BETWEEN 1 AND 16777216 THEN RAISE EXCEPTION 'Invalid task purge budget' USING ERRCODE='22023'; END IF;
    PERFORM public.hubuum_task_retention_lock();
    SELECT * INTO STRICT c FROM hubuum_control.task_retention_control WHERE id=1;
    SELECT material INTO STRICT d FROM hubuum_control.deletion_authority WHERE id=1;
    SELECT * INTO STRICT b FROM hubuum_control.task_purge_batches WHERE id=(request_ticket #>> '{manifest,id}')::uuid;
    -- The typed client normalizes equivalent RFC3339 spellings (+00:00/Z).
    -- Compare that timestamp as an instant; every other immutable field stays exact.
    IF (((b.material->'ticket') #- '{manifest,eligible_at}')=(request_ticket #- '{manifest,eligible_at}')
       AND (b.material #>> '{ticket,manifest,eligible_at}')::timestamptz=(request_ticket #>> '{manifest,eligible_at}')::timestamptz
       AND checkpoint->'lineage'=d->'lineage' AND checkpoint->'epoch'=d->'epoch'
       AND (checkpoint->>'task_revision')::bigint BETWEEN GREATEST((request_ticket->>'prepared_revision')::bigint,c.hold_release_revision) AND c.revision
       AND checkpoint->>'checkpoint' ~ '^[0-9a-f]{64}$') IS NOT TRUE THEN RAISE EXCEPTION 'Protected task purge coverage changed' USING ERRCODE='40001'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    UPDATE hubuum_control.task_purge_batches SET last_attempted_at=clock_timestamp() WHERE id=b.id;
    scope:=request_ticket #>> '{manifest,scope}'; cutoff:=(request_ticket #>> '{manifest,eligible_at}')::timestamptz;
    relations:=CASE WHEN scope='task_details' THEN ARRAY['import_task_results','schema_impact_findings','remote_call_results','export_task_outputs','backup_task_outputs','schema_profile_outputs','schema_validation_work']
        ELSE ARRAY['export_task_outputs','backup_task_outputs','schema_profile_outputs'] END;
    FOR task IN SELECT value::uuid FROM jsonb_array_elements_text(request_ticket #> '{manifest,tasks}') value LOOP
        v_task_id:=NULL;
        SELECT t.id INTO v_task_id FROM public.tasks t WHERE t.logical_identity #>> '{subject,identity,identity}'=task::text FOR UPDATE;
        found_parent:=FOUND;
        blocker:=public.hubuum_task_purge_block(task,scope,cutoff);
        IF blocker IS NOT NULL THEN first_block:=COALESCE(first_block,blocker); remaining:=TRUE; CONTINUE; END IF;
        -- Ownership uses the immutable task UUID and survives task deletion and
        -- restore. Drain physical obligations before removing their references.
        FOR artifact IN SELECT a.artifact_id,a.state,o.spool_bytes,o.cleanup_after
            FROM public.artifact_attempts a JOIN public.artifact_task_owners o USING(artifact_id)
            WHERE o.task_identity=task ORDER BY a.artifact_id LIMIT max_rows-used_rows FOR UPDATE OF a,o LOOP
            EXIT WHEN used_rows>=max_rows;
            IF artifact.cleanup_after>clock_timestamp() THEN
                first_block:=COALESCE(first_block,'dependency'); remaining:=TRUE; CONTINUE;
            END IF;
            IF artifact.spool_bytes>0 AND artifact.cleanup_after IS NULL THEN
                SELECT octet_length(to_jsonb(o)::text) INTO row_bytes FROM public.artifact_task_owners o WHERE artifact_id=artifact.artifact_id;
                IF row_bytes<=max_bytes-used_bytes THEN
                    -- Versioned local-spool protocol: match LOCAL_SPOOL_CLEANUP_GRACE.
                    UPDATE public.artifact_task_owners SET cleanup_after=clock_timestamp()+INTERVAL '10 seconds' WHERE artifact_id=artifact.artifact_id;
                    used_rows:=used_rows+1; used_bytes:=used_bytes+row_bytes;
                ELSE first_block:=COALESCE(first_block,'oversized_row'); END IF;
                remaining:=TRUE; CONTINUE;
            END IF;
            IF artifact.state<>'discarded' THEN
                UPDATE public.artifact_attempts SET state='deleting' WHERE artifact_id=artifact.artifact_id;
                FOR child IN SELECT chunk_row.ordinal,octet_length(to_jsonb(chunk_row)::text)::bigint AS bytes FROM public.artifact_chunks chunk_row
                    WHERE chunk_row.artifact_id=artifact.artifact_id ORDER BY chunk_row.ordinal LIMIT max_rows-used_rows FOR UPDATE LOOP
                    IF child.bytes>max_bytes-used_bytes THEN remaining:=TRUE; first_block:=COALESCE(first_block,'oversized_row'); CONTINUE; END IF;
                    DELETE FROM public.artifact_chunks WHERE artifact_id=artifact.artifact_id AND ordinal=child.ordinal;
                    used_rows:=used_rows+1; used_bytes:=used_bytes+child.bytes;
                END LOOP;
                IF EXISTS (SELECT 1 FROM public.artifact_chunks WHERE artifact_id=artifact.artifact_id) THEN
                    remaining:=TRUE; CONTINUE;
                END IF;
                SELECT octet_length(to_jsonb(a)::text) INTO row_bytes FROM public.artifact_attempts a WHERE artifact_id=artifact.artifact_id;
                IF used_rows>=max_rows OR row_bytes>max_bytes-used_bytes THEN
                    remaining:=TRUE;
                    IF row_bytes>max_bytes THEN first_block:=COALESCE(first_block,'oversized_row'); END IF;
                    CONTINUE;
                END IF;
                UPDATE public.artifact_attempts SET state='discarded',manifest=NULL WHERE artifact_id=artifact.artifact_id;
                used_rows:=used_rows+1; used_bytes:=used_bytes+row_bytes;
            END IF;
            SELECT octet_length(to_jsonb(o)::text) INTO row_bytes FROM public.artifact_task_owners o WHERE artifact_id=artifact.artifact_id;
            IF used_rows>=max_rows OR row_bytes>max_bytes-used_bytes THEN
                remaining:=TRUE;
                IF row_bytes>max_bytes THEN first_block:=COALESCE(first_block,'oversized_row'); END IF;
                CONTINUE;
            END IF;
            DELETE FROM public.artifact_task_owners WHERE artifact_id=artifact.artifact_id;
            used_rows:=used_rows+1; used_bytes:=used_bytes+row_bytes;
        END LOOP;
        IF EXISTS (SELECT 1 FROM public.artifact_task_owners WHERE task_identity=task) THEN remaining:=TRUE; CONTINUE; END IF;
        IF NOT found_parent THEN CONTINUE; END IF;
        IF scope='task_details' THEN UPDATE public.tasks SET details_purge_pending=TRUE WHERE id=v_task_id; END IF;
        FOREACH relation IN ARRAY relations LOOP
            IF relation='schema_validation_work' AND EXISTS(SELECT 1 FROM public.schema_impact_findings r WHERE r.task_id=v_task_id) THEN
                remaining:=TRUE; CONTINUE;
            END IF;
            -- Relations are a closed internal allowlist, never caller supplied.
            -- Only identities and byte counts cross into the adapter process.
            FOR child IN EXECUTE format('SELECT ctid AS row_id,octet_length(to_jsonb(r)::text)::bigint AS bytes FROM public.%I r WHERE task_id=$1 ORDER BY ctid LIMIT $2 FOR UPDATE',relation)
                USING v_task_id,max_rows-used_rows LOOP
                IF child.bytes>max_bytes-used_bytes THEN remaining:=TRUE; first_block:=COALESCE(first_block,'oversized_row'); CONTINUE; END IF;
                EXECUTE format('DELETE FROM public.%I WHERE ctid=$1',relation) USING child.row_id;
                used_rows:=used_rows+1; used_bytes:=used_bytes+child.bytes;
            END LOOP;
            EXECUTE format('SELECT EXISTS(SELECT 1 FROM public.%I WHERE task_id=$1)',relation) INTO found_parent USING v_task_id;
            IF found_parent THEN remaining:=TRUE; END IF;
            EXIT WHEN used_rows>=max_rows;
        END LOOP;
        IF scope='task_details' THEN
            -- Explicit absence checks prevent FK cascades from exceeding either budget.
            SELECT EXISTS(SELECT 1 FROM public.import_task_results r WHERE r.task_id=v_task_id)
                OR EXISTS(SELECT 1 FROM public.remote_call_results r WHERE r.task_id=v_task_id)
                OR EXISTS(SELECT 1 FROM public.export_task_outputs r WHERE r.task_id=v_task_id)
                OR EXISTS(SELECT 1 FROM public.backup_task_outputs r WHERE r.task_id=v_task_id)
                OR EXISTS(SELECT 1 FROM public.schema_profile_outputs r WHERE r.task_id=v_task_id)
                OR EXISTS(SELECT 1 FROM public.schema_validation_work r WHERE r.task_id=v_task_id)
                INTO found_parent;
            IF NOT found_parent AND used_rows<max_rows THEN
                SELECT octet_length(to_jsonb(t)::text) INTO row_bytes FROM public.tasks t WHERE id=v_task_id;
                IF row_bytes<=max_bytes-used_bytes THEN
                    DELETE FROM public.tasks WHERE id=v_task_id;
                    used_rows:=used_rows+1; used_bytes:=used_bytes+row_bytes;
                ELSE remaining:=TRUE; first_block:=COALESCE(first_block,'oversized_row'); END IF;
            ELSE remaining:=TRUE; END IF;
        END IF;
        IF used_rows>=max_rows THEN remaining:=TRUE; EXIT; END IF;
    END LOOP;
    -- A later call checks every target again, including already Removed decisions.
    IF remaining THEN
        IF used_rows=0 AND first_block IS NOT NULL THEN RETURN jsonb_build_object('state','blocked','reason',first_block); END IF;
        RETURN jsonb_build_object('state','more','rows',used_rows,'bytes',used_bytes);
    END IF;
    IF b.material->>'removed' IS NULL THEN
        old_bytes:=b.encoded_bytes; next_material:=jsonb_set(b.material,'{removed}',checkpoint);
        UPDATE hubuum_control.task_purge_batches SET material=next_material,encoded_bytes=octet_length(next_material::text) WHERE id=b.id;
        UPDATE hubuum_control.task_retention_control SET revision=revision+1,
            retention_bytes=retention_bytes-old_bytes+octet_length(next_material::text) WHERE id=1 RETURNING revision INTO c.revision;
    END IF;
    RETURN jsonb_build_object('state','removed','revision',c.revision,'rows',used_rows,'bytes',used_bytes);
END $$;
REVOKE ALL ON FUNCTION public.hubuum_task_purge_execute(JSONB,JSONB,INTEGER,BIGINT) FROM PUBLIC;

-- Internal schema/computed supersession may occur inside a class transaction.
-- Its short conservative receipt lag is reconciled under coordinator-before-task
-- ordering, preserving the original terminal clock without replaying work.
CREATE FUNCTION public.hubuum_task_receipt_settlement_pending(task INTEGER) RETURNS BOOLEAN
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT EXISTS(SELECT 1 FROM public.tasks t JOIN hubuum_control.task_receipts r
        ON r.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid
        AND r.generation=t.receipt_generation WHERE t.id=task
        AND t.status IN ('succeeded','failed','partially_succeeded','cancelled')
        AND r.material #>> '{outcome,state}'='may_execute')
$$;
REVOKE ALL ON FUNCTION public.hubuum_task_receipt_settlement_pending(INTEGER) FROM PUBLIC;
CREATE INDEX task_retention_terminal_settlement ON public.tasks(finished_at,id)
    WHERE receipt_generation IS NOT NULL AND status IN ('succeeded','failed','partially_succeeded','cancelled'); -- hubuum-compat: bounded-transactional-index


-- Receipt activation and visibility are candidate eligibility checks. Skipped
-- admissions must not acquire a lease or advance either scheduling lane.
CREATE OR REPLACE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 7
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling'] THEN
        RAISE EXCEPTION 'Invalid worker registration';
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    lock_wait := (extract(epoch FROM clock_timestamp()-started)*1000000)::BIGINT;
    SELECT * INTO STRICT p FROM hubuum_control.task_policy WHERE singleton;
    SELECT * INTO STRICT s FROM hubuum_control.task_scheduler WHERE singleton;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_workers w JOIN hubuum_control.task_accounting a
        ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.worker_identity=worker) THEN RETURN NULL; END IF;
    DELETE FROM hubuum_control.task_workers w WHERE (expires_at <= clock_timestamp() OR generation <> p.generation)
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation);
    INSERT INTO hubuum_control.task_workers(worker_identity,kinds,expires_at,generation,last_lock_wait_us)
        VALUES(worker,supported,clock_timestamp()+lease_ms*interval '1 millisecond',p.generation,
            lock_wait)
        ON CONFLICT(worker_identity) DO UPDATE SET kinds=EXCLUDED.kinds,expires_at=EXCLUDED.expires_at,generation=EXCLUDED.generation,
            task_identity=NULL,lease_token=NULL,last_lock_wait_us=EXCLUDED.last_lock_wait_us;
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) WITH ORDINALITY AS kinds(kind,ordinal)
        JOIN jsonb_array_elements(settings->'weights') w ON w->>'kind'=kind
        CROSS JOIN LATERAL generate_series(1,(w->>'weight')::INTEGER) weight_slot;
    pos := s.ordinary_position % cardinality(rotation);
    promote := s.successful_claims+1-s.last_promoted_at >= (settings->>'promotion_interval')::BIGINT;
    overdue_before := (clock_timestamp() AT TIME ZONE 'UTC')-(settings->>'overdue_seconds')::INTEGER*interval '1 second';
    IF promote THEN
        -- The existing status/created_at index proves absence cheaply. A due
        -- promotion must not force every ordinary poll to inspect all heads
        -- while the queue is still young. Eligibility is checked below.
        SELECT coalesce(min(created_at)<=overdue_before,FALSE) INTO promote
            FROM public.tasks WHERE status='queued';
    END IF;
    WITH occupied AS MATERIALIZED (
        SELECT * FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL
    ), totals AS (SELECT count(*) FILTER (WHERE internal) AS internal,
        count(*) FILTER (WHERE NOT internal) AS ordinary FROM occupied),
    principals AS (SELECT principal_identity,count(*) AS used FROM occupied WHERE NOT internal GROUP BY principal_identity),
    kinds AS (SELECT kind,count(*) AS used FROM occupied GROUP BY kind),
    collections AS (SELECT identity FROM occupied CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE NOT internal GROUP BY identity HAVING count(*) >= (p.policy #>> '{collection,executing}')::BIGINT),
    distances AS (SELECT kind,min((ordinal-1-pos+cardinality(rotation)) % cardinality(rotation)) AS distance
        FROM unnest(rotation) WITH ORDINALITY AS kinds(kind,ordinal) GROUP BY kind),
    groups AS NOT MATERIALIZED (
        SELECT service.*,d.distance,
            CASE WHEN promote THEN 0 ELSE d.distance END AS lane_distance,
            CASE WHEN promote THEN 0 ELSE service.last_served END AS lane_served
        FROM hubuum_control.task_principal_service service
        JOIN distances d USING(kind) CROSS JOIN totals
        LEFT JOIN principals ON principals.principal_identity=service.principal_identity
        LEFT JOIN kinds ON kinds.kind=service.kind
        JOIN jsonb_array_elements(p.policy->'kinds') limits ON limits->>'kind'=service.kind
        WHERE service.kind=ANY(supported)
        AND coalesce(kinds.used,0) < (limits #>> '{capacity,executing}')::BIGINT
        AND ((service.kind IN ('reindex','schema_validation') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND public.hubuum_task_admission_allowed(t.id)
                AND coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
                    '00000000-0000-0000-0000-000000000000'::UUID)=g.principal_identity
                -- Keep eligibility as a per-row lookup so LIMIT can stop the
                -- ordered queue index. A join can sort the entire backlog first.
                AND (SELECT a.identity_resolved AND a.lease_token IS NULL
                    AND a.cumulative_input_bytes::NUMERIC+a.resident_input_bytes <= (p.policy->>'cumulative_input_bytes_per_task')::BIGINT
                    AND (a.internal OR NOT EXISTS (SELECT 1 FROM collections c WHERE c.identity=ANY(a.collection_identities)))
                    FROM hubuum_control.task_accounting a WHERE a.task_id=t.id AND a.generation=p.generation)
            ORDER BY t.created_at,t.id FOR UPDATE OF t SKIP LOCKED LIMIT 1
        ) candidate
    CROSS JOIN LATERAL (SELECT promote AND candidate.created_at <= overdue_before AS promoted) promotion
    -- Preserve the sorted group prefix so ordinary claims can stop after the
    -- first eligible service-history tie. Promotion compares every queue head
    -- by age instead: both prefix keys are zero on those turns.
    ORDER BY g.lane_distance,g.lane_served,promotion.promoted DESC,
        CASE WHEN promotion.promoted THEN candidate.created_at END,CASE WHEN promotion.promoted THEN candidate.id END,
        g.distance,g.last_served,candidate.created_at,candidate.id LIMIT 1;
    IF NOT FOUND THEN RETURN NULL; END IF;
    UPDATE hubuum_control.task_scheduler SET successful_claims=successful_claims+1,
        promoted_claims=promoted_claims+CASE WHEN selected.promoted THEN 1 ELSE 0 END,
        last_promoted_at=CASE WHEN selected.promoted THEN successful_claims+1 ELSE last_promoted_at END,
        ordinary_position=CASE WHEN selected.promoted THEN ordinary_position ELSE (pos+selected.distance+1) % cardinality(rotation) END WHERE singleton;
    INSERT INTO hubuum_control.task_principal_service VALUES(selected.kind,selected.principal,s.successful_claims+1)
        ON CONFLICT(kind,principal_identity) DO UPDATE SET last_served=EXCLUDED.last_served;
    UPDATE hubuum_control.task_workers SET last_claim_sequence=s.successful_claims+1,last_claim_promoted=selected.promoted,
        task_identity=(SELECT task_identity FROM hubuum_control.task_accounting WHERE task_id=selected.id AND generation=p.generation)
        WHERE worker_identity=worker;
    RETURN selected.id;
END
$function$;
-- End task_retention

-- Begin task_waiting
-- Schema installation preserves existing workers. Drain older workers before
-- enabling checkpoint producers: older binaries cannot read the waiting status.
-- Bound validation/index scans and roll back on contention.

ALTER TABLE tasks
    ADD COLUMN task_checkpoint TEXT,
    ADD COLUMN wait_token UUID;

ALTER TABLE tasks DROP CONSTRAINT tasks_status_check; -- hubuum-compat: widen-enum-check
ALTER TABLE tasks ADD CONSTRAINT tasks_status_check CHECK (
    status IN ('queued','validating','running','waiting','succeeded','failed','partially_succeeded','cancelled')
) NOT VALID;
ALTER TABLE tasks VALIDATE CONSTRAINT tasks_status_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_wait_shape CHECK (
    (status = 'waiting') = (wait_token IS NOT NULL)
    AND (wait_token IS NULL OR wait_token <> '00000000-0000-0000-0000-000000000000'::UUID)
    AND (status <> 'waiting' OR task_checkpoint IS NOT NULL)
    AND (task_checkpoint IS NULL OR (
        kind IN ('export','backup')
        AND status IN ('queued','validating','running','waiting')
        AND attempt_count > 0 AND started_at IS NOT NULL AND finished_at IS NULL
        AND execution_deadline_at IS NOT NULL
        AND import_effects_committed_at IS NULL AND remote_dispatched_at IS NULL
        AND octet_length(task_checkpoint) BETWEEN 1 AND 65536
        AND jsonb_typeof(task_checkpoint::JSONB) = 'object'
        AND jsonb_typeof(task_checkpoint::JSONB->'format') = 'string'
        AND (task_checkpoint::JSONB->>'format') ~ '^[a-z0-9][a-z0-9._-]{0,63}$'
        AND jsonb_typeof(task_checkpoint::JSONB->'version') = 'number'
        AND (task_checkpoint::JSONB->>'version') ~ '^[1-9][0-9]*$'
        AND (task_checkpoint::JSONB->>'version')::NUMERIC <= 4294967295
        AND jsonb_typeof(task_checkpoint::JSONB->'data') = 'object'
        AND (task_checkpoint::JSONB - ARRAY['format','version','data']) = '{}'::JSONB
    ) IS TRUE)
    AND (status <> 'waiting' OR (lease_token IS NULL AND lease_expires_at IS NULL))
) NOT VALID;
ALTER TABLE tasks VALIDATE CONSTRAINT tasks_wait_shape;

-- Every terminal path, including principal disablement, physically removes the
-- private checkpoint. Accounting observes the cleared bytes in the same write.
CREATE FUNCTION hubuum_clear_terminal_task_checkpoint() RETURNS TRIGGER
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
BEGIN
    IF NEW.status IN ('succeeded','failed','partially_succeeded','cancelled') THEN
        NEW.task_checkpoint := NULL;
        NEW.wait_token := NULL;
    END IF;
    RETURN NEW;
END
$function$;
CREATE TRIGGER task_checkpoint_cleanup BEFORE INSERT OR UPDATE ON tasks
FOR EACH ROW EXECUTE FUNCTION hubuum_clear_terminal_task_checkpoint();

CREATE INDEX idx_tasks_active_capacity_with_waiting ON tasks (submitted_by, kind)
WHERE submitted_by IS NOT NULL AND deleted_at IS NULL
    AND status IN ('queued','validating','running','waiting'); -- hubuum-compat: bounded-transactional-index
CREATE INDEX tasks_execution_deadline_waiting_idx ON tasks (execution_deadline_at, id)
WHERE status IN ('queued','validating','running','waiting') AND execution_deadline_at IS NOT NULL; -- hubuum-compat: bounded-transactional-index

CREATE OR REPLACE FUNCTION hubuum_account_task() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE candidate hubuum_control.task_accounting; previous hubuum_control.task_accounting;
    current_generation BIGINT; policy JSONB; rejection TEXT; identity UUID; restoring BOOLEAN; reconciling BOOLEAN;
BEGIN
    restoring := current_setting('hubuum.restore_identities',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF restoring THEN RETURN NULL; END IF;
    reconciling := current_setting('hubuum.reconcile_task_capacity',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF TG_OP='UPDATE' AND (NEW.status,NEW.request_payload,NEW.task_checkpoint,NEW.lease_token,NEW.processed_items)
        IS NOT DISTINCT FROM (OLD.status,OLD.request_payload,OLD.task_checkpoint,OLD.lease_token,OLD.processed_items) THEN RETURN NULL; END IF;
    IF TG_OP='DELETE' THEN
        UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0
        WHERE task_identity=(OLD.logical_identity #>> '{subject,identity,identity}')::UUID;
        RETURN NULL;
    END IF;
    identity := (NEW.logical_identity #>> '{subject,identity,identity}')::UUID;
    IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
    IF TG_OP='UPDATE' AND NEW.status NOT IN ('queued','validating','running','waiting')
        AND (COALESCE(octet_length(NEW.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.task_checkpoint),0)) <= (COALESCE(octet_length(OLD.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(OLD.task_checkpoint),0)) THEN
        -- Terminalization/redaction only releases capacity. Preserve work
        -- history and serialize on this owner without taking the policy lock.
        UPDATE hubuum_control.task_accounting SET outstanding=FALSE,lease_token=NULL,
            resident_input_bytes=(COALESCE(octet_length(NEW.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.task_checkpoint),0)),
            cumulative_items=cumulative_items+GREATEST(NEW.processed_items-processed_items,0),
            processed_items=NEW.processed_items
        WHERE task_identity=identity AND task_id=NEW.id;
        IF FOUND THEN RETURN NULL; END IF;
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT p.generation,p.policy INTO STRICT current_generation,policy FROM hubuum_control.task_policy p WHERE singleton;
    SELECT * INTO previous FROM hubuum_control.task_accounting WHERE task_identity=identity;
    candidate := previous;
    IF candidate.task_identity IS NULL THEN
        candidate.task_identity := identity;
        candidate.principal_identity := (NEW.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        IF NEW.status IN ('queued','validating','running','waiting') AND NEW.submitted_by IS NOT NULL AND candidate.principal_identity IS NULL THEN
            RAISE EXCEPTION 'task_capacity_identity_unavailable';
        END IF;
        candidate.collection_identities := CASE WHEN NEW.status IN ('queued','validating','running','waiting') THEN public.hubuum_task_collection_identities(NEW.logical_identity) ELSE '{}' END;
        candidate.kind := NEW.kind;
        candidate.internal := NEW.kind IN ('reindex','schema_validation');
        candidate.identity_resolved := TRUE;
        candidate.resident_output_bytes := 0;
        candidate.cumulative_input_bytes := 0;
        candidate.cumulative_output_bytes := 0;
        candidate.cumulative_items := 0;
        candidate.processed_items := NEW.processed_items;
    END IF;
    candidate.task_id := NEW.id;
    candidate.generation := current_generation;
    candidate.outstanding := NEW.status IN ('queued','validating','running','waiting');
    candidate.lease_token := CASE WHEN NEW.status IN ('validating','running') THEN NEW.lease_token ELSE NULL END;
    candidate.resident_input_bytes := (COALESCE(octet_length(NEW.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.task_checkpoint),0));
    IF candidate.lease_token IS NOT NULL AND candidate.lease_token IS DISTINCT FROM previous.lease_token THEN
        candidate.cumulative_input_bytes := candidate.cumulative_input_bytes + candidate.resident_input_bytes;
        IF candidate.cumulative_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
            RAISE EXCEPTION 'task_capacity_cumulative_work';
        END IF;
    END IF;
    candidate.cumulative_items := candidate.cumulative_items + GREATEST(NEW.processed_items-candidate.processed_items,0);
    candidate.processed_items := NEW.processed_items;
    IF NOT reconciling AND candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE)
        AND candidate.cumulative_input_bytes::NUMERIC+candidate.resident_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
        RAISE EXCEPTION 'task_capacity_cumulative_work';
    END IF;
    IF NOT reconciling AND (
       (candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE))
       OR (candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL)
       OR candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0)) THEN
        rejection := public.hubuum_task_capacity_rejection(candidate,
            candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE),
            candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL,
            candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0));
        IF rejection IS NOT NULL THEN RAISE EXCEPTION '%',rejection; END IF;
    END IF;
    INSERT INTO hubuum_control.task_accounting SELECT candidate.*
    ON CONFLICT (task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,outstanding=EXCLUDED.outstanding,
        lease_token=EXCLUDED.lease_token,generation=EXCLUDED.generation,resident_input_bytes=EXCLUDED.resident_input_bytes,
        cumulative_input_bytes=EXCLUDED.cumulative_input_bytes,cumulative_items=EXCLUDED.cumulative_items,processed_items=EXCLUDED.processed_items;
    RETURN NULL;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_backfill_task_capacity(batch_limit INTEGER) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; principal UUID; collections UUID[]; resolved BOOLEAN;
    current_generation BIGINT; changed INTEGER := 0;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    IF batch_limit NOT BETWEEN 1 AND 1000 THEN RAISE EXCEPTION 'Task backfill batch must be between 1 and 1000'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT generation INTO STRICT current_generation FROM hubuum_control.task_policy WHERE singleton;
    FOR task IN SELECT t.* FROM public.tasks t
        WHERE NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::UUID)
        ORDER BY t.id FOR UPDATE OF t SKIP LOCKED LIMIT batch_limit LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        principal := (task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        resolved := task.submitted_by IS NULL OR principal IS NOT NULL;
        collections := '{}';
        IF task.status IN ('queued','validating','running','waiting') THEN
            BEGIN
                collections := public.hubuum_task_collection_identities(task.logical_identity);
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'task_capacity_identity_unavailable' THEN RAISE; END IF;
                resolved := FALSE;
            END;
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,collection_identities,kind,internal,identity_resolved,
             outstanding,lease_token,generation,resident_input_bytes,resident_output_bytes,processed_items,cumulative_items)
        VALUES (identity,task.id,principal,collections,task.kind,task.kind IN ('reindex','schema_validation'),resolved,
            task.status IN ('queued','validating','running','waiting'),task.lease_token,current_generation,
            (COALESCE(octet_length(task.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(task.task_checkpoint),0)),public.hubuum_task_output_bytes(task.id),task.processed_items,task.processed_items);
        changed := changed+1;
    END LOOP;
    RETURN changed;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_reconcile_task_capacity_without_scheduling() RETURNS VOID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; current_generation BIGINT;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    UPDATE hubuum_control.task_policy SET generation=generation+1 WHERE singleton RETURNING generation INTO current_generation;
    UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0;
    FOR task IN SELECT * FROM public.tasks ORDER BY id LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        -- Only terminal tasks are currently restorable. New repair work is
        -- admitted after reconciliation using fresh identities and leases.
        IF task.status IN ('queued','validating','running','waiting') OR task.lease_token IS NOT NULL THEN
            RAISE EXCEPTION 'task_capacity_reconciliation_required';
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,kind,internal,outstanding,generation,resident_input_bytes,resident_output_bytes,processed_items)
        VALUES (identity,task.id,(task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            task.kind,task.kind IN ('reindex','schema_validation'),FALSE,current_generation,
            (COALESCE(octet_length(task.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(task.task_checkpoint),0)),public.hubuum_task_output_bytes(task.id),task.processed_items)
        ON CONFLICT(task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,generation=EXCLUDED.generation,
            resident_input_bytes=EXCLUDED.resident_input_bytes,resident_output_bytes=EXCLUDED.resident_output_bytes,processed_items=EXCLUDED.processed_items;
    END LOOP;
END
$function$;
-- End task_waiting

-- Begin api_request_admission
-- Control state survives logical restore and has no application foreign keys.
CREATE TABLE hubuum_control.api_request_policy (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    revision BIGINT NOT NULL CHECK (revision > 0),
    policy JSONB NOT NULL,
    admitted_attempts NUMERIC NOT NULL DEFAULT 0 CHECK (admitted_attempts >= 0),
    charged_milliseconds NUMERIC NOT NULL DEFAULT 0 CHECK (charged_milliseconds >= 0)
);
INSERT INTO hubuum_control.api_request_policy (revision, policy) VALUES (1,
    '{"deployment":16,"principal":2,"duration":15000,"input_bytes":16777216,"output_bytes":16777216}');

CREATE TABLE hubuum_control.api_request_owners (
    owner UUID PRIMARY KEY CHECK (owner <> '00000000-0000-0000-0000-000000000000'),
    principal_identity UUID NOT NULL,
    incarnation UUID NOT NULL,
    class TEXT NOT NULL CHECK (class IN ('aggregate','history','audit','import_submission','export_submission')),
    deadline TIMESTAMPTZ NOT NULL
);
CREATE INDEX api_request_owners_principal ON hubuum_control.api_request_owners (principal_identity); -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION public.hubuum_api_request_policy_read() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT jsonb_build_object('revision',revision,'policy',policy)
    FROM hubuum_control.api_request_policy WHERE singleton
$$;

CREATE FUNCTION public.hubuum_api_request_policy_replace(expected BIGINT, candidate JSONB) RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE key TEXT;
BEGIN
    IF jsonb_typeof(candidate) IS DISTINCT FROM 'object'
       OR (SELECT count(*) FROM jsonb_object_keys(candidate)) <> 5 THEN
        RAISE EXCEPTION 'Invalid API request policy shape';
    END IF;
    FOREACH key IN ARRAY ARRAY['deployment','principal','duration','input_bytes','output_bytes'] LOOP
        IF jsonb_typeof(candidate->key) IS DISTINCT FROM 'number'
           OR (candidate->>key) !~ '^[1-9][0-9]*$'
           OR (candidate->>key)::NUMERIC > 9223372036854775807 THEN
            RAISE EXCEPTION 'Invalid API request policy limit';
        END IF;
    END LOOP;
    IF (candidate->>'duration')::BIGINT > 60000 THEN
        RAISE EXCEPTION 'Invalid API request policy duration';
    END IF;
    UPDATE hubuum_control.api_request_policy SET policy=candidate, revision=revision+1
        WHERE singleton AND revision=expected;
    IF NOT FOUND THEN RETURN NULL; END IF;
    RETURN public.hubuum_api_request_policy_read();
END $$;

CREATE FUNCTION public.hubuum_api_request_admit(principal INTEGER, operation TEXT, input_bytes BIGINT) RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE current_policy hubuum_control.api_request_policy; identity UUID; image UUID; request_owner UUID;
BEGIN
    -- Authority precedes policy and owner locks, as in ordinary execution.
    IF public.hubuum_deletion_execution_allowed() IS NOT TRUE THEN
        RAISE EXCEPTION 'api_capacity_reconciliation_required';
    END IF;
    SELECT * INTO current_policy FROM hubuum_control.api_request_policy WHERE singleton FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'api_capacity_reconciliation_required'; END IF;
    IF operation NOT IN ('aggregate','history','audit','import_submission','export_submission')
       OR input_bytes IS NULL OR input_bytes < 0 THEN
        RAISE EXCEPTION 'Invalid API request admission';
    END IF;
    SELECT incarnation INTO image FROM hubuum_control.application_control WHERE id=1;
    SELECT (logical_identity #>> '{subject,identity,identity}')::UUID INTO identity
        FROM public.principals WHERE id=principal;
    IF identity IS NULL OR image IS NULL THEN RAISE EXCEPTION 'api_capacity_identity_unavailable'; END IF;
    -- Expiry fences execution, but does not prove that HTTP-side CPU work or
    -- issued database work has stopped. Only explicit settlement frees capacity.
    IF input_bytes > (current_policy.policy->>'input_bytes')::BIGINT THEN
        RAISE EXCEPTION 'api_capacity_input_bytes';
    END IF;
    IF (SELECT count(*) FROM hubuum_control.api_request_owners WHERE principal_identity=identity) >= (current_policy.policy->>'principal')::BIGINT THEN
        RAISE EXCEPTION 'api_capacity_principal';
    END IF;
    IF (SELECT count(*) FROM hubuum_control.api_request_owners) >= (current_policy.policy->>'deployment')::BIGINT THEN
        RAISE EXCEPTION 'api_capacity_deployment';
    END IF;
    request_owner := gen_random_uuid();
    INSERT INTO hubuum_control.api_request_owners (owner,principal_identity,incarnation,class,deadline)
        VALUES (request_owner,identity,image,operation,clock_timestamp() + (current_policy.policy->>'duration')::BIGINT * interval '1 millisecond');
    -- Charge the full configured time allowance on every physical attempt.
    -- Settlement never refunds these monotonic charges, nor does logical restore.
    UPDATE hubuum_control.api_request_policy SET admitted_attempts=admitted_attempts+1,
        charged_milliseconds=charged_milliseconds+(current_policy.policy->>'duration')::BIGINT WHERE singleton;
    RETURN jsonb_build_object('owner',request_owner,'revision',current_policy.revision,'policy',current_policy.policy);
END $$;

CREATE FUNCTION public.hubuum_api_request_execution(request_owner UUID) RETURNS BIGINT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE admitted hubuum_control.api_request_owners; remaining BIGINT;
BEGIN
    SELECT * INTO admitted FROM hubuum_control.api_request_owners WHERE owner=request_owner FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'api_capacity_reconciliation_required'; END IF;
    IF NOT EXISTS (SELECT 1 FROM hubuum_control.application_control WHERE id=1 AND incarnation=admitted.incarnation) THEN
        RAISE EXCEPTION 'api_capacity_reconciliation_required';
    END IF;
    remaining := floor(extract(epoch FROM (admitted.deadline-clock_timestamp())) * 1000)::BIGINT;
    IF remaining <= 0 THEN RAISE EXCEPTION 'api_capacity_deadline_exceeded'; END IF;
    RETURN remaining;
END $$;

CREATE FUNCTION public.hubuum_api_request_settle(request_owner UUID) RETURNS VOID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    -- Deleting the tuple fences old repeatable-read snapshots too. This waits
    -- for productive FOR SHARE locks rather than interpreting disconnect as stop.
    DELETE FROM hubuum_control.api_request_owners WHERE owner=request_owner;
END $$;

REVOKE ALL ON TABLE hubuum_control.api_request_policy, hubuum_control.api_request_owners FROM PUBLIC;
REVOKE ALL ON FUNCTION public.hubuum_api_request_policy_read(), public.hubuum_api_request_policy_replace(BIGINT,JSONB),
    public.hubuum_api_request_admit(INTEGER,TEXT,BIGINT), public.hubuum_api_request_execution(UUID),
    public.hubuum_api_request_settle(UUID) FROM PUBLIC;
-- End api_request_admission

-- Begin history_archive_reads
CREATE TABLE hubuum_control.history_archive_catalogs (
    resource uuid PRIMARY KEY CHECK(resource <> '00000000-0000-0000-0000-000000000000'),
    generation bigint NOT NULL CHECK(generation > 0),
    material jsonb NOT NULL CHECK(jsonb_typeof(material)='object' AND octet_length(material::text)<=4194304),
    CHECK((material->>'generation')::bigint=generation AND (material->>'resource')::uuid=resource),
    CHECK(jsonb_array_length(material->'versions')<=10000)
);
CREATE TABLE hubuum_control.history_archive_capture_capacity (
    id smallint PRIMARY KEY CHECK(id=1), captures integer NOT NULL CHECK(captures BETWEEN 0 AND 1024),
    bytes bigint NOT NULL CHECK(bytes BETWEEN 0 AND 1073741824)
);
INSERT INTO hubuum_control.history_archive_capture_capacity VALUES(1,0,0);
CREATE TABLE hubuum_control.history_archive_captures (
    id uuid PRIMARY KEY CHECK(id <> '00000000-0000-0000-0000-000000000000'),
    principal uuid NOT NULL, expires_at timestamptz NOT NULL,
    material jsonb NOT NULL CHECK(jsonb_typeof(material)='object'),
    bytes integer NOT NULL CHECK(bytes BETWEEN 1 AND 5242880),
    CHECK((material->>'id')::uuid=id AND (material->>'principal')::uuid=principal),
    CHECK((material->>'reserved_read_bytes')::bigint BETWEEN 0 AND 67108864)
);
CREATE INDEX history_archive_capture_expiry ON hubuum_control.history_archive_captures(expires_at,id); -- hubuum-compat: bounded-transactional-index
REVOKE ALL ON hubuum_control.history_archive_catalogs, hubuum_control.history_archive_captures,
    hubuum_control.history_archive_capture_capacity FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_catalog_read(subject uuid, locked boolean,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE result jsonb;
BEGIN
    IF NOT public.hubuum_archive_history_entry(registration,ownership,image,revision) THEN RAISE EXCEPTION 'Archive Legacy owner is unavailable'; END IF;
    IF locked THEN PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||subject::text,0)); END IF;
    SELECT material INTO result FROM hubuum_control.history_archive_catalogs WHERE resource=subject;
    RETURN result;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_catalog_read(uuid,boolean,uuid,uuid,uuid,bigint) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_catalog_publish(subject uuid, expected bigint, replacement jsonb,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE current_generation bigint;
BEGIN
    IF NOT public.hubuum_archive_history_entry(registration,ownership,image,revision) THEN RETURN FALSE; END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||subject::text,0));
    SELECT generation INTO current_generation FROM hubuum_control.history_archive_catalogs WHERE resource=subject;
    IF COALESCE(current_generation,0)<>expected OR (replacement->>'generation')::bigint<>expected+1 THEN RETURN FALSE; END IF;
    INSERT INTO hubuum_control.history_archive_catalogs(resource,generation,material) VALUES(subject,expected+1,replacement)
        ON CONFLICT(resource) DO UPDATE SET generation=EXCLUDED.generation,material=EXCLUDED.material;
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_catalog_publish(uuid,bigint,jsonb,uuid,uuid,uuid,bigint) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_capture_read(capture uuid, actor uuid, locked boolean,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE result jsonb;
BEGIN
    IF NOT public.hubuum_archive_history_entry(registration,ownership,image,revision) THEN RAISE EXCEPTION 'Archive Legacy owner is unavailable'; END IF;
    IF locked THEN SELECT material INTO result FROM hubuum_control.history_archive_captures WHERE id=capture AND principal=actor FOR UPDATE;
    ELSE SELECT material INTO result FROM hubuum_control.history_archive_captures WHERE id=capture AND principal=actor; END IF;
    RETURN result;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_capture_read(uuid,uuid,boolean,uuid,uuid,uuid,bigint) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_capture_save(replacement jsonb, expected_work bigint,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE target uuid := (replacement->>'id')::uuid; encoded integer := octet_length(replacement::text)+64;
    counter hubuum_control.history_archive_capture_capacity%ROWTYPE; expired record;
BEGIN
    IF NOT public.hubuum_archive_history_entry(registration,ownership,image,revision)
        OR (replacement #>> '{fence,incarnation}')::uuid<>image OR (replacement #>> '{fence,revision}')::bigint<>revision
        OR (replacement->>'runtime')::uuid<>registration THEN RETURN FALSE; END IF;
    IF expected_work IS NOT NULL THEN
        UPDATE hubuum_control.history_archive_captures SET material=replacement
            WHERE id=target AND principal=(replacement->>'principal')::uuid AND expires_at>clock_timestamp()
            AND material-'reserved_read_bytes'=replacement-'reserved_read_bytes'
            AND (material->>'reserved_read_bytes')::bigint=expected_work
            AND (replacement->>'reserved_read_bytes')::bigint>=expected_work;
        RETURN FOUND;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||(replacement #>> '{selection,resource}'),0));
    IF COALESCE((SELECT generation FROM hubuum_control.history_archive_catalogs WHERE resource=(replacement #>> '{selection,resource}')::uuid),0)
        <>(replacement->>'generation')::bigint THEN RETURN FALSE; END IF;
    SELECT * INTO STRICT counter FROM hubuum_control.history_archive_capture_capacity WHERE id=1 FOR UPDATE;
    FOR expired IN DELETE FROM hubuum_control.history_archive_captures WHERE id IN
        (SELECT id FROM hubuum_control.history_archive_captures WHERE expires_at<=clock_timestamp() ORDER BY expires_at,id LIMIT 16 FOR UPDATE) RETURNING bytes LOOP
        counter.captures := counter.captures-1; counter.bytes := counter.bytes-expired.bytes;
    END LOOP;
    IF encoded>5242880 OR counter.captures>=1024 OR counter.bytes+encoded>1073741824 THEN
        UPDATE hubuum_control.history_archive_capture_capacity SET captures=counter.captures,bytes=counter.bytes WHERE id=1;
        RETURN FALSE;
    END IF;
    INSERT INTO hubuum_control.history_archive_captures(id,principal,expires_at,material,bytes)
        VALUES(target,(replacement->>'principal')::uuid,(replacement->>'available_until')::timestamptz,replacement,encoded);
    UPDATE hubuum_control.history_archive_capture_capacity SET captures=counter.captures+1,bytes=counter.bytes+encoded WHERE id=1;
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_capture_save(jsonb,bigint,uuid,uuid,uuid,bigint) FROM PUBLIC;
-- End history_archive_reads

-- Begin idle_task_scheduling
-- The scheduler already holds a task row. Use its receipt fields directly
-- while retaining the same detail visibility and durable-receipt checks.
-- Only the owning functions can use this row-valued predicate.
CREATE OR REPLACE FUNCTION hubuum_control.task_row_admission_allowed(candidate public.tasks) RETURNS BOOLEAN
LANGUAGE sql STABLE SET search_path = pg_catalog AS $admission$
    SELECT EXISTS (SELECT 1 FROM hubuum_control.application_control a
        CROSS JOIN hubuum_control.task_retention_control c
        WHERE a.id=1 AND c.id=1 AND public.hubuum_task_details_visible(candidate.id)
        AND ((candidate.receipt_generation IS NULL AND (candidate.idempotency_key IS NULL OR c.activation->>'state'='disabled'))
          OR (candidate.receipt_checkpoint IS NOT NULL AND c.activation->>'state'='protected'
            AND candidate.receipt_incarnation=a.incarnation AND EXISTS (
                SELECT 1 FROM hubuum_control.task_receipts r
                WHERE r.task_identity=(candidate.logical_identity #>> '{subject,identity,identity}')::uuid
                  AND r.generation=candidate.receipt_generation
                  AND r.material #>> '{outcome,state}'='may_execute'))))
$admission$;
REVOKE ALL ON FUNCTION hubuum_control.task_row_admission_allowed(public.tasks) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_task_admission_allowed(task INTEGER) RETURNS BOOLEAN
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $admission$
    SELECT EXISTS (SELECT 1 FROM public.tasks t WHERE t.id=task AND hubuum_control.task_row_admission_allowed(t))
$admission$;

CREATE OR REPLACE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 7
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling'] THEN
        RAISE EXCEPTION 'Invalid worker registration';
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    lock_wait := (extract(epoch FROM clock_timestamp()-started)*1000000)::BIGINT;
    SELECT * INTO STRICT p FROM hubuum_control.task_policy WHERE singleton;
    SELECT * INTO STRICT s FROM hubuum_control.task_scheduler WHERE singleton;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_workers w JOIN hubuum_control.task_accounting a
        ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.worker_identity=worker) THEN RETURN NULL; END IF;
    DELETE FROM hubuum_control.task_workers w WHERE (expires_at <= clock_timestamp() OR generation <> p.generation)
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation);
    INSERT INTO hubuum_control.task_workers(worker_identity,kinds,expires_at,generation,last_lock_wait_us)
        VALUES(worker,supported,clock_timestamp()+lease_ms*interval '1 millisecond',p.generation,
            lock_wait)
        ON CONFLICT(worker_identity) DO UPDATE SET kinds=EXCLUDED.kinds,expires_at=EXCLUDED.expires_at,generation=EXCLUDED.generation,
            task_identity=NULL,lease_token=NULL,last_lock_wait_us=EXCLUDED.last_lock_wait_us;
    -- Register idle workers before returning so reserved capacity still reflects
    -- the live worker population. Read one supported head in tasks_scheduler_queue
    -- order. Unordered EXISTS can scan the heap past an arbitrarily long
    -- prefix of terminal tasks or unsupported kinds.
    IF (SELECT t.id FROM public.tasks t WHERE t.status='queued' AND t.kind=ANY(supported)
        ORDER BY t.kind, coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            '00000000-0000-0000-0000-000000000000'::UUID), t.created_at, t.id LIMIT 1) IS NULL THEN
        RETURN NULL;
    END IF;
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling']) WITH ORDINALITY AS kinds(kind,ordinal)
        JOIN jsonb_array_elements(settings->'weights') w ON w->>'kind'=kind
        CROSS JOIN LATERAL generate_series(1,(w->>'weight')::INTEGER) weight_slot;
    pos := s.ordinary_position % cardinality(rotation);
    promote := s.successful_claims+1-s.last_promoted_at >= (settings->>'promotion_interval')::BIGINT;
    overdue_before := (clock_timestamp() AT TIME ZONE 'UTC')-(settings->>'overdue_seconds')::INTEGER*interval '1 second';
    IF promote THEN
        -- The existing status/created_at index proves absence cheaply. A due
        -- promotion must not force every ordinary poll to inspect all heads
        -- while the queue is still young. Eligibility is checked below.
        SELECT coalesce(min(created_at)<=overdue_before,FALSE) INTO promote
            FROM public.tasks WHERE status='queued';
    END IF;
    WITH occupied AS MATERIALIZED (
        SELECT * FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL
    ), totals AS (SELECT count(*) FILTER (WHERE internal) AS internal,
        count(*) FILTER (WHERE NOT internal) AS ordinary FROM occupied),
    principals AS (SELECT principal_identity,count(*) AS used FROM occupied WHERE NOT internal GROUP BY principal_identity),
    kinds AS (SELECT kind,count(*) AS used FROM occupied GROUP BY kind),
    collections AS (SELECT identity FROM occupied CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE NOT internal GROUP BY identity HAVING count(*) >= (p.policy #>> '{collection,executing}')::BIGINT),
    distances AS (SELECT kind,min((ordinal-1-pos+cardinality(rotation)) % cardinality(rotation)) AS distance
        FROM unnest(rotation) WITH ORDINALITY AS kinds(kind,ordinal) GROUP BY kind),
    groups AS NOT MATERIALIZED (
        SELECT service.*,d.distance,
            CASE WHEN promote THEN 0 ELSE d.distance END AS lane_distance,
            CASE WHEN promote THEN 0 ELSE service.last_served END AS lane_served
        FROM hubuum_control.task_principal_service service
        JOIN distances d USING(kind) CROSS JOIN totals
        LEFT JOIN principals ON principals.principal_identity=service.principal_identity
        LEFT JOIN kinds ON kinds.kind=service.kind
        JOIN jsonb_array_elements(p.policy->'kinds') limits ON limits->>'kind'=service.kind
        WHERE service.kind=ANY(supported)
        AND coalesce(kinds.used,0) < (limits #>> '{capacity,executing}')::BIGINT
        AND ((service.kind IN ('reindex','schema_validation') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND hubuum_control.task_row_admission_allowed(t)
                AND coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
                    '00000000-0000-0000-0000-000000000000'::UUID)=g.principal_identity
                -- Keep eligibility as a per-row lookup so LIMIT can stop the
                -- ordered queue index. A join can sort the entire backlog first.
                AND (SELECT a.identity_resolved AND a.lease_token IS NULL
                    AND a.cumulative_input_bytes::NUMERIC+a.resident_input_bytes <= (p.policy->>'cumulative_input_bytes_per_task')::BIGINT
                    AND (a.internal OR NOT EXISTS (SELECT 1 FROM collections c WHERE c.identity=ANY(a.collection_identities)))
                    FROM hubuum_control.task_accounting a WHERE a.task_id=t.id AND a.generation=p.generation)
            ORDER BY t.created_at,t.id FOR UPDATE OF t SKIP LOCKED LIMIT 1
        ) candidate
    CROSS JOIN LATERAL (SELECT promote AND candidate.created_at <= overdue_before AS promoted) promotion
    -- Preserve the sorted group prefix so ordinary claims can stop after the
    -- first eligible service-history tie. Promotion compares every queue head
    -- by age instead: both prefix keys are zero on those turns.
    ORDER BY g.lane_distance,g.lane_served,promotion.promoted DESC,
        CASE WHEN promotion.promoted THEN candidate.created_at END,CASE WHEN promotion.promoted THEN candidate.id END,
        g.distance,g.last_served,candidate.created_at,candidate.id LIMIT 1;
    IF NOT FOUND THEN RETURN NULL; END IF;
    UPDATE hubuum_control.task_scheduler SET successful_claims=successful_claims+1,
        promoted_claims=promoted_claims+CASE WHEN selected.promoted THEN 1 ELSE 0 END,
        last_promoted_at=CASE WHEN selected.promoted THEN successful_claims+1 ELSE last_promoted_at END,
        ordinary_position=CASE WHEN selected.promoted THEN ordinary_position ELSE (pos+selected.distance+1) % cardinality(rotation) END WHERE singleton;
    INSERT INTO hubuum_control.task_principal_service VALUES(selected.kind,selected.principal,s.successful_claims+1)
        ON CONFLICT(kind,principal_identity) DO UPDATE SET last_served=EXCLUDED.last_served;
    UPDATE hubuum_control.task_workers SET last_claim_sequence=s.successful_claims+1,last_claim_promoted=selected.promoted,
        task_identity=(SELECT task_identity FROM hubuum_control.task_accounting WHERE task_id=selected.id AND generation=p.generation)
        WHERE worker_identity=worker;
    RETURN selected.id;
END
$function$;
-- End idle_task_scheduling

-- Begin history_lifecycle
-- Compact UTF-8 JSON v1, with normalized plain decimal numbers. This is a
-- logical record measure, not PostgreSQL heap/index or compressed storage size.
CREATE FUNCTION hubuum_control.history_logical_bytes_v1(input_data JSONB, depth INTEGER)
RETURNS BIGINT LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE
SET search_path=pg_catalog AS $function$
DECLARE result BIGINT;
BEGIN
    IF depth NOT BETWEEN 0 AND 128 THEN
        RAISE EXCEPTION 'Logical history JSON exceeds the v1 depth bound' USING ERRCODE='23514';
    END IF;
    CASE jsonb_typeof(input_data)
        WHEN 'object' THEN
            SELECT 2 + coalesce(sum(octet_length(convert_to(to_jsonb(entry.key)::TEXT,'UTF8'))
                + 1 + hubuum_control.history_logical_bytes_v1(entry.value,depth+1)),0)
                + greatest(count(*)-1,0) INTO result FROM jsonb_each(input_data) entry;
        WHEN 'array' THEN
            SELECT 2 + coalesce(sum(hubuum_control.history_logical_bytes_v1(entry.value,depth+1)),0)
                + greatest(count(*)-1,0) INTO result FROM jsonb_array_elements(input_data) entry(value);
        WHEN 'number' THEN
            result:=octet_length(convert_to(trim_scale((input_data #>> '{}')::NUMERIC)::TEXT,'UTF8'));
        ELSE result:=octet_length(convert_to(input_data::TEXT,'UTF8'));
    END CASE;
    RETURN result;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.history_logical_bytes_v1(JSONB,INTEGER) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_logical_bytes_v1(input_data JSONB) RETURNS BIGINT
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SECURITY DEFINER
SET search_path=pg_catalog RETURN hubuum_control.history_logical_bytes_v1(input_data,0);
REVOKE ALL ON FUNCTION public.hubuum_history_logical_bytes_v1(JSONB) FROM PUBLIC;

-- No references into replaceable application tables. Original policy/hold
-- identities and clocks survive logical replacement.
-- Immutable read decisions exclude physical-removal receipts. Material remains
-- the complete retained authority; stored scalars avoid decoding it per guard.
CREATE FUNCTION hubuum_control.history_read_revision(material JSONB) RETURNS BIGINT
LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog AS $function$
    SELECT jsonb_array_length(material #> '{authority,policies}')::BIGINT
        + jsonb_array_length(material #> '{authority,holds}')::BIGINT
        + coalesce((SELECT sum(1 + CASE WHEN intent->'cancellation' IS DISTINCT FROM 'null'::JSONB THEN 1 ELSE 0 END)
            FROM jsonb_array_elements(coalesce(material #> '{authority,expiry}','[]'::JSONB)) intent),0)
$function$;
REVOKE ALL ON FUNCTION hubuum_control.history_read_revision(JSONB) FROM PUBLIC;

CREATE TABLE hubuum_control.history_lifecycle_control (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    material JSONB NOT NULL CHECK (octet_length(material::text) <= 4194304),
    authority_revision BIGINT GENERATED ALWAYS AS ((material #>> '{authority,revision}')::BIGINT) STORED,
    read_revision BIGINT GENERATED ALWAYS AS (hubuum_control.history_read_revision(material)) STORED
);
INSERT INTO hubuum_control.history_lifecycle_control(id,material) VALUES
    (1, '{"authority":{"revision":"0","policies":[],"holds":[]},"previews":[]}');
REVOKE ALL ON hubuum_control.history_lifecycle_control FROM PUBLIC;

-- Payload-free projection retained through logical replacement and copy removal.
-- Only protected control operations maintain it; runtime reads use the predicates.
CREATE TABLE hubuum_control.history_expiry_members (
    family TEXT NOT NULL CHECK (family IN ('collection','class','object','class_relation','object_relation','export_template','remote_target','computed_definitions','class_schema')),
    resource_uuid UUID NOT NULL,
    version_uuid UUID NOT NULL,
    intent_uuid UUID NOT NULL,
    valid_from TIMESTAMPTZ NOT NULL,
    -- Equality retains a native deletion point, whose exclusion protects the
    -- subsequent gap just like the older unbounded deletion representation.
    valid_to TIMESTAMPTZ CHECK (valid_to IS NULL OR valid_to >= valid_from),
    PRIMARY KEY (family,resource_uuid,version_uuid)
);
-- The table is new and empty in this transaction; the timeouts above bound DDL waits.
CREATE INDEX history_expiry_members_as_of ON hubuum_control.history_expiry_members(family,resource_uuid,valid_from); -- hubuum-compat: bounded-transactional-index
REVOKE ALL ON hubuum_control.history_expiry_members FROM PUBLIC;

ALTER TABLE hubuum_control.runtime_registrations ADD COLUMN history_protocol SMALLINT NOT NULL DEFAULT 0 CHECK (history_protocol IN (0,1));

CREATE TABLE hubuum_control.history_publication_control (
    id SMALLINT PRIMARY KEY CHECK (id=1),
    generation BIGINT NOT NULL DEFAULT 0 CHECK (generation>=0),
    admission_revision BIGINT NOT NULL DEFAULT 0 CHECK (admission_revision>=0)
);
INSERT INTO hubuum_control.history_publication_control(id) VALUES(1);
CREATE TABLE hubuum_control.history_publication_owners (
    id UUID PRIMARY KEY,
    ownership_token UUID NOT NULL,
    runtime_id UUID NOT NULL,
    isolation JSONB,
    incarnation UUID NOT NULL,
    deletion_revision BIGINT NOT NULL CHECK (deletion_revision>=0),
    history_revision BIGINT NOT NULL CHECK (history_revision>=0),
    read_revision BIGINT NOT NULL CHECK (read_revision>=0),
    generation BIGINT NOT NULL CHECK (generation>=0),
    kind TEXT NOT NULL CHECK (kind IN ('http_response','task_output','backup','export','archive_read')),
    -- Original API occupancy is a retained binding, not publication lifetime.
    -- No FK/cascade: exact API settlement must neither remove this obligation
    -- nor wait on a history parent that itself waits for API-owner SHARE.
    api_request_owner UUID CHECK (api_request_owner IS NULL OR api_request_owner <> '00000000-0000-0000-0000-000000000000'),
    admitted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    producer_count SMALLINT NOT NULL DEFAULT 0 CHECK (producer_count IN (0,1)),
    producer_assigned BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK (producer_count=0 OR producer_assigned)
);
-- One assignment per parent lifetime. A retired tombstone prevents accidental
-- slot reuse; loss/drop/timeout never decrements the occupied parent counter.
CREATE TABLE hubuum_control.history_publication_producers (
    id UUID NOT NULL CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    ownership_token UUID NOT NULL,
    publication_id UUID PRIMARY KEY,
    publication_ownership UUID NOT NULL,
    retired BOOLEAN NOT NULL DEFAULT FALSE
);
REVOKE ALL ON hubuum_control.history_publication_producers FROM PUBLIC;
-- One claim per parent lifetime. No foreign key, trigger or secondary unique
-- key: no cross-parent index conflict can wait while holding another parent.
-- Claims and their captured input survive restore and remain charged until an
-- exact independently proven outcome/reconciliation is supported.
CREATE TABLE hubuum_control.history_archive_publication_claims (
    publication_id UUID PRIMARY KEY,
    publication_ownership UUID NOT NULL,
    producer_id UUID NOT NULL,
    producer_ownership UUID NOT NULL,
    capture_id UUID NOT NULL,
    material BYTEA NOT NULL,
    encoded_intent BYTEA NOT NULL CHECK(octet_length(encoded_intent)>0),
    request_commitment BYTEA GENERATED ALWAYS AS (pg_catalog.sha256(material)) STORED,
    intent_commitment BYTEA GENERATED ALWAYS AS (pg_catalog.sha256(encoded_intent)) STORED,
    retained_bytes INTEGER GENERATED ALWAYS AS (octet_length(material)+octet_length(encoded_intent)+128) STORED CHECK(retained_bytes BETWEEN 129 AND 262272),
    reserved_artifact_bytes BIGINT NOT NULL DEFAULT 16777216 CHECK(reserved_artifact_bytes=16777216),
    CHECK(octet_length(material)+octet_length(encoded_intent)<=262144),
    CHECK ((pg_catalog.convert_from(material,'UTF8')::JSONB->>'capture')::UUID=capture_id)
);
REVOKE ALL ON hubuum_control.history_archive_publication_claims FROM PUBLIC;
ALTER TABLE hubuum_control.history_publication_producers ADD COLUMN publication_claimed BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE hubuum_control.history_archive_captures ADD COLUMN publication_claimed BOOLEAN NOT NULL DEFAULT FALSE;

-- Both indexes cover the new, still-empty owner table under the same DDL timeouts.
CREATE INDEX history_publication_runtime ON hubuum_control.history_publication_owners(runtime_id); -- hubuum-compat: bounded-transactional-index
CREATE INDEX history_publication_generation ON hubuum_control.history_publication_owners(generation); -- hubuum-compat: bounded-transactional-index
REVOKE ALL ON hubuum_control.history_publication_control,hubuum_control.history_publication_owners FROM PUBLIC;

-- Productive entry takes this gate AFTER application/deletion authority and
-- BEFORE API-owner validation. Owner validation follows the API-owner gate.
CREATE FUNCTION public.hubuum_history_read_authority(runtime UUID, ownership UUID, write_mode BOOLEAN)
RETURNS SMALLINT LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE material JSONB; protocol SMALLINT;
BEGIN
    IF write_mode IS TRUE THEN
        -- Control commits recheck application authority. Pin it before history
        -- UPDATE so concurrent registration cannot hold app and wait on history
        -- while this transaction later waits on app. Exposure alone is a read.
        PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'Deletion authority is unavailable'; END IF;
        PERFORM 1 FROM hubuum_control.application_control WHERE id=1 FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'Application authority is unavailable'; END IF;
        PERFORM 1 FROM hubuum_control.history_lifecycle_control c WHERE id=1 FOR UPDATE;
    ELSE
        PERFORM 1 FROM hubuum_control.history_lifecycle_control c WHERE id=1 FOR SHARE;
    END IF;
    IF NOT FOUND THEN RAISE EXCEPTION 'History authority is unavailable'; END IF;
    IF runtime IS NULL AND ownership IS NULL THEN
        SELECT c.material INTO material FROM hubuum_control.history_lifecycle_control c WHERE id=1;
        IF coalesce(material #> '{authority,expiry}','[]'::JSONB)<>'[]'::JSONB
            OR EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members) THEN
            RAISE EXCEPTION 'Retained history requires an owned publication scope';
        END IF;
        RETURN 0;
    END IF;
    SELECT r.history_protocol INTO protocol FROM hubuum_control.runtime_registrations r
        WHERE r.id=runtime AND r.ownership_token=ownership;
    IF NOT FOUND OR protocol NOT IN (0,1) THEN RAISE EXCEPTION 'History runtime ownership is unavailable'; END IF;
    IF protocol=0 THEN
        SELECT c.material INTO material FROM hubuum_control.history_lifecycle_control c WHERE id=1;
    END IF;
    IF protocol=0 AND (coalesce(material #> '{authority,expiry}','[]'::JSONB)<>'[]'::JSONB
        OR EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members)) THEN
        RAISE EXCEPTION 'Legacy history producer is fenced by retained expiry';
    END IF;
    RETURN protocol;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_read_authority(UUID,UUID,BOOLEAN) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_publication_generation() RETURNS BIGINT
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT generation FROM hubuum_control.history_publication_control WHERE id=1
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_publication_generation() FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_publication_admit(identity UUID, ownership UUID, producer_kind TEXT,
    runtime UUID, runtime_ownership UUID, incarnation UUID, deletion_revision BIGINT,
    history_revision BIGINT, expected_generation BIGINT, original_api_owner UUID)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    IF identity IS NULL OR ownership IS NULL OR producer_kind IS NULL
        OR producer_kind NOT IN ('http_response','task_output','backup','export','archive_read') THEN RETURN FALSE; END IF;
    IF public.hubuum_application_execution_allowed(runtime,runtime_ownership,incarnation,deletion_revision) IS NOT TRUE THEN RETURN FALSE; END IF;
    IF producer_kind='archive_read' THEN
        -- Legacy archive bridge: read_authority itself rejects retained expiry.
        PERFORM public.hubuum_history_read_authority(runtime,runtime_ownership,FALSE);
    ELSIF public.hubuum_history_read_authority(runtime,runtime_ownership,FALSE) IS DISTINCT FROM 1 THEN
        RETURN FALSE;
    END IF;
    IF (SELECT authority_revision FROM hubuum_control.history_lifecycle_control WHERE id=1) IS DISTINCT FROM history_revision THEN RETURN FALSE; END IF;
    -- Authority -> API -> publication-control/parent. Never reacquire API
    -- during exact owner settlement, or after acquiring a child/parent lock.
    IF original_api_owner IS NOT NULL THEN
        PERFORM public.hubuum_api_request_execution(original_api_owner);
    END IF;
    -- Touching this tuple serializes capacity and rejects retained RR snapshots.
    UPDATE hubuum_control.history_publication_control SET admission_revision=admission_revision+1
        WHERE id=1 AND generation=expected_generation;
    IF NOT FOUND OR (SELECT count(*) FROM hubuum_control.history_publication_owners)>=256
        OR (SELECT count(*) FROM hubuum_control.history_publication_owners WHERE runtime_id=runtime)>=64 THEN RETURN FALSE; END IF;
    INSERT INTO hubuum_control.history_publication_owners(id,ownership_token,runtime_id,isolation,incarnation,deletion_revision,history_revision,read_revision,generation,kind,api_request_owner)
        SELECT identity,ownership,runtime,r.isolation,incarnation,deletion_revision,history_revision,
            (SELECT c.read_revision FROM hubuum_control.history_lifecycle_control c WHERE c.id=1),
            expected_generation,producer_kind,original_api_owner
        FROM hubuum_control.runtime_registrations r WHERE r.id=runtime AND r.ownership_token=runtime_ownership;
    RETURN FOUND;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_publication_admit(UUID,UUID,TEXT,UUID,UUID,UUID,BIGINT,BIGINT,BIGINT,UUID) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_publication_execution(identity UUID, ownership UUID,
    expected_incarnation UUID, expected_deletion BIGINT, expected_history BIGINT, expected_generation BIGINT,
    expected_kind TEXT DEFAULT NULL, expected_read BIGINT DEFAULT NULL)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE current_history BIGINT; current_read BIGINT;
BEGIN
    -- Authority is held before API/parent ownership. Never refresh the original
    -- owner: only an unassigned task control scope tolerates receipt progress.
    SELECT c.authority_revision,c.read_revision INTO current_history,current_read
        FROM hubuum_control.history_lifecycle_control c WHERE c.id=1;
    IF (SELECT generation FROM hubuum_control.history_publication_control WHERE id=1) IS DISTINCT FROM expected_generation THEN RETURN FALSE; END IF;
    PERFORM 1 FROM hubuum_control.history_publication_owners p
        WHERE p.id=identity AND p.ownership_token=ownership AND p.incarnation=expected_incarnation
        AND p.deletion_revision=expected_deletion AND p.history_revision=expected_history
        AND p.generation=expected_generation
        AND (expected_kind IS NULL OR p.kind=expected_kind)
        AND (expected_read IS NULL OR p.read_revision=expected_read)
        AND (current_history=expected_history OR
            (expected_kind='task_output' AND p.kind='task_output' AND NOT p.producer_assigned
                AND expected_read IS NOT NULL AND current_read=expected_read)) FOR SHARE;
    RETURN FOUND;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_publication_execution(UUID,UUID,UUID,BIGINT,BIGINT,BIGINT,TEXT,BIGINT) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_publication_settle(identity UUID, ownership UUID)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    -- Exact-owner-only: waits its productive SHARE holders, never reacquires
    -- application/history/API-owner locks, and has no timer/reaper path.
    DELETE FROM hubuum_control.history_publication_owners p
        WHERE p.id=identity AND p.ownership_token=ownership AND p.producer_count=0
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.history_archive_publication_claims a WHERE a.publication_id=p.id)
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.history_publication_producers c
            WHERE c.publication_id=p.id AND NOT c.retired);
    IF NOT FOUND THEN RETURN FALSE; END IF;
    DELETE FROM hubuum_control.history_publication_producers c
        WHERE c.publication_id=identity AND c.publication_ownership=ownership AND c.retired;
    RETURN TRUE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_publication_settle(UUID,UUID) FROM PUBLIC;

-- Productive entry already holds deletion/application/history authority before
-- API-owner SHARE. Take parent UPDATE directly (not SHARE then an upgrade).
-- The changed parent tuple and UNIQUE publication_id reject stale RC/RR
-- reservations racing retirement; a serialization failure is never admission.
-- assigned is monotonic even after child settlement. Every same-parent insert
-- must first change that tuple from FALSE, so it cannot wait on an existing
-- child index entry while a settler waits for this parent. The ONLY child unique
-- index is publication_id: cross-parent child nonce collisions cannot conflict.
-- No child FK, trigger, secondary unique index or reinsertion path exists.
CREATE FUNCTION public.hubuum_history_producer_admit(identity UUID, ownership UUID,
    parent UUID, parent_ownership UUID, runtime UUID, runtime_ownership UUID,
    expected_incarnation UUID, expected_deletion BIGINT, expected_history BIGINT,
    expected_generation BIGINT)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    IF identity IS NULL OR identity='00000000-0000-0000-0000-000000000000'
        OR ownership IS NULL THEN RETURN FALSE; END IF;
    IF public.hubuum_application_execution_allowed(runtime,runtime_ownership,expected_incarnation,expected_deletion) IS NOT TRUE THEN RETURN FALSE; END IF;
    PERFORM public.hubuum_history_read_authority(runtime,runtime_ownership,FALSE);
    IF (SELECT generation FROM hubuum_control.history_publication_control WHERE id=1) IS DISTINCT FROM expected_generation
        OR (SELECT authority_revision FROM hubuum_control.history_lifecycle_control WHERE id=1) IS DISTINCT FROM expected_history THEN RETURN FALSE; END IF;
    UPDATE hubuum_control.history_publication_owners p SET producer_count=1,producer_assigned=TRUE
        WHERE p.id=parent AND p.ownership_token=parent_ownership AND p.runtime_id=runtime
        AND p.incarnation=expected_incarnation AND p.deletion_revision=expected_deletion
        AND p.history_revision=expected_history AND p.generation=expected_generation
        AND p.producer_count=0 AND NOT p.producer_assigned AND NOT EXISTS (
            SELECT 1 FROM hubuum_control.history_publication_producers c WHERE c.publication_id=parent);
    IF NOT FOUND THEN RETURN FALSE; END IF;
    INSERT INTO hubuum_control.history_publication_producers(id,ownership_token,publication_id,publication_ownership)
        VALUES(identity,ownership,parent,parent_ownership);
    RETURN TRUE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_producer_admit(UUID,UUID,UUID,UUID,UUID,UUID,UUID,BIGINT,BIGINT,BIGINT) FROM PUBLIC;

-- Exact-owner-only settlement. No application/history/API locks and no current
-- epoch requirement: positively completed old work must still be settleable.
CREATE FUNCTION public.hubuum_history_producer_settle(parent UUID, identity UUID, ownership UUID)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE child hubuum_control.history_publication_producers%ROWTYPE;
BEGIN
    SELECT c.* INTO child FROM hubuum_control.history_publication_producers c
        WHERE c.publication_id=parent AND c.id=identity AND c.ownership_token=ownership FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    IF child.publication_claimed THEN RETURN FALSE; END IF;
    IF child.retired THEN RETURN TRUE; END IF;
    UPDATE hubuum_control.history_publication_owners p SET producer_count=0
        WHERE p.id=child.publication_id AND p.ownership_token=child.publication_ownership
        AND p.producer_count=1;
    IF NOT FOUND THEN RAISE EXCEPTION 'History producer counter is inconsistent'; END IF;
    UPDATE hubuum_control.history_publication_producers SET retired=TRUE WHERE publication_id=parent;
    RETURN TRUE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_producer_settle(UUID,UUID,UUID) FROM PUBLIC;

-- Productive archive entry already owns application/history/API authority.
-- Child SHARE is FIRST. Contended settlement rejects immediately; no spin,
-- deadline refresh, counter release or inference from contention is permitted.
CREATE FUNCTION public.hubuum_history_producer_execution(parent UUID, identity UUID, ownership UUID)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    PERFORM 1 FROM hubuum_control.history_publication_producers c
        WHERE c.publication_id=parent AND c.id=identity AND c.ownership_token=ownership
            AND NOT c.retired FOR SHARE NOWAIT;
    RETURN FOUND;
EXCEPTION WHEN lock_not_available THEN
    RETURN FALSE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_producer_execution(UUID,UUID,UUID) FROM PUBLIC;

-- Claim admission is productive, but needs child UPDATE at its OUTERMOST
-- validator before parent SHARE. NOWAIT prohibits upgrade cycles and retry/spin.
-- Touching that tuple is essential: an old RR settlement snapshot must conflict,
-- rather than miss a claim inserted after its snapshot and retire the parent.
CREATE FUNCTION public.hubuum_history_producer_claim_execution(parent UUID, identity UUID, ownership UUID)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    PERFORM 1 FROM hubuum_control.history_publication_producers c
        WHERE c.publication_id=parent AND c.id=identity AND c.ownership_token=ownership
            AND NOT c.retired AND NOT c.publication_claimed FOR UPDATE NOWAIT;
    RETURN FOUND;
EXCEPTION WHEN lock_not_available THEN RETURN FALSE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_producer_claim_execution(UUID,UUID,UUID) FROM PUBLIC;

-- The specialized entry already holds authority/API, child UPDATE NOWAIT and
-- parent SHARE. Capture is the next target. Every same-parent admission holds
-- that exact child lock, so a duplicate cannot wait on the PK behind a settler.
CREATE FUNCTION public.hubuum_history_archive_publication_claim(parent UUID, parent_ownership UUID,
    producer UUID, producer_ownership UUID, runtime UUID, runtime_ownership UUID, manifest_wire BYTEA, encoded_intent BYTEA, expected_capture JSONB)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE manifest JSONB; source UUID; execution_cutoff TIMESTAMPTZ;
BEGIN
    -- Reject aggregate metadata overflow before decoding or touching authority.
    IF manifest_wire IS NULL OR encoded_intent IS NULL
        OR octet_length(manifest_wire)=0 OR octet_length(encoded_intent)=0
        OR octet_length(manifest_wire)>262144 OR octet_length(encoded_intent)>262144
        OR octet_length(manifest_wire)+octet_length(encoded_intent)>262144 THEN RETURN FALSE; END IF;
    manifest := pg_catalog.convert_from(manifest_wire,'UTF8')::JSONB;
    source := (manifest->>'capture')::UUID;
    execution_cutoff := LEAST((manifest->>'available_until')::TIMESTAMPTZ,
        COALESCE((manifest #>> '{execution,deadline}')::TIMESTAMPTZ,
            (manifest->>'available_until')::TIMESTAMPTZ));
    IF execution_cutoff IS NULL OR execution_cutoff<=clock_timestamp() THEN RETURN FALSE; END IF;
    -- Raw SQL callers must also establish original authority before any owner
    -- lock. The specialized SDK entry already owns these exact locks; no
    -- authority is refreshed or substituted after API validation.
    IF (expected_capture->>'runtime')::UUID IS DISTINCT FROM runtime
        OR public.hubuum_application_execution_allowed(runtime,runtime_ownership,
            (expected_capture #>> '{fence,incarnation}')::UUID,
            (expected_capture #>> '{fence,revision}')::BIGINT) IS NOT TRUE THEN RETURN FALSE; END IF;
    PERFORM public.hubuum_history_read_authority(runtime,runtime_ownership,FALSE);
    IF public.hubuum_history_producer_claim_execution(parent,producer,producer_ownership) IS NOT TRUE THEN RETURN FALSE; END IF;
    PERFORM 1 FROM hubuum_control.history_publication_owners p
        WHERE p.id=parent AND p.ownership_token=parent_ownership AND p.producer_count=1
        AND p.kind='archive_read' AND p.runtime_id=runtime
        AND p.incarnation=(expected_capture #>> '{fence,incarnation}')::UUID
        AND p.deletion_revision=(expected_capture #>> '{fence,revision}')::BIGINT
        AND p.history_revision=(SELECT authority_revision FROM hubuum_control.history_lifecycle_control WHERE id=1)
        AND p.generation=(SELECT generation FROM hubuum_control.history_publication_control WHERE id=1) FOR SHARE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    IF EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims c WHERE c.publication_id=parent)
        OR (manifest #>> '{execution,parent}')::UUID IS DISTINCT FROM parent
        OR (manifest #>> '{execution,child}')::UUID IS DISTINCT FROM producer
        OR manifest->'execution' IS DISTINCT FROM expected_capture->'execution' THEN RETURN FALSE; END IF;
    UPDATE hubuum_control.history_archive_captures c SET publication_claimed=TRUE
        WHERE c.id=source AND NOT c.publication_claimed AND c.expires_at>clock_timestamp()
        AND c.material-'reserved_read_bytes'=expected_capture-'reserved_read_bytes';
    IF NOT FOUND THEN RETURN FALSE; END IF;
    INSERT INTO hubuum_control.history_archive_publication_claims
        (publication_id,publication_ownership,producer_id,producer_ownership,capture_id,material,encoded_intent)
        VALUES(parent,parent_ownership,producer,producer_ownership,source,manifest_wire,encoded_intent);
    UPDATE hubuum_control.history_publication_producers c SET publication_claimed=TRUE
        WHERE c.publication_id=parent AND c.id=producer AND c.ownership_token=producer_ownership;
    RETURN TRUE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_publication_claim(UUID,UUID,UUID,UUID,UUID,UUID,BYTEA,BYTEA,JSONB) FROM PUBLIC;

-- Producer declarations are durable registrations, never heartbeats. Serialize
-- registration with first intent admission through application/history tuples.
CREATE FUNCTION public.hubuum_history_runtime_register(registration UUID, ownership UUID, isolation_domain JSONB, protocol SMALLINT)
RETURNS BOOLEAN LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE archive_requires_legacy BOOLEAN;
BEGIN
    IF protocol IS NULL OR protocol NOT IN (0,1) THEN RAISE EXCEPTION 'Unsupported history producer protocol'; END IF;
    -- An independently installed archive reader may deliberately support only
    -- Legacy registration. Never advertise the combined producer as OnlineV1
    -- until its real read/publication gate replaces that restriction. The fixed
    -- optional SQL hook avoids an unlanded SDK or archive implementation join.
    IF protocol=1 AND to_regprocedure('public.hubuum_archive_history_requires_legacy_runtime()') IS NOT NULL THEN
        EXECUTE 'SELECT public.hubuum_archive_history_requires_legacy_runtime()' INTO archive_requires_legacy;
        IF archive_requires_legacy IS DISTINCT FROM FALSE THEN RETURN FALSE; END IF;
    END IF;
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Deletion authority is unavailable; runtime startup denied'; END IF;
    UPDATE hubuum_control.application_control SET incarnation=incarnation WHERE id=1;
    IF NOT FOUND THEN RAISE EXCEPTION 'Application control is unavailable; runtime startup denied'; END IF;
    IF public.hubuum_deletion_exposure_allowed() IS NOT TRUE OR
       (SELECT count(*) FROM hubuum_control.runtime_registrations)>=1024 THEN RETURN FALSE; END IF;
    -- A locking read also rejects a stale repeatable-read snapshot after an
    -- intent changed this tuple; app SHARE/UPDATE waiting alone is insufficient.
    PERFORM 1 FROM hubuum_control.history_lifecycle_control WHERE id=1 FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'History authority is unavailable; runtime startup denied'; END IF;
    IF protocol=0 AND (EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members)
        OR EXISTS(SELECT 1 FROM hubuum_control.history_lifecycle_control WHERE id=1
            AND coalesce(material #> '{authority,expiry}','[]'::JSONB)<>'[]'::JSONB)) THEN RETURN FALSE; END IF;
    INSERT INTO hubuum_control.runtime_registrations(id,ownership_token,isolation,history_protocol)
        VALUES(registration,ownership,isolation_domain,protocol);
    RETURN TRUE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_runtime_register(UUID,UUID,JSONB,SMALLINT) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_register_runtime_isolated(registration UUID, ownership UUID, isolation_domain JSONB)
RETURNS BOOLEAN LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT public.hubuum_history_runtime_register(registration,ownership,isolation_domain,0::SMALLINT)
$function$;
CREATE FUNCTION public.hubuum_register_history_runtime(registration UUID, ownership UUID, isolation_domain JSONB)
RETURNS BOOLEAN LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT public.hubuum_history_runtime_register(registration,ownership,isolation_domain,1::SMALLINT)
$function$;
REVOKE ALL ON FUNCTION public.hubuum_register_history_runtime(UUID,UUID,JSONB) FROM PUBLIC;

-- Internal protocol check only: this is not intent validation or deletion
-- permission. Native admission is separate from the generic policy CAS below.
CREATE FUNCTION public.hubuum_history_producers_fenced(expected_incarnation UUID, expected_deletion BIGINT)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1
        AND (material->>'revision')::BIGINT=expected_deletion FOR SHARE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    PERFORM 1 FROM hubuum_control.application_control WHERE id=1
        AND incarnation=expected_incarnation FOR SHARE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    PERFORM 1 FROM hubuum_control.history_lifecycle_control WHERE id=1 FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    RETURN NOT EXISTS(SELECT 1 FROM hubuum_control.runtime_registrations WHERE history_protocol<>1);
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_producers_fenced(UUID,BIGINT) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_version_visible(history_family TEXT, evidence JSONB)
RETURNS BOOLEAN LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE resource UUID; version UUID; captured_references JSONB; unknown_source BOOLEAN;
    source_path TEXT; source_version UUID;
BEGIN
    -- Preserve pre-expiry legacy reads. Once this family has retained authority,
    -- missing correspondence cannot establish that a copy is unrelated.
    IF NOT EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members WHERE family=history_family) THEN RETURN TRUE; END IF;
    IF evidence #>> '{subject,kind}' IS DISTINCT FROM 'resource'
       OR evidence #>> '{subject,identity,state}' IS DISTINCT FROM 'known'
       OR evidence #>> '{subject,identity,identity}' IS NULL
       OR evidence #>> '{subject,version}' IS NULL THEN RETURN FALSE; END IF;
    resource := (evidence #>> '{subject,identity,identity}')::UUID;
    version := (evidence #>> '{subject,version}')::UUID;
    captured_references := coalesce(evidence->'references','{}'::JSONB);
    unknown_source := EXISTS(SELECT 1 FROM jsonb_object_keys(captured_references) AS source_keys(path)
        WHERE starts_with(path,'/restore_unknown_source_versions/'))
        OR (substring(version::TEXT FROM 15 FOR 1)='8'
            AND NOT EXISTS(SELECT 1 FROM jsonb_object_keys(captured_references) AS source_keys(path)
                WHERE starts_with(path,'/restore_source_versions/')));
    IF unknown_source THEN
        RETURN NOT EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members retained
            WHERE retained.family=history_family AND retained.resource_uuid=resource);
    END IF;
    -- Keep exact copies and each captured ancestor as primary-key probes. An
    -- OR over all retained versions makes every ordinary source row scan the
    -- resource's complete exclusion set, including during dependency checks.
    IF EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members retained
        WHERE retained.family=history_family AND retained.resource_uuid=resource
          AND retained.version_uuid=version) THEN RETURN FALSE; END IF;
    FOR source_path IN SELECT path FROM jsonb_object_keys(captured_references) source_keys(path)
        WHERE path ~ '^/restore_source_versions/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
    LOOP
        source_version := substring(source_path FROM length('/restore_source_versions/')+1)::UUID;
        IF captured_references->source_path = jsonb_build_object('kind','version','reference',
                jsonb_build_object('state','known','identity',source_version))
            AND EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members retained
                WHERE retained.family=history_family AND retained.resource_uuid=resource
                  AND retained.version_uuid=source_version) THEN RETURN FALSE; END IF;
    END LOOP;
    RETURN TRUE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_version_visible(TEXT,JSONB) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_as_of_visible(history_family TEXT, evidence JSONB, at_time TIMESTAMPTZ, selected_from TIMESTAMPTZ)
RETURNS BOOLEAN LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT public.hubuum_history_version_visible(history_family,evidence)
       AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members
        WHERE family=history_family
          AND resource_uuid=(evidence #>> '{subject,identity,identity}')::UUID
          AND valid_from<=at_time AND (valid_to IS NULL OR valid_to=valid_from OR at_time<valid_to)
          AND valid_from>=selected_from)
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_as_of_visible(TEXT,JSONB,TIMESTAMPTZ,TIMESTAMPTZ) FROM PUBLIC;

-- A physically missing payload cannot supply its own resource identity. Use
-- only the original request binding; never infer it from a different version.
CREATE FUNCTION public.hubuum_history_requested_as_of_visible(history_family TEXT, resource UUID, at_time TIMESTAMPTZ)
RETURNS BOOLEAN LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT resource IS NOT NULL AND at_time IS NOT NULL
       AND history_family IN ('collection','class','object','class_relation','object_relation','export_template','remote_target','computed_definitions','class_schema')
       AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members
        WHERE family=history_family AND resource_uuid=resource
          AND valid_from<=at_time AND (valid_to IS NULL OR valid_to=valid_from OR at_time<valid_to))
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_requested_as_of_visible(TEXT,UUID,TIMESTAMPTZ) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_expiry_sync() RETURNS VOID
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    -- Never discard an exclusion to repair a conflicting or older projection.
    IF EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members retained WHERE NOT EXISTS(
        SELECT 1 FROM hubuum_control.history_lifecycle_control control,
          LATERAL jsonb_array_elements(coalesce(control.material #> '{authority,expiry}','[]'::JSONB)) intent,
          LATERAL jsonb_array_elements(intent #> '{manifest,members}') member
        WHERE member->>'family'=retained.family
          AND (member #>> '{target,resource}')::UUID=retained.resource_uuid
          AND (member #>> '{target,version}')::UUID=retained.version_uuid
          AND (intent #>> '{manifest,identity}')::UUID=retained.intent_uuid
          AND (member #>> '{read_span,valid_from}')::TIMESTAMPTZ=retained.valid_from
          AND (member #>> '{read_span,valid_to}')::TIMESTAMPTZ IS NOT DISTINCT FROM retained.valid_to
    )) THEN RAISE EXCEPTION 'Retained history exclusion conflicts with control authority'; END IF;
    INSERT INTO hubuum_control.history_expiry_members(family,resource_uuid,version_uuid,intent_uuid,valid_from,valid_to)
    SELECT member->>'family',(member #>> '{target,resource}')::UUID,(member #>> '{target,version}')::UUID,
        (intent #>> '{manifest,identity}')::UUID,(member #>> '{read_span,valid_from}')::TIMESTAMPTZ,
        (member #>> '{read_span,valid_to}')::TIMESTAMPTZ
    FROM hubuum_control.history_lifecycle_control control,
      LATERAL jsonb_array_elements(coalesce(control.material #> '{authority,expiry}','[]'::JSONB)) intent,
      LATERAL jsonb_array_elements(intent #> '{manifest,members}') member
    ON CONFLICT (family,resource_uuid,version_uuid) DO NOTHING;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_expiry_sync() FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_lifecycle_capture() RETURNS JSONB
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $function$
    SELECT jsonb_build_object('observed_at', clock_timestamp(), 'control', h.material, 'incarnation', a.incarnation,
        'deletion_revision', d.material->>'revision')
    FROM hubuum_control.deletion_authority d
    CROSS JOIN hubuum_control.application_control a
    CROSS JOIN hubuum_control.history_lifecycle_control h
    WHERE d.id=1 AND a.id=1 AND h.id=1
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_lifecycle_capture() FROM PUBLIC;

-- The operation accepts a validated Rust transition and still fences exact
-- authority and application incarnation in the database. It grants no table access.
CREATE FUNCTION public.hubuum_history_lifecycle_commit(expected JSONB, replacement JSONB, expected_incarnation UUID, expected_deletion BIGINT)
RETURNS TEXT LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE current_material JSONB; old_authority JSONB; new_authority JSONB;
    previous_count INTEGER; next_count INTEGER; additions INTEGER; pending_completions INTEGER; pending_size INTEGER;
    old_size JSONB; new_size JSONB;
    new_policy JSONB; issued JSONB; old_preview JSONB; next_preview JSONB; decision_at TIMESTAMPTZ; issued_at TIMESTAMPTZ; expires_at TIMESTAMPTZ;
BEGIN
    PERFORM id FROM hubuum_control.deletion_authority WHERE id=1
        AND (material->>'revision')::BIGINT=expected_deletion FOR SHARE;
    IF NOT FOUND THEN RETURN 'authority_changed'; END IF;
    PERFORM id FROM hubuum_control.application_control WHERE id=1
        AND incarnation=expected_incarnation FOR SHARE;
    IF NOT FOUND THEN RETURN 'authority_changed'; END IF;
    SELECT material INTO current_material FROM hubuum_control.history_lifecycle_control WHERE id=1 FOR UPDATE;
    IF current_material->'authority' IS DISTINCT FROM expected->'authority' THEN RETURN 'authority_changed'; END IF;
    IF current_material IS DISTINCT FROM expected THEN RETURN 'previews_changed'; END IF;
    IF replacement=current_material THEN RETURN 'committed'; END IF;
    -- Generic policy/hold CAS preserves retained expiry byte-for-byte. Native
    -- intent/outcome admission needs its separate protected executor boundary.
    IF replacement #> '{authority,expiry}' IS DISTINCT FROM current_material #> '{authority,expiry}'
       THEN RETURN 'conflict'; END IF;
    IF jsonb_typeof(replacement) IS DISTINCT FROM 'object'
       OR replacement - ARRAY['authority','previews'] <> '{}'::jsonb
       OR jsonb_typeof(replacement->'authority') IS DISTINCT FROM 'object'
       OR (replacement->'authority') - ARRAY['revision','policies','holds','expiry','size_transitions'] <> '{}'::jsonb
       OR jsonb_typeof(replacement #> '{authority,policies}') IS DISTINCT FROM 'array'
       OR jsonb_typeof(replacement #> '{authority,holds}') IS DISTINCT FROM 'array'
       OR jsonb_typeof(coalesce(replacement #> '{authority,size_transitions}','[]')) IS DISTINCT FROM 'array'
       OR jsonb_typeof(replacement->'previews') IS DISTINCT FROM 'array'
       OR octet_length(replacement::text)>4194304 THEN RETURN 'conflict'; END IF;
    old_authority := current_material->'authority';
    new_authority := replacement->'authority';
    old_size := coalesce(old_authority->'size_transitions','[]'::JSONB);
    new_size := coalesce(new_authority->'size_transitions','[]'::JSONB);
    IF jsonb_array_length(new_size)>1024 THEN RETURN 'conflict'; END IF;
    SELECT count(*) INTO pending_size FROM (
        SELECT DISTINCT ON (value #> '{pressure,policy}') value
        FROM jsonb_array_elements(new_size) WITH ORDINALITY AS entries(value,ordinal)
        ORDER BY value #> '{pressure,policy}',ordinal DESC
    ) latest WHERE value #>> '{pressure,reclaiming}'='true';
    IF jsonb_array_length(new_size)+pending_size>1024 THEN RETURN 'conflict'; END IF;
    IF jsonb_array_length(new_authority->'policies')>4096 OR jsonb_array_length(new_authority->'holds')>4096
       OR jsonb_array_length(replacement->'previews')>256 THEN RETURN 'conflict'; END IF;
    SELECT count(*) INTO pending_completions FROM (
        SELECT DISTINCT ON (value #>> '{hold,identity}') value
        FROM jsonb_array_elements(new_authority->'holds') WITH ORDINALITY AS entries(value,ordinal)
        ORDER BY value #>> '{hold,identity}',ordinal DESC
    ) latest WHERE value->>'transition'='created';
    IF jsonb_array_length(new_authority->'holds')+pending_completions>4096
       OR octet_length(replacement::text)+(pending_completions+pending_size)*1024>4194304 THEN RETURN 'conflict'; END IF;
    -- Prefix comparisons preserve order and exact immutable records. JSONB
    -- containment alone would incorrectly accept reordered or rewritten history.
    IF (SELECT coalesce(jsonb_agg(value ORDER BY ordinal),'[]') FROM jsonb_array_elements(new_authority->'policies') WITH ORDINALITY AS entries(value,ordinal)
          WHERE ordinal<=jsonb_array_length(old_authority->'policies')) <> old_authority->'policies'
       OR (SELECT coalesce(jsonb_agg(value ORDER BY ordinal),'[]') FROM jsonb_array_elements(new_authority->'holds') WITH ORDINALITY AS entries(value,ordinal)
          WHERE ordinal<=jsonb_array_length(old_authority->'holds')) <> old_authority->'holds'
       OR (SELECT coalesce(jsonb_agg(value ORDER BY ordinal),'[]') FROM jsonb_array_elements(new_size) WITH ORDINALITY AS entries(value,ordinal)
          WHERE ordinal<=jsonb_array_length(old_size)) <> old_size THEN RETURN 'conflict'; END IF;
    previous_count := jsonb_array_length(old_authority->'policies')+jsonb_array_length(old_authority->'holds')+jsonb_array_length(old_size);
    next_count := jsonb_array_length(new_authority->'policies')+jsonb_array_length(new_authority->'holds')+jsonb_array_length(new_size);
    additions := next_count-previous_count;
    IF additions NOT IN (0,1) OR jsonb_typeof(new_authority->'revision') IS DISTINCT FROM 'string'
       OR new_authority->>'revision' !~ '^(0|[1-9][0-9]*)$'
       OR (new_authority->>'revision')::BIGINT<>(old_authority->>'revision')::BIGINT+additions THEN RETURN 'conflict'; END IF;
    IF additions=0 AND new_authority<>old_authority THEN RETURN 'conflict'; END IF;
    IF additions=1 AND replacement->'previews'<>current_material->'previews' THEN RETURN 'conflict'; END IF;
    IF jsonb_array_length(new_authority->'policies')>jsonb_array_length(old_authority->'policies') THEN
        new_policy := new_authority->'policies'->-1;
        IF new_policy #>> '{proposal,application,kind}'='retrospective' AND
           (new_policy->'review' IS NULL OR new_policy->'review'='null'::jsonb) THEN RETURN 'conflict'; END IF;
        IF new_policy->'review' IS NOT NULL AND new_policy->'review'<>'null'::jsonb THEN
            SELECT value INTO issued FROM jsonb_array_elements(current_material->'previews')
                WHERE value->'reference'=new_policy #> '{review,reference}';
            IF issued IS NULL OR issued->'proposal'<>new_policy->'proposal'
               OR issued->'principal'<>new_policy->'principal'
               OR new_policy->'review'<>jsonb_build_object('reference',issued->'reference','principal',issued->'principal',
                    'fence',issued->'fence','issued_at',issued->'issued_at','expires_at',issued->'expires_at','coverage',issued #> '{impact,coverage}')
               THEN RETURN 'conflict'; END IF;
        END IF;
    END IF;
    IF additions=0 THEN
        -- Old issuance records can only be retained byte-for-byte or pruned
        -- after their original expiry; they can never be renewed or rewritten.
        FOR old_preview IN SELECT value FROM jsonb_array_elements(current_material->'previews') LOOP
            SELECT value INTO next_preview FROM jsonb_array_elements(replacement->'previews')
                WHERE value #>> '{reference,preview_id}'=old_preview #>> '{reference,preview_id}';
            IF next_preview IS NULL THEN
                IF (old_preview->>'expires_at')::TIMESTAMPTZ>clock_timestamp() THEN RETURN 'conflict'; END IF;
            ELSIF next_preview<>old_preview THEN RETURN 'conflict';
            END IF;
        END LOOP;
        -- An issuance may append one new review alongside pruning expired ones.
        FOR next_preview IN
            SELECT value FROM jsonb_array_elements(replacement->'previews')
            EXCEPT ALL SELECT value FROM jsonb_array_elements(current_material->'previews')
        LOOP
            IF issued IS NOT NULL OR EXISTS (
                SELECT 1 FROM jsonb_array_elements(current_material->'previews')
                WHERE value #> '{reference,preview_id}'=next_preview #> '{reference,preview_id}'
            ) THEN RETURN 'conflict'; END IF;
            issued := next_preview;
        END LOOP;
    END IF;
    IF issued IS NOT NULL THEN
        issued_at := (issued->>'issued_at')::TIMESTAMPTZ;
        expires_at := (issued->>'expires_at')::TIMESTAMPTZ;
        IF issued_at IS NULL OR expires_at IS DISTINCT FROM issued_at + INTERVAL '300 seconds' THEN RETURN 'conflict'; END IF;
        decision_at := clock_timestamp();
        IF issued #>> '{fence,incarnation}' IS DISTINCT FROM expected_incarnation::TEXT
           OR issued #>> '{fence,authority_revision}' IS DISTINCT FROM old_authority->>'revision'
           OR issued #>> '{fence,deletion_revision}' IS DISTINCT FROM expected_deletion::TEXT
           OR issued_at>decision_at THEN RETURN 'stale_preview'; END IF;
        IF expires_at<=decision_at THEN RETURN 'preview_expired'; END IF;
        -- A natural hold expiry changes protection even without a write.
        IF EXISTS (SELECT 1 FROM (
            SELECT DISTINCT ON (value #>> '{hold,identity}') value->'hold' AS hold
            FROM jsonb_array_elements(old_authority->'holds') WITH ORDINALITY AS entries(value,ordinal)
            ORDER BY value #>> '{hold,identity}',ordinal DESC
        ) latest WHERE (hold->>'created_at')::TIMESTAMPTZ <= issued_at
            AND least((hold->>'released_at')::TIMESTAMPTZ,(hold->>'expires_at')::TIMESTAMPTZ)>issued_at
            AND least((hold->>'released_at')::TIMESTAMPTZ,(hold->>'expires_at')::TIMESTAMPTZ)<=decision_at) THEN RETURN 'stale_preview'; END IF;
    END IF;
    UPDATE hubuum_control.history_lifecycle_control SET material=replacement WHERE id=1;
    RETURN 'committed';
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_lifecycle_commit(JSONB,JSONB,UUID,BIGINT) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_task_control_capture() RETURNS JSON
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $$
    WITH position AS MATERIALIZED (SELECT pg_current_wal_insert_lsn() AS lsn)
    SELECT json_build_object('history_lifecycle',(SELECT material->'authority' FROM hubuum_control.history_lifecycle_control WHERE id=1),
        'task_control',public.hubuum_task_control_read(),
        'deletion',d.material,'application',public.hubuum_application_control_read(),
        'system_identifier',(pg_control_system()).system_identifier::text,
        'wal_file',pg_walfile_name(position.lsn),'lsn',position.lsn::text,
        'task_reapplication',CASE WHEN c.reapplied_revision<=c.revision AND c.reapplied_incarnation=a.incarnation
           THEN json_build_object('incarnation',c.reapplied_incarnation,'task_revision',c.reapplied_revision) END)
    FROM hubuum_control.deletion_authority d CROSS JOIN hubuum_control.task_retention_control c
    CROSS JOIN hubuum_control.application_control a CROSS JOIN position
    WHERE d.id=1 AND c.id=1 AND a.id=1
$$;

CREATE OR REPLACE FUNCTION public.hubuum_rotate_application_for_restore()
RETURNS BOOLEAN LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE authority JSONB; empty_authority BOOLEAN; task_activation JSONB;
BEGIN
    SELECT material INTO STRICT authority FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE;
    UPDATE hubuum_control.deletion_authority SET material=material WHERE id=1;
    SELECT activation INTO STRICT task_activation FROM hubuum_control.task_retention_control WHERE id=1 FOR UPDATE;
    UPDATE hubuum_control.task_retention_control SET reapplied_incarnation=NULL,reapplied_revision=NULL WHERE id=1;
    empty_authority := authority->'intents'='{}'::jsonb AND task_activation->>'state'='disabled'
        AND (SELECT material #>> '{authority,revision}'='0' FROM hubuum_control.history_lifecycle_control WHERE id=1);
    UPDATE hubuum_control.application_control SET incarnation=gen_random_uuid(),archive_dataset=gen_random_uuid(),reapplication_revision=NULL,
        released_revision=CASE WHEN empty_authority THEN (authority->>'revision')::bigint END,
        checkpoint=NULL,pending_restore=NOT empty_authority WHERE id=1;
    RETURN empty_authority;
END $$;


-- Claimed capture pins are not retired by expiry/accounting cleanup.
CREATE OR REPLACE FUNCTION public.hubuum_history_archive_capture_save(replacement jsonb, expected_work bigint,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE target uuid := (replacement->>'id')::uuid; encoded integer := octet_length(replacement::text)+64;
    counter hubuum_control.history_archive_capture_capacity%ROWTYPE; expired record;
BEGIN
    IF NOT public.hubuum_archive_history_entry(registration,ownership,image,revision)
        OR (replacement #>> '{fence,incarnation}')::uuid<>image OR (replacement #>> '{fence,revision}')::bigint<>revision
        OR (replacement->>'runtime')::uuid<>registration THEN RETURN FALSE; END IF;
    IF expected_work IS NOT NULL THEN
        UPDATE hubuum_control.history_archive_captures SET material=replacement
            WHERE id=target AND principal=(replacement->>'principal')::uuid AND expires_at>clock_timestamp()
            AND material-'reserved_read_bytes'=replacement-'reserved_read_bytes'
            AND (material->>'reserved_read_bytes')::bigint=expected_work
            AND (replacement->>'reserved_read_bytes')::bigint>=expected_work;
        RETURN FOUND;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||(replacement #>> '{selection,resource}'),0));
    IF COALESCE((SELECT generation FROM hubuum_control.history_archive_catalogs WHERE resource=(replacement #>> '{selection,resource}')::uuid),0)
        <>(replacement->>'generation')::bigint THEN RETURN FALSE; END IF;
    SELECT * INTO STRICT counter FROM hubuum_control.history_archive_capture_capacity WHERE id=1 FOR UPDATE;
    FOR expired IN DELETE FROM hubuum_control.history_archive_captures WHERE id IN
        (SELECT id FROM hubuum_control.history_archive_captures WHERE expires_at<=clock_timestamp() AND NOT publication_claimed ORDER BY expires_at,id LIMIT 16 FOR UPDATE) RETURNING bytes LOOP
        counter.captures := counter.captures-1; counter.bytes := counter.bytes-expired.bytes;
    END LOOP;
    IF encoded>5242880 OR counter.captures>=1024 OR counter.bytes+encoded>1073741824 THEN
        UPDATE hubuum_control.history_archive_capture_capacity SET captures=counter.captures,bytes=counter.bytes WHERE id=1;
        RETURN FALSE;
    END IF;
    INSERT INTO hubuum_control.history_archive_captures(id,principal,expires_at,material,bytes)
        VALUES(target,(replacement->>'principal')::uuid,(replacement->>'available_until')::timestamptz,replacement,encoded);
    UPDATE hubuum_control.history_archive_capture_capacity SET captures=counter.captures+1,bytes=counter.bytes+encoded WHERE id=1;
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_capture_save(jsonb,bigint,uuid,uuid,uuid,bigint) FROM PUBLIC;

-- The combined adapter now enters archive work through the same publication
-- parent/producer boundary as history. Legacy registrations remain usable only
-- before retained expiry; the old hook stays present for older startup code.
CREATE OR REPLACE FUNCTION public.hubuum_archive_history_requires_legacy_runtime() RETURNS boolean
LANGUAGE sql IMMUTABLE SECURITY DEFINER SET search_path=pg_catalog AS $$ SELECT FALSE $$;
CREATE OR REPLACE FUNCTION public.hubuum_archive_history_entry(registration uuid, ownership uuid, image uuid, revision bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE protocol smallint;
BEGIN
    IF registration IS NULL OR ownership IS NULL OR
       public.hubuum_application_execution_allowed(registration,ownership,image,revision) IS NOT TRUE THEN RETURN FALSE; END IF;
    protocol := public.hubuum_history_read_authority(registration,ownership,FALSE);
    RETURN protocol IN (0,1);
END $$;
REVOKE ALL ON FUNCTION public.hubuum_archive_history_entry(uuid,uuid,uuid,bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.hubuum_archive_history_requires_legacy_runtime() FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_resource_available(subject uuid) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT NOT EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members WHERE family='collection' AND resource_uuid=subject)
$$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_resource_available(uuid) FROM PUBLIC;

-- Protected current/open copies and retained schema revisions cannot be turned
-- into gaps by intent admission. Missing correspondence fails closed.
CREATE FUNCTION public.hubuum_history_expiry_dependency(history_family TEXT, evidence JSONB)
RETURNS BOOLEAN LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE current_table TEXT; history_table TEXT; dependent BOOLEAN; predicate TEXT;
BEGIN
    CASE history_family
      WHEN 'collection' THEN current_table:='collections'; history_table:='collections_history';
      WHEN 'class' THEN current_table:='hubuumclass'; history_table:='hubuumclass_history';
      WHEN 'object' THEN current_table:='hubuumobject'; history_table:='hubuumobject_history';
      WHEN 'class_relation' THEN current_table:='hubuumclass_relation'; history_table:='hubuumclass_relation_history';
      WHEN 'object_relation' THEN current_table:='hubuumobject_relation'; history_table:='hubuumobject_relation_history';
      WHEN 'export_template' THEN current_table:='export_templates'; history_table:='export_templates_history';
      WHEN 'remote_target' THEN current_table:='remote_targets'; history_table:='remote_targets_history';
      WHEN 'class_schema' THEN current_table:='class_schema_revisions';
      WHEN 'computed_definitions' THEN history_table:='computed_field_history';
      ELSE RAISE EXCEPTION 'Unsupported expiry family';
    END CASE;
    predicate := $predicate$(c.logical_identity #>> '{subject,identity,identity}' IS NULL
       OR (c.logical_identity #>> '{subject,identity,identity}'=$1 #>> '{subject,identity,identity}'
       AND (c.logical_identity #>> '{subject,version}'=$1 #>> '{subject,version}'
         OR public.hubuum_history_version_visible($2,c.logical_identity) IS NOT TRUE
         OR EXISTS(SELECT 1 FROM jsonb_object_keys(coalesce(c.logical_identity->'references','{}')) paths(path)
             WHERE starts_with(path,'/restore_unknown_source_versions/'))
         OR (substring(c.logical_identity #>> '{subject,version}' FROM 15 FOR 1)='8'
           AND NOT EXISTS(SELECT 1 FROM jsonb_object_keys(coalesce(c.logical_identity->'references','{}')) paths(path)
             WHERE starts_with(path,'/restore_source_versions/')))
         OR c.logical_identity->'references'->('/restore_source_versions/'||($1 #>> '{subject,version}'))
            =jsonb_build_object('kind','version','reference',jsonb_build_object('state','known','identity',$1 #>> '{subject,version}')))))$predicate$;
    IF history_family='class_schema' THEN
      -- Event and revision version UUIDs differ. Bind dependencies to
      -- their captured class UUID, never a reusable numeric class identifier.
      predicate := $class$(c.logical_identity #>> '{references,/class_id,reference,identity}' IS NULL
        OR c.logical_identity #>> '{references,/class_id,reference,identity}'=$1 #>> '{references,/class_id,reference,identity}')$class$;
    END IF;
    IF current_table IS NOT NULL THEN
      EXECUTE format('SELECT EXISTS(SELECT 1 FROM public.%I c WHERE %s)',current_table,predicate)
        INTO dependent USING evidence,history_family;
      IF dependent THEN RETURN TRUE; END IF;
    END IF;
    IF history_table IS NOT NULL THEN
      EXECUTE format('SELECT EXISTS(SELECT 1 FROM public.%I c WHERE valid_to IS NULL %s AND %s)',history_table,
          CASE WHEN history_family='computed_definitions' THEN '' ELSE 'AND op<>''D''' END,predicate)
        INTO dependent USING evidence,history_family;
      IF dependent THEN RETURN TRUE; END IF;
    END IF;
    RETURN FALSE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_expiry_dependency(TEXT,JSONB) FROM PUBLIC;

-- Dependency checks must search open copies without walking every closed
-- version for each member of a bounded admission page. Keep unknown subjects
-- in this index as well: unresolved open copies remain conservative blockers.
CREATE INDEX collections_history_open_dependency ON public.collections_history
    ((logical_identity #>> '{subject,identity,identity}')) WHERE valid_to IS NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX hubuumclass_history_open_dependency ON public.hubuumclass_history
    ((logical_identity #>> '{subject,identity,identity}')) WHERE valid_to IS NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX hubuumobject_history_open_dependency ON public.hubuumobject_history
    ((logical_identity #>> '{subject,identity,identity}')) WHERE valid_to IS NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX hubuumclass_relation_history_open_dependency ON public.hubuumclass_relation_history
    ((logical_identity #>> '{subject,identity,identity}')) WHERE valid_to IS NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX hubuumobject_relation_history_open_dependency ON public.hubuumobject_relation_history
    ((logical_identity #>> '{subject,identity,identity}')) WHERE valid_to IS NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX export_templates_history_open_dependency ON public.export_templates_history
    ((logical_identity #>> '{subject,identity,identity}')) WHERE valid_to IS NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX remote_targets_history_open_dependency ON public.remote_targets_history
    ((logical_identity #>> '{subject,identity,identity}')) WHERE valid_to IS NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX computed_field_history_open_dependency ON public.computed_field_history
    ((logical_identity #>> '{subject,identity,identity}')) WHERE valid_to IS NULL; -- hubuum-compat: bounded-transactional-index

-- Any retained schema revision, including one with unresolved class identity, can block an event.
CREATE INDEX class_schema_revisions_class_dependency ON public.class_schema_revisions
    ((logical_identity #>> '{references,/class_id,reference,identity}')); -- hubuum-compat: bounded-transactional-index

-- Separate from policy/hold CAS: exact predecessor, one immutable new intent,
-- native source correspondence and the fleet fence are required together.
-- Rust validates policy/hold decisions while holding these same authority locks.
-- This function neither authorizes removal nor acknowledges independent protection.
CREATE FUNCTION public.hubuum_history_expiry_admit(expected JSONB, replacement JSONB, expected_incarnation UUID, expected_deletion BIGINT)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE current_material JSONB; old_expiry JSONB; new_expiry JSONB; additions JSONB;
  intent JSONB; manifest JSONB; member JSONB; source JSONB; source_table TEXT;
  source_from TIMESTAMPTZ; source_until TIMESTAMPTZ; source_bytes BIGINT; total_bytes BIGINT:=0;
BEGIN
    IF public.hubuum_history_producers_fenced(expected_incarnation,expected_deletion) IS NOT TRUE THEN RETURN FALSE; END IF;
    SELECT material INTO current_material FROM hubuum_control.history_lifecycle_control WHERE id=1 FOR UPDATE;
    IF current_material IS DISTINCT FROM expected OR replacement IS NULL
      OR jsonb_typeof(replacement) IS DISTINCT FROM 'object'
      OR replacement - 'authority' IS DISTINCT FROM current_material - 'authority'
      OR (replacement->'authority') - ARRAY['revision','expiry'] IS DISTINCT FROM (current_material->'authority') - ARRAY['revision','expiry']
      OR (replacement #>> '{authority,revision}')::BIGINT<>(current_material #>> '{authority,revision}')::BIGINT+1
      OR octet_length(replacement::text)>4194304 THEN RETURN FALSE; END IF;
    old_expiry:=coalesce(current_material #> '{authority,expiry}','[]'::JSONB);
    new_expiry:=replacement #> '{authority,expiry}';
    IF jsonb_typeof(new_expiry) IS DISTINCT FROM 'array' OR jsonb_array_length(new_expiry)<>jsonb_array_length(old_expiry)+1
       OR jsonb_array_length(new_expiry)>256 THEN RETURN FALSE; END IF;
    SELECT jsonb_agg(candidate.value) INTO additions FROM jsonb_array_elements(new_expiry) candidate(value)
      WHERE NOT EXISTS(SELECT 1 FROM jsonb_array_elements(old_expiry) retained(value)
        WHERE retained.value #>> '{manifest,identity}'=candidate.value #>> '{manifest,identity}');
    IF jsonb_array_length(additions) IS DISTINCT FROM 1 THEN RETURN FALSE; END IF;
    intent:=additions->0; manifest:=intent->'manifest';
    IF (SELECT coalesce(jsonb_agg(value ORDER BY ordinal),'[]') FROM jsonb_array_elements(new_expiry) WITH ORDINALITY entries(value,ordinal)
        WHERE value #>> '{manifest,identity}'<>manifest->>'identity') IS DISTINCT FROM old_expiry
      OR coalesce(intent->'removals','[]')<>'[]'::JSONB OR intent->'cancellation' IS NOT NULL AND intent->'cancellation'<>'null'::JSONB
      OR manifest #>> '{fence,incarnation}'<>expected_incarnation::TEXT
      OR manifest #>> '{fence,deletion_revision}'<>expected_deletion::TEXT
      OR manifest #>> '{fence,authority_revision}'<>current_material #>> '{authority,revision}'
      OR (manifest->>'selected_at')::TIMESTAMPTZ>clock_timestamp()
      OR jsonb_array_length(manifest->'members') NOT BETWEEN 1 AND 1000
      OR octet_length(manifest::text)>1048576 THEN RETURN FALSE; END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(manifest->'members') LOOP
      source_table:=CASE member->>'family'
        WHEN 'collection' THEN 'collections_history' WHEN 'class' THEN 'hubuumclass_history'
        WHEN 'object' THEN 'hubuumobject_history' WHEN 'class_relation' THEN 'hubuumclass_relation_history'
        WHEN 'object_relation' THEN 'hubuumobject_relation_history' WHEN 'export_template' THEN 'export_templates_history'
        WHEN 'remote_target' THEN 'remote_targets_history' WHEN 'class_schema' THEN 'class_schema_history'
        WHEN 'computed_definitions' THEN 'computed_field_history' ELSE NULL END;
      IF source_table IS NULL OR member->>'family'<>manifest #>> '{key,family}' THEN RETURN FALSE; END IF;
      EXECUTE format('SELECT to_jsonb(h.*) FROM public.%I h WHERE logical_identity #>> ''{subject,identity,identity}''=$1 AND logical_identity #>> ''{subject,version}''=$2 FOR SHARE',source_table)
        INTO STRICT source USING member #>> '{target,resource}',member #>> '{target,version}';
      source_bytes:=octet_length(source::TEXT); total_bytes:=total_bytes+source_bytes;
      source_from:=(source->>CASE WHEN member->>'family'='class_schema' THEN 'occurred_at' ELSE 'valid_from' END)::TIMESTAMPTZ;
      source_until:=(source->>'valid_to')::TIMESTAMPTZ;
      IF source_from IS DISTINCT FROM (member #>> '{read_span,valid_from}')::TIMESTAMPTZ
        OR source_until IS DISTINCT FROM (member #>> '{read_span,valid_to}')::TIMESTAMPTZ
        OR source_bytes<>(member->>'input_bytes')::BIGINT OR total_bytes>16777216
        OR (source->>'op'='D' AND (member #>> '{read_span,kind}' IS DISTINCT FROM 'deleted'
          OR (source_until IS NOT NULL AND source_until<>source_from)))
        OR public.hubuum_history_expiry_dependency(member->>'family',source->'logical_identity')
        OR (member->>'family'<>'class_schema' AND source_until IS NULL AND source->>'op' IS DISTINCT FROM 'D')
        OR EXISTS(SELECT 1 FROM hubuum_control.history_expiry_members retained
           WHERE retained.family=member->>'family' AND retained.resource_uuid=(member #>> '{target,resource}')::UUID
             AND retained.version_uuid=(member #>> '{target,version}')::UUID) THEN RETURN FALSE; END IF;
    END LOOP;
    IF total_bytes<>(manifest->>'input_bytes')::BIGINT THEN RETURN FALSE; END IF;
    UPDATE hubuum_control.history_lifecycle_control SET material=replacement WHERE id=1;
    PERFORM public.hubuum_history_expiry_sync();
    RETURN TRUE;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_expiry_admit(JSONB,JSONB,UUID,BIGINT) FROM PUBLIC;

-- Retained control uses Chrono/Serde's UTC RFC3339 AutoSi encoding. JSONB
-- timestamps otherwise keep +00:00 or a different fractional precision, which
-- breaks later exact predecessor CAS even when the parsed instants are equal.
CREATE FUNCTION public.hubuum_history_expiry_clock(at_time TIMESTAMPTZ) RETURNS TEXT
LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog AS $function$
    SELECT to_char(at_time AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS')
        || CASE WHEN EXTRACT(MICROSECONDS FROM at_time)::BIGINT % 1000000=0 THEN ''
             WHEN EXTRACT(MICROSECONDS FROM at_time)::BIGINT % 1000=0
               THEN '.' || to_char(at_time AT TIME ZONE 'UTC','MS')
             ELSE '.' || to_char(at_time AT TIME ZONE 'UTC','US') END || 'Z'
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_expiry_clock(TIMESTAMPTZ) FROM PUBLIC;

-- One exact physical outcome and its first receipt commit together. The trusted
-- adapter rechecks policy/holds in this transaction before calling this function.
-- No current/open copy, absence, clock expiry or missing runtime retires a producer.
CREATE FUNCTION public.hubuum_history_expiry_remove(expected JSONB, batch UUID,
    resource UUID, version UUID, checkpoint TEXT, expected_incarnation UUID, expected_deletion BIGINT)
RETURNS JSONB LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE material JSONB; intent JSONB; member JSONB; source JSONB; source_table TEXT;
    replacement JSONB; updated_intent JSONB; receipts JSONB; removed_at TIMESTAMPTZ;
    affected BIGINT; family TEXT; quarantined BOOLEAN; already_removed BOOLEAN;
BEGIN
    -- Restore needs UPDATE on this gate. Keep productive entry's SHARE mode:
    -- upgrading after history authority would deadlock with a reader holding
    -- this gate while waiting for history authority. The history tuple below
    -- serializes removals and runtime registration. Replay uses no old lease.
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE;
    quarantined:=public.hubuum_deletion_exposure_allowed() IS FALSE;
    IF NOT quarantined AND public.hubuum_history_producers_fenced(expected_incarnation,expected_deletion) IS NOT TRUE THEN
        RAISE EXCEPTION 'History producer fencing is unavailable';
    END IF;
    IF quarantined THEN
        PERFORM 1 FROM hubuum_control.deletion_authority c WHERE id=1
            AND (c.material->>'revision')::BIGINT=expected_deletion;
        IF NOT FOUND THEN RAISE EXCEPTION 'History replay deletion image changed'; END IF;
        PERFORM 1 FROM hubuum_control.application_control WHERE id=1
            AND incarnation=expected_incarnation FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'History replay application image changed'; END IF;
    END IF;
    IF quarantined AND (EXISTS(SELECT 1 FROM hubuum_control.runtime_registrations
        WHERE drained_incarnation IS DISTINCT FROM expected_incarnation OR drained_revision IS DISTINCT FROM expected_deletion)
        OR EXISTS(SELECT 1 FROM hubuum_control.history_publication_owners)) THEN
        RAISE EXCEPTION 'History replay requires positive runtime and publication drain';
    END IF;
    SELECT c.material INTO material FROM hubuum_control.history_lifecycle_control c WHERE id=1 FOR UPDATE;
    IF material IS DISTINCT FROM expected OR checkpoint !~ '^[0-9a-f]{64}$' OR checkpoint IS NULL THEN
        RAISE EXCEPTION 'History removal predecessor or checkpoint changed';
    END IF;
    SELECT value INTO STRICT intent FROM jsonb_array_elements(material #> '{authority,expiry}')
        WHERE value #>> '{manifest,identity}'=batch::TEXT;
    IF NOT quarantined AND (intent #>> '{manifest,fence,incarnation}'<>expected_incarnation::TEXT
        OR intent #>> '{manifest,fence,deletion_revision}'<>expected_deletion::TEXT
        OR EXISTS(SELECT 1 FROM hubuum_control.history_publication_owners p
          WHERE p.incarnation<>expected_incarnation
             OR p.history_revision<=(intent #>> '{manifest,fence,authority_revision}')::BIGINT)) THEN
        RAISE EXCEPTION 'Pre-exclusion publication has not positively retired';
    END IF;
    SELECT value INTO STRICT member FROM jsonb_array_elements(intent #> '{manifest,members}')
        WHERE value #>> '{target,resource}'=resource::TEXT AND value #>> '{target,version}'=version::TEXT;
    already_removed:=EXISTS(SELECT 1 FROM jsonb_array_elements(intent->'removals') receipt
        WHERE receipt #>> '{target,resource}'=resource::TEXT AND receipt #>> '{target,version}'=version::TEXT);
    IF already_removed AND NOT quarantined THEN
        RAISE EXCEPTION 'History copy already has its first receipt';
    END IF;
    family:=member->>'family';
    source_table:=CASE family
        WHEN 'collection' THEN 'collections_history' WHEN 'class' THEN 'hubuumclass_history'
        WHEN 'object' THEN 'hubuumobject_history' WHEN 'class_relation' THEN 'hubuumclass_relation_history'
        WHEN 'object_relation' THEN 'hubuumobject_relation_history' WHEN 'export_template' THEN 'export_templates_history'
        WHEN 'remote_target' THEN 'remote_targets_history' WHEN 'class_schema' THEN 'class_schema_history'
        WHEN 'computed_definitions' THEN 'computed_field_history' ELSE NULL END;
    IF source_table IS NULL THEN RAISE EXCEPTION 'Unsupported history family'; END IF;
    EXECUTE format('SELECT to_jsonb(h.*) FROM public.%I h WHERE logical_identity #>> ''{subject,identity,identity}''=$1 AND logical_identity #>> ''{subject,version}''=$2 FOR UPDATE',source_table)
        INTO source USING resource::TEXT,version::TEXT;
    IF source IS NULL THEN
        RAISE EXCEPTION 'History copy is absent without an exact physical outcome';
    END IF;
    IF octet_length(source::TEXT)>16777216
        OR (source->>CASE WHEN family='class_schema' THEN 'occurred_at' ELSE 'valid_from' END)::TIMESTAMPTZ
            IS DISTINCT FROM (member #>> '{read_span,valid_from}')::TIMESTAMPTZ
        OR (source->>'valid_to')::TIMESTAMPTZ IS DISTINCT FROM (member #>> '{read_span,valid_to}')::TIMESTAMPTZ
        OR (family<>'class_schema' AND source->>'valid_to' IS NULL AND source->>'op' IS DISTINCT FROM 'D')
        OR public.hubuum_history_expiry_dependency(family,source->'logical_identity') THEN
        RAISE EXCEPTION 'History copy changed or has a protected dependency';
    END IF;
    EXECUTE format('DELETE FROM public.%I WHERE logical_identity #>> ''{subject,identity,identity}''=$1 AND logical_identity #>> ''{subject,version}''=$2',source_table)
        USING resource::TEXT,version::TEXT;
    GET DIAGNOSTICS affected=ROW_COUNT;
    IF affected<>1 THEN RAISE EXCEPTION 'Exact history removal did not delete one copy'; END IF;
    removed_at:=clock_timestamp();
    IF removed_at<(intent #>> '{manifest,selected_at}')::TIMESTAMPTZ THEN
        RAISE EXCEPTION 'History removal clock precedes selection';
    END IF;
    IF already_removed THEN
        -- A restored exact copy is removed again, but its first receipt and
        -- canonical audit identity remain byte-for-byte unchanged.
        RETURN jsonb_build_object('affected_rows',affected,'removed_at',removed_at,'control',material);
    END IF;
    SELECT jsonb_agg(receipt ORDER BY receipt #>> '{target,resource}',receipt #>> '{target,version}') INTO receipts
        FROM jsonb_array_elements((intent->'removals') || jsonb_build_array(jsonb_build_object(
            'target',member->'target','checkpoint',checkpoint,'removed_at',public.hubuum_history_expiry_clock(removed_at)))) receipt;
    updated_intent:=jsonb_set(intent,'{removals}',receipts);
    SELECT jsonb_set(material,'{authority,expiry}',jsonb_agg(CASE
        WHEN value #>> '{manifest,identity}'=batch::TEXT THEN updated_intent ELSE value END ORDER BY ordinal))
        INTO replacement FROM jsonb_array_elements(material #> '{authority,expiry}') WITH ORDINALITY entries(value,ordinal);
    replacement:=jsonb_set(replacement,'{authority,revision}',to_jsonb(((material #>> '{authority,revision}')::BIGINT+1)::TEXT));
    IF octet_length(replacement::TEXT)>4194304 THEN RAISE EXCEPTION 'History completion capacity exhausted'; END IF;
    UPDATE hubuum_control.history_lifecycle_control SET material=replacement WHERE id=1;
    RETURN jsonb_build_object('affected_rows',affected,'removed_at',removed_at,'control',replacement);
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_expiry_remove(JSONB,UUID,UUID,UUID,TEXT,UUID,BIGINT) FROM PUBLIC;

-- Capture policy attribution at version creation. Never derive an older
-- historical version's scope from today's class/object location.
CREATE FUNCTION public.hubuum_history_policy_references(relation_name TEXT, source_row JSONB, previous_row JSONB, captured JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE result JSONB:='{}'; inherited JSONB; endpoint TEXT; endpoint_row JSONB;
  collection_reference JSONB; class_reference JSONB; column_name TEXT;
BEGIN
    IF relation_name NOT IN ('hubuumclass_relation','hubuumobject_relation','hubuumclass_relation_history',
       'hubuumobject_relation_history','computed_field_history','class_schema_revisions','class_schema_history') THEN RETURN result; END IF;
    IF previous_row IS NOT NULL AND (relation_name LIKE '%\_history' ESCAPE '\'
       OR captured #>> '{subject,version}'=previous_row #>> '{logical_identity,subject,version}') THEN
        -- Closure and same-version refresh preserve evidence, including its
        -- absence. A metadata backfill must not manufacture historical scope.
        inherited:=previous_row #> '{logical_identity,references}';
    ELSIF relation_name IN ('hubuumclass_relation_history','hubuumobject_relation_history') THEN
        inherited:=source_row #> '{logical_identity,references}';
    ELSIF relation_name='class_schema_history' THEN
        inherited:=coalesce(source_row #> '{logical_identity,references}',source_row #> '{snapshot,logical_identity,references}');
    END IF;
    IF inherited IS NOT NULL THEN
        SELECT coalesce(jsonb_object_agg(key,value),'{}') INTO result FROM jsonb_each(inherited)
          WHERE key IN ('/collection_id','/class_id') OR starts_with(key,'/lifecycle/');
        RETURN result;
    END IF;
    IF previous_row IS NOT NULL AND relation_name LIKE '%\_history' ESCAPE '\' THEN RETURN result; END IF;
    IF relation_name IN ('hubuumclass_relation_history','hubuumobject_relation_history','class_schema_history') THEN RETURN result; END IF;
    IF relation_name IN ('computed_field_history','class_schema_revisions') THEN
        SELECT c.logical_identity INTO endpoint_row FROM public.hubuumclass c WHERE c.id=(source_row->>'class_id')::INTEGER
          AND c.logical_identity #>> '{subject,identity,identity}'=captured #>> '{references,/class_id,reference,identity}';
        collection_reference:=endpoint_row #> '{references,/collection_id}';
        IF collection_reference IS NOT NULL THEN result:=jsonb_build_object('/collection_id',collection_reference); END IF;
        RETURN result;
    END IF;
    FOREACH endpoint IN ARRAY ARRAY['from','to'] LOOP
        IF relation_name='hubuumclass_relation' THEN
            column_name:=endpoint||'_hubuum_class_id';
            SELECT c.logical_identity INTO endpoint_row FROM public.hubuumclass c WHERE c.id=(source_row->>column_name)::INTEGER;
            collection_reference:=endpoint_row #> '{references,/collection_id}';
            class_reference:=CASE WHEN endpoint_row->'subject'->'identity' IS NULL THEN NULL ELSE
                jsonb_build_object('kind','resource','family','class','reference',endpoint_row #> '{subject,identity}') END;
        ELSE
            column_name:=endpoint||'_hubuum_object_id';
            SELECT o.logical_identity INTO endpoint_row FROM public.hubuumobject o WHERE o.id=(source_row->>column_name)::INTEGER;
            collection_reference:=endpoint_row #> '{references,/collection_id}';
            class_reference:=endpoint_row #> '{references,/class_id}';
        END IF;
        IF collection_reference IS NOT NULL AND class_reference IS NOT NULL THEN
            result:=result||jsonb_build_object('/lifecycle/'||endpoint||'/collection',collection_reference,
                                             '/lifecycle/'||endpoint||'/class',class_reference);
        END IF;
    END LOOP;
    RETURN result;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_policy_references(TEXT,JSONB,JSONB,JSONB) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_manage_logical_identity()
RETURNS TRIGGER LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE
    layout RECORD;
    source_row JSONB := to_jsonb(NEW);
    previous_row JSONB := CASE WHEN TG_OP = 'UPDATE' THEN to_jsonb(OLD) ELSE NULL END;
    evidence JSONB;
    subject JSONB;
    class_reference JSONB;
    restored_sources JSONB;
    trusted_restore BOOLEAN := current_setting('hubuum.restore_identities', TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user, current_user, 'MEMBER');
BEGIN
    IF trusted_restore THEN
        IF NEW.logical_identity IS NULL THEN
            RAISE EXCEPTION 'Restore requires upgraded logical identity evidence' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO STRICT layout FROM public.hubuum_identity_layout() WHERE relation_name = TG_TABLE_NAME;
    IF TG_OP = 'INSERT' AND NEW.logical_identity IS NOT NULL
        AND layout.mode NOT IN ('history', 'schema_history') THEN
        IF TG_TABLE_NAME = 'restore_success_receipts' AND pg_has_role(session_user, current_user, 'MEMBER') THEN
            -- The executor copies the pre-replacement requester evidence from
            -- its retained stage. It must not resolve that integer after restore.
            RETURN NEW;
        END IF;
        RAISE EXCEPTION 'New records cannot supply logical identity evidence' USING ERRCODE = '23514';
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.logical_identity IS DISTINCT FROM OLD.logical_identity THEN
            RAISE EXCEPTION 'Logical identity evidence cannot be supplied by an update' USING ERRCODE = '23514';
        END IF;
        evidence := COALESCE(OLD.logical_identity, public.hubuum_legacy_identity(TG_TABLE_NAME, previous_row));
        previous_row := jsonb_set(previous_row, '{logical_identity}', evidence);
        subject := evidence->'subject';
        IF layout.mode = 'resource'
            AND (source_row - 'logical_identity') IS DISTINCT FROM (previous_row - 'logical_identity') THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode IN ('resource', 'principal', 'task') THEN
        IF NEW.logical_identity IS NOT NULL THEN
            RAISE EXCEPTION 'New resources must mint a fresh logical identity' USING ERRCODE = '23514';
        END IF;
        subject := jsonb_build_object('kind', CASE WHEN layout.mode = 'resource' THEN 'resource' ELSE layout.mode END,
            'identity', public.hubuum_known_identity(gen_random_uuid()));
        IF layout.mode = 'resource' THEN
            subject := subject || jsonb_build_object('version', gen_random_uuid());
        END IF;
    ELSIF layout.mode = 'history' THEN
        subject := NEW.logical_identity->'subject';
        IF subject IS NULL THEN
            -- Deletion can race a bounded backfill before its live row is visited.
            subject := public.hubuum_legacy_identity(TG_TABLE_NAME, source_row)->'subject';
        END IF;
        IF NEW.op = 'D' THEN
            subject := jsonb_set(subject, '{version}', to_jsonb(gen_random_uuid()));
        END IF;
    ELSIF layout.mode = 'principal_extension' THEN
        class_reference := public.hubuum_identity_reference('principal', (source_row->>'id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'principal', 'identity', class_reference->'reference');
    ELSIF layout.mode IN ('definition_history', 'schema_revision', 'schema_history') THEN
        class_reference := public.hubuum_identity_reference('class', (source_row->>'class_id')::BIGINT, FALSE);
        subject := jsonb_build_object('kind', 'resource', 'identity',
            COALESCE(source_row #> '{snapshot,logical_identity,subject,identity}', class_reference->'reference'),
            'version', gen_random_uuid());
    ELSIF layout.family = 'event' THEN
        subject := jsonb_build_object('kind', 'event', 'identity', source_row->'event_id');
    END IF;
    -- Closure changes neither the captured references nor the historical UUID.
    IF TG_OP = 'UPDATE' AND layout.mode IN ('history', 'definition_history', 'schema_history') THEN
        NEW.logical_identity := evidence;
    ELSE
        -- A history snapshot and a refresh of the same immutable version must
        -- retain the sources represented by its payload. A genuinely authored
        -- version has a new UUID and intentionally starts a new ancestry.
        evidence := COALESCE(evidence, source_row->'logical_identity');
        IF (TG_OP = 'INSERT' AND layout.mode = 'history')
            OR subject->>'version' = evidence #>> '{subject,version}' THEN
            SELECT jsonb_object_agg(key, value) INTO restored_sources
            FROM jsonb_each(COALESCE(evidence->'references', '{}'::jsonb))
            WHERE key LIKE '/restore_source_versions/%'
               OR key LIKE '/restore_unknown_source_versions/%';
        END IF;
        NEW.logical_identity := jsonb_build_object('subject', subject, 'references',
            public.hubuum_capture_identity_references(source_row, previous_row, FALSE)
                || COALESCE(restored_sources, '{}'::jsonb));
    END IF;
    NEW.logical_identity := jsonb_set(NEW.logical_identity,'{references}',
        coalesce(NEW.logical_identity->'references','{}') || public.hubuum_history_policy_references(
            TG_TABLE_NAME,source_row,previous_row,NEW.logical_identity));
    RETURN NEW;
END
$function$;

-- Coordinated closed task vocabulary upgrade. Preserve all configured limits,
-- scheduler lanes and reservations. Upgrade all workers before this policy is
-- read; production history expiry remains unadvertised and disabled.
SELECT singleton FROM hubuum_control.task_policy WHERE singleton FOR UPDATE;
SELECT public.hubuum_validate_task_policy(policy) FROM hubuum_control.task_policy WHERE singleton;
ALTER TABLE public.tasks DROP CONSTRAINT tasks_kind_check; -- hubuum-compat: widen-enum-check
ALTER TABLE public.tasks ADD CONSTRAINT tasks_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry')) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT tasks_kind_check;
ALTER TABLE hubuum_control.task_accounting DROP CONSTRAINT task_accounting_kind_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE hubuum_control.task_accounting ADD CONSTRAINT task_accounting_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry')) NOT VALID;
ALTER TABLE hubuum_control.task_accounting VALIDATE CONSTRAINT task_accounting_kind_check;

ALTER TABLE public.tasks DROP CONSTRAINT tasks_wait_shape; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE public.tasks ADD CONSTRAINT tasks_wait_shape CHECK (
    (status = 'waiting') = (wait_token IS NOT NULL)
    AND (wait_token IS NULL OR wait_token <> '00000000-0000-0000-0000-000000000000'::UUID)
    AND (status <> 'waiting' OR task_checkpoint IS NOT NULL)
    AND (task_checkpoint IS NULL OR (
        kind IN ('export','backup','history_expiry')
        AND status IN ('queued','validating','running','waiting')
        AND attempt_count > 0 AND started_at IS NOT NULL AND finished_at IS NULL
        AND execution_deadline_at IS NOT NULL
        AND import_effects_committed_at IS NULL AND remote_dispatched_at IS NULL
        AND octet_length(task_checkpoint) BETWEEN 1 AND 65536
        AND jsonb_typeof(task_checkpoint::JSONB) = 'object'
        AND jsonb_typeof(task_checkpoint::JSONB->'format') = 'string'
        AND (task_checkpoint::JSONB->>'format') ~ '^[a-z0-9][a-z0-9._-]{0,63}$'
        AND jsonb_typeof(task_checkpoint::JSONB->'version') = 'number'
        AND (task_checkpoint::JSONB->>'version') ~ '^[1-9][0-9]*$'
        AND (task_checkpoint::JSONB->>'version')::NUMERIC <= 4294967295
        AND jsonb_typeof(task_checkpoint::JSONB->'data') = 'object'
        AND (task_checkpoint::JSONB - ARRAY['format','version','data']) = '{}'::JSONB
    ) IS TRUE)
    AND (status <> 'waiting' OR (lease_token IS NULL AND lease_expires_at IS NULL))
) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT tasks_wait_shape;

CREATE OR REPLACE FUNCTION hubuum_task_capacity_rejection(candidate hubuum_control.task_accounting,
    check_outstanding BOOLEAN, check_execution BOOLEAN, check_resident BOOLEAN) RETURNS TEXT
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE policy JSONB; occupied BIGINT; limit_value BIGINT;
    limits JSONB; scope RECORD; rejection TEXT;
BEGIN
    -- Expiry uses reserved internal execution, while retaining its own bounded
    -- outstanding, resident-byte and original-principal reservations.
    IF candidate.kind='history_expiry' THEN
        SELECT p.policy INTO STRICT policy FROM hubuum_control.task_policy p WHERE singleton;
        SELECT value INTO STRICT limits FROM jsonb_array_elements(policy->'kinds') WHERE value->>'kind'=candidate.kind;
        SELECT count(*) FILTER (WHERE outstanding) AS active,
            count(*) FILTER (WHERE lease_token IS NOT NULL) AS occupied,
            COALESCE(sum(resident_input_bytes::NUMERIC + resident_output_bytes),0) AS bytes,
            count(*) FILTER (WHERE outstanding AND principal_identity IS NOT DISTINCT FROM candidate.principal_identity) AS principal_active INTO scope
        FROM hubuum_control.task_accounting
        WHERE task_identity<>candidate.task_identity AND task_id IS NOT NULL AND kind=candidate.kind;
        rejection := public.hubuum_task_scope_rejection(limits->'capacity',scope.active,scope.occupied,scope.bytes,
            CASE WHEN candidate.outstanding THEN 1 ELSE 0 END,
            CASE WHEN candidate.lease_token IS NOT NULL THEN 1 ELSE 0 END,
            candidate.resident_input_bytes + candidate.resident_output_bytes,
            'task_capacity_kind',check_outstanding,check_execution,check_resident);
        IF rejection IS NOT NULL THEN RETURN rejection; END IF;
        IF check_outstanding AND scope.principal_active + (CASE WHEN candidate.outstanding THEN 1 ELSE 0 END) > (limits->>'principal_outstanding')::BIGINT THEN
            RETURN 'task_capacity_principal_kind';
        END IF;
    END IF;
    IF NOT check_execution OR check_outstanding OR check_resident THEN
        RETURN public.hubuum_task_capacity_rejection_before_scheduling(candidate,check_outstanding,check_execution,check_resident);
    END IF;
    SELECT p.policy INTO STRICT policy FROM hubuum_control.task_policy p WHERE singleton;
    SELECT count(*) INTO occupied FROM hubuum_control.task_accounting
        WHERE generation=candidate.generation AND lease_token IS NOT NULL
            AND task_identity<>candidate.task_identity AND internal=candidate.internal;
    IF occupied >= (policy #>> ARRAY[CASE WHEN candidate.internal THEN 'internal' ELSE 'deployment' END,'executing'])::BIGINT THEN
        RETURN CASE WHEN candidate.internal THEN 'task_capacity_internal' ELSE 'task_capacity_deployment' END;
    END IF;
    SELECT (value #>> '{capacity,executing}')::BIGINT INTO limit_value
        FROM jsonb_array_elements(policy->'kinds') WHERE value->>'kind'=candidate.kind;
    SELECT count(*) INTO occupied FROM hubuum_control.task_accounting
        WHERE generation=candidate.generation AND lease_token IS NOT NULL AND task_identity<>candidate.task_identity AND kind=candidate.kind;
    IF occupied >= limit_value THEN RETURN 'task_capacity_kind'; END IF;
    IF candidate.internal THEN RETURN NULL; END IF;
    SELECT count(*) INTO occupied FROM hubuum_control.task_accounting
        WHERE generation=candidate.generation AND lease_token IS NOT NULL AND NOT internal
            AND task_identity<>candidate.task_identity AND principal_identity=candidate.principal_identity;
    IF occupied >= (policy #>> '{principal,executing}')::BIGINT THEN RETURN 'task_capacity_principal'; END IF;
    IF EXISTS (SELECT identity FROM hubuum_control.task_accounting CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE generation=candidate.generation AND lease_token IS NOT NULL AND NOT internal
            AND task_identity<>candidate.task_identity AND identity=ANY(candidate.collection_identities)
        GROUP BY identity HAVING count(*) >= (policy #>> '{collection,executing}')::BIGINT) THEN
        RETURN 'task_capacity_collection';
    END IF;
    RETURN NULL;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_validate_task_admission_policy(candidate JSONB) RETURNS VOID
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
DECLARE scope JSONB; member JSONB; key TEXT; kinds TEXT[];
BEGIN
    IF jsonb_typeof(candidate) IS DISTINCT FROM 'object'
       OR (SELECT count(*) FROM jsonb_object_keys(candidate)) <> 6 THEN
        RAISE EXCEPTION 'Invalid task policy shape';
    END IF;
    FOR scope IN
        SELECT candidate->name FROM unnest(ARRAY['deployment','principal','collection','internal']) AS names(name)
        UNION ALL SELECT value->'capacity' FROM jsonb_array_elements(candidate->'kinds')
    LOOP
        IF jsonb_typeof(scope) IS DISTINCT FROM 'object'
           OR (SELECT count(*) FROM jsonb_object_keys(scope)) <> 3 THEN
            RAISE EXCEPTION 'Invalid task policy scope';
        END IF;
        FOREACH key IN ARRAY ARRAY['outstanding','executing','resident_bytes'] LOOP
            IF jsonb_typeof(scope->key) IS DISTINCT FROM 'number'
               OR (scope->>key) !~ '^[1-9][0-9]*$' OR (scope->>key)::NUMERIC > 9223372036854775807 THEN
                RAISE EXCEPTION 'Invalid task policy capacity';
            END IF;
        END LOOP;
    END LOOP;
    IF jsonb_array_length(candidate->'kinds') IS DISTINCT FROM 8 THEN
        RAISE EXCEPTION 'Task policy must contain every task kind';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(candidate->'kinds');
    IF kinds IS DISTINCT FROM ARRAY['backup','export','history_expiry','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
        RAISE EXCEPTION 'Task policy must contain every task kind exactly once';
    END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(candidate->'kinds') LOOP
        IF (SELECT count(*) FROM jsonb_object_keys(member)) <> 3
           OR jsonb_typeof(member->'principal_outstanding') IS DISTINCT FROM 'number'
           OR (member->>'principal_outstanding') !~ '^[1-9][0-9]*$'
           OR (member->>'principal_outstanding')::NUMERIC > 9223372036854775807 THEN
            RAISE EXCEPTION 'Invalid per-principal kind capacity';
        END IF;
    END LOOP;
    IF jsonb_typeof(candidate->'cumulative_input_bytes_per_task') IS DISTINCT FROM 'number'
       OR (candidate->>'cumulative_input_bytes_per_task') !~ '^[1-9][0-9]*$'
       OR (candidate->>'cumulative_input_bytes_per_task')::NUMERIC > 9223372036854775807 THEN
        RAISE EXCEPTION 'Invalid cumulative task byte capacity';
    END IF;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_validate_task_policy(candidate JSONB) RETURNS VOID
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
DECLARE s JSONB; member JSONB; key TEXT; kinds TEXT[]; slots INTEGER; reserved INTEGER;
BEGIN
    PERFORM public.hubuum_validate_task_admission_policy(candidate - 'scheduling');
    s := candidate->'scheduling';
    IF jsonb_typeof(s) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(s)) <> 5 THEN
        RAISE EXCEPTION 'Invalid scheduling policy shape';
    END IF;
    FOREACH key IN ARRAY ARRAY['execution_slots','internal_reserved_slots','promotion_interval','overdue_seconds'] LOOP
        IF jsonb_typeof(s->key) IS DISTINCT FROM 'number' OR (s->>key) !~ '^[1-9][0-9]*$'
            OR (s->>key)::NUMERIC > 604800 THEN RAISE EXCEPTION 'Invalid scheduling limit'; END IF;
    END LOOP;
    slots := (s->>'execution_slots')::INTEGER;
    reserved := (s->>'internal_reserved_slots')::INTEGER;
    IF slots > 1024 OR reserved > slots OR (slots > 1 AND reserved = slots)
        OR (s->>'promotion_interval')::INTEGER NOT BETWEEN 2 AND 1024 THEN
        RAISE EXCEPTION 'Scheduling reservation must leave ordinary capacity; one slot uses shared mode';
    END IF;
    IF jsonb_typeof(s->'weights') IS DISTINCT FROM 'array' OR jsonb_array_length(s->'weights') <> 8 THEN
        RAISE EXCEPTION 'Every task kind requires a scheduling weight';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(s->'weights');
    IF kinds IS DISTINCT FROM ARRAY['backup','export','history_expiry','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
        RAISE EXCEPTION 'Scheduling weights must contain every kind exactly once';
    END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(s->'weights') LOOP
        IF jsonb_typeof(member) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(member)) <> 2
            OR jsonb_typeof(member->'weight') IS DISTINCT FROM 'number' OR (member->>'weight') !~ '^[1-9][0-9]*$'
            OR (member->>'weight')::NUMERIC > 32 THEN RAISE EXCEPTION 'Scheduling weight must be between 1 and 32'; END IF;
    END LOOP;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_task_scheduling_snapshot() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    WITH policy AS MATERIALIZED (SELECT policy->'scheduling' AS settings,generation FROM hubuum_control.task_policy WHERE singleton),
    live AS MATERIALIZED (SELECT w.* FROM hubuum_control.task_workers w JOIN policy p USING(generation) WHERE expires_at > clock_timestamp()),
    pool AS (SELECT least(count(*),(SELECT (settings->>'execution_slots')::BIGINT FROM policy)) AS slots,
        count(*) FILTER (WHERE kinds && ARRAY['reindex','schema_validation','history_expiry']) AS internal,
        count(*) FILTER (WHERE kinds && ARRAY['import','export','backup','remote_call','schema_profiling']) AS ordinary FROM live),
    mode AS (SELECT CASE
        WHEN (settings->>'execution_slots')::INTEGER=1 THEN 'single_slot'
        WHEN slots <= (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_workers'
        WHEN internal < (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_internal_workers'
        WHEN ordinary=0 THEN 'no_ordinary_workers' END AS reason FROM pool CROSS JOIN policy)
    SELECT jsonb_build_object(
        'mode',CASE WHEN reason IS NULL THEN jsonb_build_object('mode','reserved') ELSE jsonb_build_object('mode','shared','reason',reason) END,
        'eligible_slots',slots,'internal_capable_slots',internal,
        'unsupported_kinds',(SELECT coalesce(jsonb_agg(kind),'[]') FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry']) kind
            WHERE NOT EXISTS (SELECT 1 FROM live WHERE kind=ANY(kinds))),
        'successful_claims',s.successful_claims,'promoted_claims',s.promoted_claims,'ordinary_position',s.ordinary_position)
    FROM hubuum_control.task_scheduler s CROSS JOIN pool CROSS JOIN mode WHERE singleton
$function$;

CREATE OR REPLACE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 8
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry'] THEN
        RAISE EXCEPTION 'Invalid worker registration';
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    lock_wait := (extract(epoch FROM clock_timestamp()-started)*1000000)::BIGINT;
    SELECT * INTO STRICT p FROM hubuum_control.task_policy WHERE singleton;
    SELECT * INTO STRICT s FROM hubuum_control.task_scheduler WHERE singleton;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_workers w JOIN hubuum_control.task_accounting a
        ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.worker_identity=worker) THEN RETURN NULL; END IF;
    DELETE FROM hubuum_control.task_workers w WHERE (expires_at <= clock_timestamp() OR generation <> p.generation)
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation);
    INSERT INTO hubuum_control.task_workers(worker_identity,kinds,expires_at,generation,last_lock_wait_us)
        VALUES(worker,supported,clock_timestamp()+lease_ms*interval '1 millisecond',p.generation,
            lock_wait)
        ON CONFLICT(worker_identity) DO UPDATE SET kinds=EXCLUDED.kinds,expires_at=EXCLUDED.expires_at,generation=EXCLUDED.generation,
            task_identity=NULL,lease_token=NULL,last_lock_wait_us=EXCLUDED.last_lock_wait_us;
    -- Register idle workers before returning so reserved capacity still reflects
    -- the live worker population. Read one supported head in tasks_scheduler_queue
    -- order. Unordered EXISTS can scan the heap past an arbitrarily long
    -- prefix of terminal tasks or unsupported kinds.
    IF (SELECT t.id FROM public.tasks t WHERE t.status='queued' AND t.kind=ANY(supported)
        ORDER BY t.kind, coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            '00000000-0000-0000-0000-000000000000'::UUID), t.created_at, t.id LIMIT 1) IS NULL THEN
        RETURN NULL;
    END IF;
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation','history_expiry'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation','history_expiry'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry']) WITH ORDINALITY AS kinds(kind,ordinal)
        JOIN jsonb_array_elements(settings->'weights') w ON w->>'kind'=kind
        CROSS JOIN LATERAL generate_series(1,(w->>'weight')::INTEGER) weight_slot;
    pos := s.ordinary_position % cardinality(rotation);
    promote := s.successful_claims+1-s.last_promoted_at >= (settings->>'promotion_interval')::BIGINT;
    overdue_before := (clock_timestamp() AT TIME ZONE 'UTC')-(settings->>'overdue_seconds')::INTEGER*interval '1 second';
    IF promote THEN
        -- The existing status/created_at index proves absence cheaply. A due
        -- promotion must not force every ordinary poll to inspect all heads
        -- while the queue is still young. Eligibility is checked below.
        SELECT coalesce(min(created_at)<=overdue_before,FALSE) INTO promote
            FROM public.tasks WHERE status='queued';
    END IF;
    WITH occupied AS MATERIALIZED (
        SELECT * FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL
    ), totals AS (SELECT count(*) FILTER (WHERE internal) AS internal,
        count(*) FILTER (WHERE NOT internal) AS ordinary FROM occupied),
    principals AS (SELECT principal_identity,count(*) AS used FROM occupied WHERE NOT internal GROUP BY principal_identity),
    kinds AS (SELECT kind,count(*) AS used FROM occupied GROUP BY kind),
    collections AS (SELECT identity FROM occupied CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE NOT internal GROUP BY identity HAVING count(*) >= (p.policy #>> '{collection,executing}')::BIGINT),
    distances AS (SELECT kind,min((ordinal-1-pos+cardinality(rotation)) % cardinality(rotation)) AS distance
        FROM unnest(rotation) WITH ORDINALITY AS kinds(kind,ordinal) GROUP BY kind),
    groups AS NOT MATERIALIZED (
        SELECT service.*,d.distance,
            CASE WHEN promote THEN 0 ELSE d.distance END AS lane_distance,
            CASE WHEN promote THEN 0 ELSE service.last_served END AS lane_served
        FROM hubuum_control.task_principal_service service
        JOIN distances d USING(kind) CROSS JOIN totals
        LEFT JOIN principals ON principals.principal_identity=service.principal_identity
        LEFT JOIN kinds ON kinds.kind=service.kind
        JOIN jsonb_array_elements(p.policy->'kinds') limits ON limits->>'kind'=service.kind
        WHERE service.kind=ANY(supported)
        AND coalesce(kinds.used,0) < (limits #>> '{capacity,executing}')::BIGINT
        AND ((service.kind IN ('reindex','schema_validation','history_expiry') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation','history_expiry') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND hubuum_control.task_row_admission_allowed(t)
                -- A kind advertisement never authorizes reinterpreting a future
                -- payload or checkpoint. Rust validates its complete binding
                -- before this claim transaction can commit.
                AND (t.kind<>'history_expiry' OR (
                    ((t.request_payload->'version'='1'::JSONB
                        AND t.request_payload->>'action'='expire_configured_hot_history'
                        AND NOT t.request_payload ? 'recovery')
                     OR (t.request_payload->'version'='2'::JSONB
                        AND t.request_payload->>'action'='resume_retained_batch'
                        AND jsonb_typeof(t.request_payload->'recovery')='object'))
                    AND (t.task_checkpoint IS NULL OR (
                        t.task_checkpoint::JSONB->>'format'='hubuum.history_expiry'
                        AND t.task_checkpoint::JSONB->'version'='1'::JSONB))))
                AND coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
                    '00000000-0000-0000-0000-000000000000'::UUID)=g.principal_identity
                -- Keep eligibility as a per-row lookup so LIMIT can stop the
                -- ordered queue index. A join can sort the entire backlog first.
                AND (SELECT a.identity_resolved AND a.lease_token IS NULL
                    AND a.cumulative_input_bytes::NUMERIC+a.resident_input_bytes <= (p.policy->>'cumulative_input_bytes_per_task')::BIGINT
                    AND (a.internal OR NOT EXISTS (SELECT 1 FROM collections c WHERE c.identity=ANY(a.collection_identities)))
                    FROM hubuum_control.task_accounting a WHERE a.task_id=t.id AND a.generation=p.generation)
            ORDER BY t.created_at,t.id FOR UPDATE OF t SKIP LOCKED LIMIT 1
        ) candidate
    CROSS JOIN LATERAL (SELECT promote AND candidate.created_at <= overdue_before AS promoted) promotion
    -- Preserve the sorted group prefix so ordinary claims can stop after the
    -- first eligible service-history tie. Promotion compares every queue head
    -- by age instead: both prefix keys are zero on those turns.
    ORDER BY g.lane_distance,g.lane_served,promotion.promoted DESC,
        CASE WHEN promotion.promoted THEN candidate.created_at END,CASE WHEN promotion.promoted THEN candidate.id END,
        g.distance,g.last_served,candidate.created_at,candidate.id LIMIT 1;
    IF NOT FOUND THEN RETURN NULL; END IF;
    UPDATE hubuum_control.task_scheduler SET successful_claims=successful_claims+1,
        promoted_claims=promoted_claims+CASE WHEN selected.promoted THEN 1 ELSE 0 END,
        last_promoted_at=CASE WHEN selected.promoted THEN successful_claims+1 ELSE last_promoted_at END,
        ordinary_position=CASE WHEN selected.promoted THEN ordinary_position ELSE (pos+selected.distance+1) % cardinality(rotation) END WHERE singleton;
    INSERT INTO hubuum_control.task_principal_service VALUES(selected.kind,selected.principal,s.successful_claims+1)
        ON CONFLICT(kind,principal_identity) DO UPDATE SET last_served=EXCLUDED.last_served;
    UPDATE hubuum_control.task_workers SET last_claim_sequence=s.successful_claims+1,last_claim_promoted=selected.promoted,
        task_identity=(SELECT task_identity FROM hubuum_control.task_accounting WHERE task_id=selected.id AND generation=p.generation)
        WHERE worker_identity=worker;
    RETURN selected.id;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_account_task() RETURNS TRIGGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE candidate hubuum_control.task_accounting; previous hubuum_control.task_accounting;
    current_generation BIGINT; policy JSONB; rejection TEXT; identity UUID; restoring BOOLEAN; reconciling BOOLEAN;
BEGIN
    restoring := current_setting('hubuum.restore_identities',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF restoring THEN RETURN NULL; END IF;
    reconciling := current_setting('hubuum.reconcile_task_capacity',TRUE) IS NOT DISTINCT FROM 'on'
        AND pg_has_role(session_user,current_user,'MEMBER');
    IF TG_OP='UPDATE' AND (NEW.status,NEW.request_payload,NEW.task_checkpoint,NEW.lease_token,NEW.processed_items)
        IS NOT DISTINCT FROM (OLD.status,OLD.request_payload,OLD.task_checkpoint,OLD.lease_token,OLD.processed_items) THEN RETURN NULL; END IF;
    IF TG_OP='DELETE' THEN
        UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0
        WHERE task_identity=(OLD.logical_identity #>> '{subject,identity,identity}')::UUID;
        RETURN NULL;
    END IF;
    identity := (NEW.logical_identity #>> '{subject,identity,identity}')::UUID;
    IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
    IF TG_OP='UPDATE' AND NEW.status NOT IN ('queued','validating','running','waiting')
        AND (COALESCE(octet_length(NEW.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.task_checkpoint),0)) <= (COALESCE(octet_length(OLD.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(OLD.task_checkpoint),0)) THEN
        -- Terminalization/redaction only releases capacity. Preserve work
        -- history and serialize on this owner without taking the policy lock.
        UPDATE hubuum_control.task_accounting SET outstanding=FALSE,lease_token=NULL,
            resident_input_bytes=(COALESCE(octet_length(NEW.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.task_checkpoint),0)),
            cumulative_items=cumulative_items+GREATEST(NEW.processed_items-processed_items,0),
            processed_items=NEW.processed_items
        WHERE task_identity=identity AND task_id=NEW.id;
        IF FOUND THEN RETURN NULL; END IF;
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT p.generation,p.policy INTO STRICT current_generation,policy FROM hubuum_control.task_policy p WHERE singleton;
    SELECT * INTO previous FROM hubuum_control.task_accounting WHERE task_identity=identity;
    candidate := previous;
    IF candidate.task_identity IS NULL THEN
        candidate.task_identity := identity;
        candidate.principal_identity := (NEW.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        IF NEW.status IN ('queued','validating','running','waiting') AND NEW.submitted_by IS NOT NULL AND candidate.principal_identity IS NULL THEN
            RAISE EXCEPTION 'task_capacity_identity_unavailable';
        END IF;
        candidate.collection_identities := CASE WHEN NEW.status IN ('queued','validating','running','waiting') THEN public.hubuum_task_collection_identities(NEW.logical_identity) ELSE '{}' END;
        candidate.kind := NEW.kind;
        candidate.internal := NEW.kind IN ('reindex','schema_validation','history_expiry');
        candidate.identity_resolved := TRUE;
        candidate.resident_output_bytes := 0;
        candidate.cumulative_input_bytes := 0;
        candidate.cumulative_output_bytes := 0;
        candidate.cumulative_items := 0;
        candidate.processed_items := NEW.processed_items;
    END IF;
    candidate.task_id := NEW.id;
    candidate.generation := current_generation;
    candidate.outstanding := NEW.status IN ('queued','validating','running','waiting');
    candidate.lease_token := CASE WHEN NEW.status IN ('validating','running') THEN NEW.lease_token ELSE NULL END;
    candidate.resident_input_bytes := (COALESCE(octet_length(NEW.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(NEW.task_checkpoint),0));
    IF candidate.lease_token IS NOT NULL AND candidate.lease_token IS DISTINCT FROM previous.lease_token THEN
        candidate.cumulative_input_bytes := candidate.cumulative_input_bytes + candidate.resident_input_bytes;
        IF candidate.cumulative_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
            RAISE EXCEPTION 'task_capacity_cumulative_work';
        END IF;
    END IF;
    candidate.cumulative_items := candidate.cumulative_items + GREATEST(NEW.processed_items-candidate.processed_items,0);
    candidate.processed_items := NEW.processed_items;
    IF NOT reconciling AND candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE)
        AND candidate.cumulative_input_bytes::NUMERIC+candidate.resident_input_bytes > (policy->>'cumulative_input_bytes_per_task')::BIGINT THEN
        RAISE EXCEPTION 'task_capacity_cumulative_work';
    END IF;
    IF NOT reconciling AND (
       (candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE))
       OR (candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL)
       OR candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0)) THEN
        rejection := public.hubuum_task_capacity_rejection(candidate,
            candidate.outstanding AND NOT COALESCE(previous.outstanding,FALSE),
            candidate.lease_token IS NOT NULL AND previous.lease_token IS NULL,
            candidate.resident_input_bytes > COALESCE(previous.resident_input_bytes,0));
        IF rejection IS NOT NULL THEN RAISE EXCEPTION '%',rejection; END IF;
    END IF;
    INSERT INTO hubuum_control.task_accounting SELECT candidate.*
    ON CONFLICT (task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,outstanding=EXCLUDED.outstanding,
        lease_token=EXCLUDED.lease_token,generation=EXCLUDED.generation,resident_input_bytes=EXCLUDED.resident_input_bytes,
        cumulative_input_bytes=EXCLUDED.cumulative_input_bytes,cumulative_items=EXCLUDED.cumulative_items,processed_items=EXCLUDED.processed_items;
    RETURN NULL;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_backfill_task_capacity(batch_limit INTEGER) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; principal UUID; collections UUID[]; resolved BOOLEAN;
    current_generation BIGINT; changed INTEGER := 0;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    IF batch_limit NOT BETWEEN 1 AND 1000 THEN RAISE EXCEPTION 'Task backfill batch must be between 1 and 1000'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT generation INTO STRICT current_generation FROM hubuum_control.task_policy WHERE singleton;
    FOR task IN SELECT t.* FROM public.tasks t
        WHERE NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::UUID)
        ORDER BY t.id FOR UPDATE OF t SKIP LOCKED LIMIT batch_limit LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        principal := (task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID;
        resolved := task.submitted_by IS NULL OR principal IS NOT NULL;
        collections := '{}';
        IF task.status IN ('queued','validating','running','waiting') THEN
            BEGIN
                collections := public.hubuum_task_collection_identities(task.logical_identity);
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'task_capacity_identity_unavailable' THEN RAISE; END IF;
                resolved := FALSE;
            END;
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,collection_identities,kind,internal,identity_resolved,
             outstanding,lease_token,generation,resident_input_bytes,resident_output_bytes,processed_items,cumulative_items)
        VALUES (identity,task.id,principal,collections,task.kind,task.kind IN ('reindex','schema_validation','history_expiry'),resolved,
            task.status IN ('queued','validating','running','waiting'),task.lease_token,current_generation,
            (COALESCE(octet_length(task.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(task.task_checkpoint),0)),public.hubuum_task_output_bytes(task.id),task.processed_items,task.processed_items);
        changed := changed+1;
    END LOOP;
    RETURN changed;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_reconcile_task_capacity_without_scheduling() RETURNS VOID
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE task public.tasks; identity UUID; current_generation BIGINT;
BEGIN
    IF NOT pg_has_role(session_user,current_user,'MEMBER') THEN RAISE EXCEPTION 'Owner role required'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    UPDATE hubuum_control.task_policy SET generation=generation+1 WHERE singleton RETURNING generation INTO current_generation;
    UPDATE hubuum_control.task_accounting SET task_id=NULL,outstanding=FALSE,lease_token=NULL,resident_input_bytes=0,resident_output_bytes=0;
    FOR task IN SELECT * FROM public.tasks ORDER BY id LOOP
        identity := (task.logical_identity #>> '{subject,identity,identity}')::UUID;
        IF identity IS NULL THEN RAISE EXCEPTION 'task_capacity_identity_unavailable'; END IF;
        -- Only terminal tasks are currently restorable. New repair work is
        -- admitted after reconciliation using fresh identities and leases.
        IF task.status IN ('queued','validating','running','waiting') OR task.lease_token IS NOT NULL THEN
            RAISE EXCEPTION 'task_capacity_reconciliation_required';
        END IF;
        INSERT INTO hubuum_control.task_accounting
            (task_identity,task_id,principal_identity,kind,internal,outstanding,generation,resident_input_bytes,resident_output_bytes,processed_items)
        VALUES (identity,task.id,(task.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            task.kind,task.kind IN ('reindex','schema_validation','history_expiry'),FALSE,current_generation,
            (COALESCE(octet_length(task.request_payload::TEXT),0)::BIGINT + COALESCE(octet_length(task.task_checkpoint),0)),public.hubuum_task_output_bytes(task.id),task.processed_items)
        ON CONFLICT(task_identity) DO UPDATE SET task_id=EXCLUDED.task_id,generation=EXCLUDED.generation,
            resident_input_bytes=EXCLUDED.resident_input_bytes,resident_output_bytes=EXCLUDED.resident_output_bytes,processed_items=EXCLUDED.processed_items;
    END LOOP;
END
$function$;

UPDATE hubuum_control.task_policy SET revision=revision+1,
    policy=jsonb_set(jsonb_set(policy,'{kinds}',policy->'kinds'||
        '[{"kind":"history_expiry","capacity":{"outstanding":64,"executing":1,"resident_bytes":67108864},"principal_outstanding":1}]'::JSONB),
        '{scheduling,weights}',(policy #> '{scheduling,weights}')||'[{"kind":"history_expiry","weight":1}]'::JSONB)
WHERE singleton;
SELECT public.hubuum_validate_task_policy(policy) FROM hubuum_control.task_policy WHERE singleton;

-- Bounded owner lookup and one active cleanup owner per retained batch. Terminal
-- rows remain independently purgeable; history authority serializes adoption.
CREATE INDEX tasks_history_expiry_recovery ON public.tasks
    ((discovery_metadata #>> '{data,recovery_batch}'), id DESC)
    WHERE kind='history_expiry'; -- hubuum-compat: bounded-transactional-index
CREATE UNIQUE INDEX tasks_history_expiry_recovery_active ON public.tasks
    ((discovery_metadata #>> '{data,recovery_batch}'))
    WHERE kind='history_expiry' AND status IN ('queued','validating','running','waiting'); -- hubuum-compat: bounded-transactional-index

-- Preserve the seven-kind discovery contract while changing the expiry arm.
CREATE OR REPLACE FUNCTION valid_task_discovery(metadata jsonb, task_kind text) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE data jsonb := metadata->'data';
DECLARE target jsonb := data->'target';
DECLARE output jsonb := data->'output';
DECLARE allowed text[];
DECLARE field text;
DECLARE scalar text;
BEGIN
    IF metadata IS NULL THEN RETURN true; END IF;
    IF jsonb_typeof(metadata) IS DISTINCT FROM 'object' OR metadata->'version' IS DISTINCT FROM '1'::jsonb
       OR (metadata - ARRAY['version','data']) <> '{}'::jsonb OR jsonb_typeof(data) IS DISTINCT FROM 'object'
       OR data->>'kind' IS DISTINCT FROM task_kind THEN RETURN false; END IF;
    allowed := CASE task_kind
        WHEN 'history_expiry' THEN ARRAY['kind','recovery_batch','admission_scope']
        WHEN 'import' THEN ARRAY['kind','dry_run','atomicity','collision_policy','permission_policy','has_failed_items']
        WHEN 'export' THEN ARRAY['kind','scope_kind','target','template_id','missing_data_policy','max_items','max_output_bytes','warning_count','truncated','output']
        WHEN 'backup' THEN ARRAY['kind','include_history','output']
        WHEN 'schema_profiling' THEN ARRAY['kind','class_id','output']
        WHEN 'schema_validation' THEN ARRAY['kind','class_id','schema_revision','work_kind']
        WHEN 'reindex' THEN ARRAY['kind','class_id','computation_revision']
        WHEN 'remote_call' THEN ARRAY['kind','remote_target_id','target']
        ELSE NULL END;
    IF allowed IS NULL OR (data - allowed) <> '{}'::jsonb THEN RETURN false; END IF;
    IF data->>'recovery_batch' IS NOT NULL AND (
        jsonb_typeof(data->'recovery_batch') <> 'string'
        OR data->>'recovery_batch' !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
        OR data->>'recovery_batch' = '00000000-0000-0000-0000-000000000000'
    ) THEN RETURN false; END IF;
    IF data->>'admission_scope' IS NOT NULL THEN
        IF jsonb_typeof(data->'admission_scope') <> 'object'
           OR ((data->'admission_scope') - ARRAY['family','scope']) <> '{}'::jsonb
           OR jsonb_typeof(data #> '{admission_scope,family}') IS DISTINCT FROM 'string'
           OR data #>> '{admission_scope,family}' NOT IN ('collection','class','object','class_relation','object_relation','export_template','remote_target','computed_definitions','class_schema')
           OR jsonb_typeof(data #> '{admission_scope,scope}') IS DISTINCT FROM 'object'
        THEN RETURN false; END IF;
        target := data #> '{admission_scope,scope}';
        IF target->>'kind' = 'deployment' THEN
            IF target - 'kind' <> '{}'::jsonb THEN RETURN false; END IF;
        ELSIF target->>'kind' IN ('collection','class') THEN
            IF target - ARRAY['kind','identity'] <> '{}'::jsonb
               OR jsonb_typeof(target->'identity') IS DISTINCT FROM 'string'
               OR target->>'identity' !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
               OR target->>'identity' = '00000000-0000-0000-0000-000000000000'
               OR (target->>'kind' = 'class' AND data #>> '{admission_scope,family}' = 'collection')
            THEN RETURN false; END IF;
        ELSE RETURN false; END IF;
        target := data->'target';
    END IF;
    FOREACH field IN ARRAY ARRAY['dry_run','has_failed_items','truncated','include_history'] LOOP
        IF data->>field IS NOT NULL AND jsonb_typeof(data->field) <> 'boolean' THEN RETURN false; END IF;
    END LOOP;
    FOREACH field IN ARRAY ARRAY['class_id','remote_target_id','template_id','schema_revision','computation_revision','max_items','max_output_bytes','warning_count'] LOOP
        scalar := data->>field;
        IF scalar IS NOT NULL THEN
            IF jsonb_typeof(data->field) <> 'number' OR scalar !~ '^[0-9]+$' THEN RETURN false; END IF;
            IF scalar::numeric < (CASE WHEN field IN ('warning_count','computation_revision') THEN 0 ELSE 1 END) THEN RETURN false; END IF;
            IF field IN ('class_id','remote_target_id','template_id','warning_count') AND scalar::numeric > 2147483647 THEN RETURN false; END IF;
            IF field IN ('schema_revision','computation_revision') AND scalar::numeric > 9223372036854775807 THEN RETURN false; END IF;
            IF field IN ('max_items','max_output_bytes') AND scalar::numeric > 18446744073709551615 THEN RETURN false; END IF;
        END IF;
    END LOOP;
    IF (data->>'schema_revision' IS NOT NULL OR data->>'computation_revision' IS NOT NULL) AND data->>'class_id' IS NULL THEN RETURN false; END IF;
    IF data->>'atomicity' IS NOT NULL AND data->>'atomicity' NOT IN ('strict','best_effort') THEN RETURN false; END IF;
    IF data->>'collision_policy' IS NOT NULL AND data->>'collision_policy' NOT IN ('abort','overwrite') THEN RETURN false; END IF;
    IF data->>'permission_policy' IS NOT NULL AND data->>'permission_policy' NOT IN ('abort','continue') THEN RETURN false; END IF;
    IF data->>'missing_data_policy' IS NOT NULL AND data->>'missing_data_policy' NOT IN ('strict','null','omit') THEN RETURN false; END IF;
    IF data->>'work_kind' IS NOT NULL AND data->>'work_kind' NOT IN ('impact','revalidation') THEN RETURN false; END IF;
    IF data->>'scope_kind' IS NOT NULL AND data->>'scope_kind' NOT IN ('collections','classes','objects_in_class','class_relations','object_relations','related_objects') THEN RETURN false; END IF;
    IF target IS NOT NULL AND target <> 'null'::jsonb THEN
        IF jsonb_typeof(target) <> 'object' THEN RETURN false; END IF;
        allowed := CASE target->>'type'
            WHEN 'collection' THEN ARRAY['type','collection_id']
            WHEN 'class' THEN ARRAY['type','class_id']
            WHEN 'object' THEN ARRAY['type','class_id','object_id']
            WHEN 'class_relation' THEN ARRAY['type','relation_id']
            WHEN 'object_relation' THEN ARRAY['type','relation_id'] ELSE NULL END;
        IF allowed IS NULL OR target - allowed <> '{}'::jsonb THEN RETURN false; END IF;
        FOREACH field IN ARRAY allowed LOOP
            IF field = 'type' THEN CONTINUE; END IF;
            scalar := target->>field;
            IF target->>'type' = 'object' AND field = 'class_id' AND scalar IS NULL THEN CONTINUE; END IF;
            IF scalar IS NULL OR jsonb_typeof(target->field) <> 'number' OR scalar !~ '^[1-9][0-9]*$' OR scalar::numeric > 2147483647 THEN RETURN false; END IF;
        END LOOP;
        IF task_kind = 'export' AND (
            (data->>'scope_kind' = 'objects_in_class' AND target->>'type' = 'class') OR
            (data->>'scope_kind' = 'related_objects' AND target->>'type' = 'object' AND target->>'class_id' IS NOT NULL)
        ) IS NOT TRUE THEN RETURN false; END IF;
    END IF;
    IF output IS NOT NULL THEN
        IF jsonb_typeof(output) <> 'object' OR output->>'state' IS NULL THEN RETURN false; END IF;
        IF output->>'state' = 'produced' THEN
            IF output - ARRAY['state','expires_at'] <> '{}'::jsonb OR jsonb_typeof(output->'expires_at') IS DISTINCT FROM 'string'
                OR output->>'expires_at' !~ '(Z|[+-][0-9]{2}:[0-9]{2})$' THEN RETURN false; END IF;
            PERFORM (output->>'expires_at')::timestamptz;
        ELSIF output->>'state' NOT IN ('unknown','not_produced') OR output - 'state' <> '{}'::jsonb THEN RETURN false;
        END IF;
    END IF;
    RETURN true;
EXCEPTION WHEN OTHERS THEN RETURN false;
END;
$$;

-- Coalescing covers fresh work and cleanup, with legacy payload fallback.
CREATE UNIQUE INDEX tasks_history_expiry_scope_active ON public.tasks
    ((coalesce(nullif(discovery_metadata #> '{data,admission_scope}','null'::jsonb), request_payload #> '{scan,key}')))
    WHERE kind='history_expiry' AND status IN ('queued','validating','running','waiting'); -- hubuum-compat: bounded-transactional-index
-- End history_lifecycle

-- Begin history_expiry_projection
CREATE OR REPLACE FUNCTION public.hubuum_history_expiry_sync() RETURNS VOID
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE inconsistent BOOLEAN;
BEGIN
    -- The authority table has exactly one possible key. Decode its bounded
    -- journal once into scalar rows before checking or inserting exclusions.
    WITH projected(family, resource_uuid, version_uuid, intent_uuid, valid_from, valid_to) AS MATERIALIZED (
        SELECT member->>'family',
            (member #>> '{target,resource}')::UUID,
            (member #>> '{target,version}')::UUID,
            (intent #>> '{manifest,identity}')::UUID,
            (member #>> '{read_span,valid_from}')::TIMESTAMPTZ,
            (member #>> '{read_span,valid_to}')::TIMESTAMPTZ
        FROM hubuum_control.history_lifecycle_control control
        CROSS JOIN LATERAL jsonb_array_elements(coalesce(control.material #> '{authority,expiry}', '[]'::JSONB)) intent
        CROSS JOIN LATERAL jsonb_array_elements(intent #> '{manifest,members}') member
        WHERE control.id=1
    ), missing AS MATERIALIZED (
        SELECT family, resource_uuid, version_uuid, intent_uuid, valid_from, valid_to
        FROM hubuum_control.history_expiry_members
        EXCEPT
        SELECT family, resource_uuid, version_uuid, intent_uuid, valid_from, valid_to FROM projected
    ), added AS (
        INSERT INTO hubuum_control.history_expiry_members(family,resource_uuid,version_uuid,intent_uuid,valid_from,valid_to)
        SELECT family, resource_uuid, version_uuid, intent_uuid, valid_from, valid_to
        FROM projected WHERE NOT EXISTS (SELECT 1 FROM missing)
        ON CONFLICT (family,resource_uuid,version_uuid) DO NOTHING
    )
    SELECT EXISTS (SELECT 1 FROM missing) INTO inconsistent;
    IF inconsistent THEN
        RAISE EXCEPTION 'Retained history exclusion conflicts with control authority';
    END IF;
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_expiry_sync() FROM PUBLIC;
-- End history_expiry_projection

-- Begin archive_history_and_erasure
-- Packed history catalogs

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
-- End archive_history_and_erasure

-- Begin archive_retrieval
-- Physical obligations survive withdrawal and expiry of their last consumer.
ALTER TABLE hubuum_control.history_archive_captures
    ADD COLUMN retrieval_withdrawn boolean NOT NULL DEFAULT false;
CREATE TABLE hubuum_control.archive_retrieval_attempts (
    id uuid PRIMARY KEY,
    physical_identity bytea NOT NULL UNIQUE CHECK (octet_length(physical_identity) = 32),
    location jsonb NOT NULL CHECK (jsonb_typeof(location) = 'object'),
    ordinal integer NOT NULL CHECK (ordinal BETWEEN 0 AND 65535),
    block_bytes integer NOT NULL CHECK (block_bytes BETWEEN 1 AND 1048576),
    ticket bytea NOT NULL CHECK (octet_length(ticket) BETWEEN 1 AND 8192),
    incarnation uuid NOT NULL,
    deletion_revision bigint NOT NULL CHECK (deletion_revision >= 0),
    admitted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    due_at timestamptz DEFAULT clock_timestamp(),
    poll_count integer NOT NULL DEFAULT 0 CHECK (poll_count BETWEEN 0 AND 672),
    poll_worker uuid, poll_token uuid, poll_until timestamptz,
    observation text CHECK (observation IN ('archived','restoring','direct','temporary','missing','corrupt','unavailable')),
    observed_at timestamptz, readable_until timestamptz,
    CHECK ((poll_token IS NULL) = (poll_worker IS NULL) AND (poll_token IS NULL) = (poll_until IS NULL)),
    CHECK ((observation IS NULL) = (observed_at IS NULL)),
    CHECK ((observation IS NOT DISTINCT FROM 'temporary') = (readable_until IS NOT NULL))
);
CREATE INDEX archive_retrieval_due ON hubuum_control.archive_retrieval_attempts(incarnation,deletion_revision,due_at,id)
    WHERE due_at IS NOT NULL AND poll_count < 672; -- hubuum-compat: bounded-transactional-index
CREATE TABLE hubuum_control.archive_retrieval_consumers (
    capture_id uuid NOT NULL,
    ordinal integer NOT NULL,
    principal uuid NOT NULL,
    attempt_id uuid NOT NULL REFERENCES hubuum_control.archive_retrieval_attempts(id),
    PRIMARY KEY (capture_id, ordinal)
);
CREATE INDEX archive_retrieval_attempt_consumers ON hubuum_control.archive_retrieval_consumers(attempt_id); -- hubuum-compat: bounded-transactional-index
CREATE TABLE hubuum_control.archive_retrieval_capacity (
    id integer PRIMARY KEY CHECK (id = 1),
    attempts integer NOT NULL CHECK (attempts BETWEEN 0 AND 1024),
    consumers integer NOT NULL CHECK (consumers BETWEEN 0 AND 65536),
    reserved_bytes bigint NOT NULL CHECK (reserved_bytes BETWEEN 0 AND 1073741824)
);
INSERT INTO hubuum_control.archive_retrieval_capacity VALUES (1,0,0,0);
REVOKE ALL ON hubuum_control.archive_retrieval_attempts, hubuum_control.archive_retrieval_consumers,
    hubuum_control.archive_retrieval_capacity FROM PUBLIC;

CREATE FUNCTION hubuum_control.detach_archive_retrieval_consumers() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $detach$
DECLARE detached integer;
BEGIN
    DELETE FROM hubuum_control.archive_retrieval_consumers WHERE capture_id=OLD.id;
    GET DIAGNOSTICS detached = ROW_COUNT;
    IF detached > 0 THEN
        UPDATE hubuum_control.archive_retrieval_capacity SET consumers=consumers-detached WHERE id=1;
    END IF;
    RETURN NULL;
END $detach$;
REVOKE ALL ON FUNCTION hubuum_control.detach_archive_retrieval_consumers() FROM PUBLIC;
CREATE TRIGGER detach_withdrawn_archive_retrieval AFTER UPDATE OF retrieval_withdrawn
    ON hubuum_control.history_archive_captures FOR EACH ROW
    WHEN (NEW.retrieval_withdrawn AND NOT OLD.retrieval_withdrawn)
    EXECUTE FUNCTION hubuum_control.detach_archive_retrieval_consumers();
CREATE TRIGGER detach_reclaimed_archive_retrieval AFTER DELETE
    ON hubuum_control.history_archive_captures FOR EACH ROW WHEN (NOT OLD.retrieval_withdrawn)
    EXECUTE FUNCTION hubuum_control.detach_archive_retrieval_consumers();

-- Task control, timeouts and account deactivation all withdraw the exact consumer.
CREATE FUNCTION hubuum_control.withdraw_cancelled_archive_task() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $cancel$
BEGIN
    UPDATE hubuum_control.history_archive_captures c SET retrieval_withdrawn=true
        WHERE c.id=(NEW.logical_identity #>> '{subject,identity,identity}')::uuid
          AND (c.material->>'task_id')::integer=NEW.id AND NOT c.retrieval_withdrawn;
    RETURN NULL;
END $cancel$;
REVOKE ALL ON FUNCTION hubuum_control.withdraw_cancelled_archive_task() FROM PUBLIC;
CREATE TRIGGER withdraw_cancelled_archive_task AFTER UPDATE OF cancel_requested_at,status ON public.tasks
    FOR EACH ROW WHEN (NEW.kind='archive_query' AND
        ((OLD.cancel_requested_at IS NULL AND NEW.cancel_requested_at IS NOT NULL) OR
         (OLD.status IS DISTINCT FROM NEW.status AND NEW.status='cancelled')))
    EXECUTE FUNCTION hubuum_control.withdraw_cancelled_archive_task();

-- Both attachment and withdrawal use the capture's original execution authority.
CREATE FUNCTION hubuum_control.archive_retrieval_owned_capture(
    capture uuid, actor uuid, parent uuid, parent_token uuid, child uuid, child_token uuid,
    runtime uuid, runtime_token uuid) RETURNS jsonb
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $owned$
DECLARE original jsonb; image uuid; deletion bigint;
BEGIN
    IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN RETURN NULL; END IF;
    SELECT c.material INTO original FROM hubuum_control.history_archive_captures c WHERE c.id=capture AND c.principal=actor;
    IF NOT FOUND OR (original->>'runtime')::uuid IS DISTINCT FROM runtime
        OR (original #>> '{execution,parent}')::uuid IS DISTINCT FROM parent
        OR (original #>> '{execution,child}')::uuid IS DISTINCT FROM child THEN RETURN NULL; END IF;
    image := (original #>> '{fence,incarnation}')::uuid;
    deletion := (original #>> '{fence,revision}')::bigint;
    IF public.hubuum_archive_history_entry(runtime,runtime_token,image,deletion) IS NOT TRUE THEN RETURN NULL; END IF;
    IF public.hubuum_history_producer_execution(parent,child,child_token) IS NOT TRUE THEN RETURN NULL; END IF;
    IF public.hubuum_history_publication_execution(parent,parent_token,image,deletion,
            (original #>> '{execution,history,authority_revision}')::bigint,
            (original #>> '{execution,generation}')::bigint,'archive_read') IS NOT TRUE THEN RETURN NULL; END IF;
    RETURN original;
END $owned$;
REVOKE ALL ON FUNCTION hubuum_control.archive_retrieval_owned_capture(uuid,uuid,uuid,uuid,uuid,uuid,uuid,uuid) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_withdraw_retrieval(
    capture uuid, actor uuid, parent uuid, parent_token uuid, child uuid, child_token uuid,
    runtime uuid, runtime_token uuid) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $withdraw$
DECLARE original jsonb; withdrawn boolean;
BEGIN
    original := hubuum_control.archive_retrieval_owned_capture(capture,actor,parent,parent_token,child,child_token,runtime,runtime_token);
    IF original IS NULL THEN RETURN false; END IF;
    SELECT c.retrieval_withdrawn INTO withdrawn FROM hubuum_control.history_archive_captures c
        WHERE c.id=capture AND c.principal=actor AND c.material-'reserved_read_bytes'=original-'reserved_read_bytes' FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    IF NOT withdrawn THEN
        UPDATE hubuum_control.history_archive_captures SET retrieval_withdrawn=true WHERE id=capture;
    END IF;
    RETURN true;
END $withdraw$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_withdraw_retrieval(uuid,uuid,uuid,uuid,uuid,uuid,uuid,uuid) FROM PUBLIC;

-- No result means that the original capture or binding changed. A row with
-- a null attempt is a bounded capacity rejection. The new flag grants dispatch
-- to the first committed caller only. A retry must observe the stored intent.
CREATE FUNCTION public.hubuum_history_archive_reserve_retrieval(
    capture uuid, actor uuid, location jsonb, slot integer, physical bytea, size_bytes integer, ticket bytea,
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid)
RETURNS TABLE(attempt_id uuid, created boolean)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reserve$
DECLARE
    original jsonb; image uuid; deletion bigint; subject uuid; cutoff timestamptz;
    existing hubuum_control.archive_retrieval_attempts%ROWTYPE;
    consumer hubuum_control.archive_retrieval_consumers%ROWTYPE;
    capacity hubuum_control.archive_retrieval_capacity%ROWTYPE;
BEGIN
    IF octet_length(physical) <> 32 OR physical = decode(repeat('00',32),'hex')
        OR slot NOT BETWEEN 0 AND 65535 OR size_bytes NOT BETWEEN 1 AND 1048576
        OR octet_length(ticket) NOT BETWEEN 1 AND 8192 THEN RETURN; END IF;
    original := hubuum_control.archive_retrieval_owned_capture(capture,actor,parent,parent_token,child,child_token,runtime,runtime_token);
    IF original IS NULL OR original #> '{archive,location}' IS DISTINCT FROM location
        OR (NOT (original ? 'read_budget_root') AND original->>'coverage' IS DISTINCT FROM 'complete')
        THEN RETURN; END IF;
    image := (original #>> '{fence,incarnation}')::uuid;
    deletion := (original #>> '{fence,revision}')::bigint;
    subject := (original #>> '{selection,resource}')::uuid;
    cutoff := LEAST((original->>'available_until')::timestamptz,
                    (original #>> '{execution,deadline}')::timestamptz);
    IF public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN; END IF;

    PERFORM 1 FROM hubuum_control.history_archive_captures c WHERE c.id=capture AND c.principal=actor
        AND NOT c.retrieval_withdrawn AND c.material-'reserved_read_bytes'=original-'reserved_read_bytes' FOR SHARE;
    IF NOT FOUND THEN RETURN; END IF;
    -- Check both grouped pins before reserving physical retrieval capacity.
    -- Enrollment never spends a read attempt.
    IF original ? 'read_budget_root' THEN
        PERFORM hubuum_control.archive_read_budget(original,0,cutoff);
    END IF;
    SELECT * INTO STRICT capacity FROM hubuum_control.archive_retrieval_capacity WHERE id=1 FOR UPDATE;
    IF cutoff IS NULL OR cutoff <= clock_timestamp() THEN RETURN; END IF;
    SELECT a.* INTO existing FROM hubuum_control.archive_retrieval_attempts a WHERE a.physical_identity=physical;
    IF existing.id IS NOT NULL AND (existing.location <> location OR existing.ordinal <> slot
        OR existing.ticket <> ticket OR existing.block_bytes <> size_bytes
        OR existing.incarnation <> image OR existing.deletion_revision <> deletion) THEN RETURN; END IF;

    SELECT c.* INTO consumer FROM hubuum_control.archive_retrieval_consumers c
        WHERE c.capture_id=capture AND c.ordinal=slot;
    IF FOUND THEN
        IF consumer.principal=actor AND consumer.attempt_id=existing.id THEN
            RETURN QUERY SELECT existing.id,false;
        END IF;
        RETURN;
    END IF;
    IF capacity.consumers >= 65536 OR (existing.id IS NULL AND
        (capacity.attempts >= 1024 OR capacity.reserved_bytes + size_bytes > 1073741824)) THEN
        RETURN QUERY SELECT NULL::uuid,false;
        RETURN;
    END IF;

    created := existing.id IS NULL;
    IF created THEN
        attempt_id := gen_random_uuid();
        INSERT INTO hubuum_control.archive_retrieval_attempts
            (id,physical_identity,location,ordinal,block_bytes,ticket,incarnation,deletion_revision)
            VALUES(attempt_id,physical,location,slot,size_bytes,ticket,image,deletion);
    ELSE
        attempt_id := existing.id;
    END IF;
    INSERT INTO hubuum_control.archive_retrieval_consumers VALUES(capture,slot,actor,attempt_id);
    UPDATE hubuum_control.archive_retrieval_capacity SET consumers=consumers+1,
        attempts=attempts+created::integer,
        reserved_bytes=reserved_bytes+CASE WHEN created THEN size_bytes ELSE 0 END WHERE id=1;
    RETURN NEXT;
END $reserve$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reserve_retrieval(uuid,uuid,jsonb,integer,bytea,integer,bytea,uuid,uuid,uuid,uuid,uuid,uuid) FROM PUBLIC;

-- A replacement API/worker process registers its own archive execution. No
-- consumer session or expired original producer can lend it authority.
CREATE FUNCTION hubuum_control.archive_retrieval_reader(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $worker$
BEGIN
    IF public.hubuum_archive_history_entry(runtime,runtime_token,image,deletion) IS NOT TRUE THEN RETURN false; END IF;
    IF public.hubuum_history_producer_execution(parent,child,child_token) IS NOT TRUE THEN RETURN false; END IF;
    IF public.hubuum_history_publication_execution(parent,parent_token,image,deletion,history,generation,'archive_read') IS NOT TRUE THEN RETURN false; END IF;
    RETURN EXISTS (SELECT 1 FROM hubuum_control.history_publication_owners p WHERE p.id=parent AND p.runtime_id=runtime);
END $worker$;
REVOKE ALL ON FUNCTION hubuum_control.archive_retrieval_reader(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint) FROM PUBLIC;

CREATE FUNCTION hubuum_control.archive_retrieval_poll_worker(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $worker$
BEGIN
    IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN RETURN false; END IF;
    RETURN hubuum_control.archive_retrieval_reader(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation);
END $worker$;
REVOKE ALL ON FUNCTION hubuum_control.archive_retrieval_poll_worker(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint) FROM PUBLIC;

-- A rejected archive task rolls back its queue row and source pin together.
-- Commit the same bounded expiry cleanup separately so the next caller can progress.
CREATE FUNCTION public.hubuum_history_archive_reclaim_expired_captures(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz)
RETURNS void LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reclaim$
BEGIN
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive execution unavailable' USING ERRCODE='55000';
    END IF;
    PERFORM 1 FROM hubuum_control.history_archive_capture_capacity WHERE id=1 FOR UPDATE;
    IF deadline <= clock_timestamp() THEN RAISE EXCEPTION 'Archive execution expired' USING ERRCODE='55000'; END IF;
    WITH expired AS (
        SELECT id FROM hubuum_control.history_archive_captures
        WHERE expires_at <= clock_timestamp() AND NOT publication_claimed ORDER BY expires_at,id LIMIT 16 FOR UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM hubuum_control.history_archive_captures c USING expired WHERE c.id=expired.id RETURNING c.bytes
    )
    UPDATE hubuum_control.history_archive_capture_capacity
        SET captures=captures-(SELECT count(*)::integer FROM removed),
            bytes=bytes-(SELECT COALESCE(sum(bytes),0) FROM removed) WHERE id=1;
END $reclaim$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reclaim_expired_captures(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_claim_retrieval_poll(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz)
RETURNS TABLE(attempt_id uuid, lease_token uuid, location jsonb, ordinal integer,
              physical_identity bytea, block_bytes integer, ticket bytea)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $claim$
DECLARE selected uuid; observed timestamptz;
BEGIN
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive observation worker unavailable' USING ERRCODE='55000';
    END IF;
    observed := clock_timestamp();
    IF deadline <= observed THEN RAISE EXCEPTION 'Archive observation worker expired' USING ERRCODE='55000'; END IF;
    SELECT a.id INTO selected FROM hubuum_control.archive_retrieval_attempts a
        WHERE a.incarnation=image AND a.deletion_revision=deletion AND a.due_at <= observed AND a.poll_count < 672
            AND (a.poll_until IS NULL OR a.poll_until <= observed)
        ORDER BY a.due_at,a.id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF FOUND THEN
        RETURN QUERY UPDATE hubuum_control.archive_retrieval_attempts a SET
            poll_worker=child,poll_token=gen_random_uuid(),poll_until=observed+interval '2 minutes',poll_count=poll_count+1
            WHERE a.id=selected RETURNING a.id,a.poll_token,a.location,a.ordinal,a.physical_identity,a.block_bytes,a.ticket;
    END IF;
END $claim$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_claim_retrieval_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_record_retrieval_observation(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz,
    attempt uuid, token uuid, physical bytea, reference jsonb, slot integer, size_bytes integer, expected_ticket bytea,
    outcome text, temporary_until timestamptz) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $record$
DECLARE recorded timestamptz;
BEGIN
    IF outcome IS NULL OR outcome NOT IN ('archived','restoring','direct','temporary','missing','corrupt','unavailable')
        OR (outcome='temporary') <> (temporary_until IS NOT NULL)
        OR (temporary_until IS NOT NULL AND NOT isfinite(temporary_until)) OR deadline IS NULL THEN RETURN false; END IF;
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN RETURN false; END IF;
    PERFORM 1 FROM hubuum_control.archive_retrieval_attempts a WHERE a.id=attempt AND a.poll_token=token AND a.poll_worker=child
        AND a.incarnation=image AND a.deletion_revision=deletion AND a.physical_identity=physical AND a.location=reference
        AND a.ordinal=slot AND a.block_bytes=size_bytes AND a.ticket=expected_ticket FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    recorded := clock_timestamp();
    UPDATE hubuum_control.archive_retrieval_attempts SET observation=outcome,observed_at=recorded,
        readable_until=temporary_until,poll_worker=NULL,poll_token=NULL,poll_until=NULL,
        due_at=CASE WHEN outcome IN ('direct','missing','corrupt') OR poll_count>=672 THEN NULL
                    WHEN temporary_until>recorded THEN temporary_until ELSE recorded+interval '15 minutes' END
        WHERE id=attempt AND poll_until>recorded AND deadline>recorded;
    RETURN FOUND;
END $record$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_record_retrieval_observation(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,bytea,jsonb,integer,integer,bytea,text,timestamptz) FROM PUBLIC;

-- A descriptor with dependencies is readable only as a verified grouped
-- source. Reading the frame never upgrades its own coverage to complete.
CREATE FUNCTION hubuum_control.archive_read_group_pin(pin jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog AS $pin$
    SELECT (jsonb_typeof(pin->'read_budget_root')='string'
        AND NOT (pin ?| ARRAY['task_id','movement','receipt_scope'])
        AND pin #>> '{selection,family}'='collection_history'
        AND jsonb_typeof(pin->'authorization')='object'
        AND CASE
            WHEN deps='[]'::jsonb THEN pin->>'coverage'='complete'
            WHEN jsonb_typeof(deps) IS DISTINCT FROM 'array' THEN false
            WHEN jsonb_array_length(deps) BETWEEN 1 AND 128 THEN
                pin->>'coverage'='dependency_incomplete'
                AND descriptor->'format_version' IN ('1'::jsonb,'2'::jsonb,'3'::jsonb)
                AND proof->'authorization'=pin->'authorization'
                AND proof #> '{authorization,identity}'=descriptor->'identity'
                AND proof->'valid_from'=descriptor->'valid_from'
                AND proof->'valid_to'=descriptor->'valid_to'
                AND proof->'payload_digest'=descriptor->'payload_digest'
                AND (SELECT count(DISTINCT value) FROM jsonb_array_elements_text(deps)
                     WHERE value <> descriptor #>> '{identity,version}'
                       AND value ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$')
                    = jsonb_array_length(deps)
            ELSE false
        END) IS TRUE
    FROM (SELECT pin->'archive' AS descriptor, pin #> '{archive,dependencies}' AS deps,
                 pin #> '{hot,verified_primary_v1}' AS proof) AS facts
$pin$;
REVOKE ALL ON FUNCTION hubuum_control.archive_read_group_pin(jsonb) FROM PUBLIC;

-- A retained dependency and its referring capture share a single cumulative
-- allowance. The caller locks the member first (or is inserting it), then
-- this helper locks the self-rooted owner. Never follow a chain of owners.
-- A root debit is written by the caller itself. Retiring a member never
-- refunds its owner, and retiring the owner makes further debits impossible.
CREATE FUNCTION hubuum_control.archive_read_budget(pin jsonb, debit bigint, deadline timestamptz)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog AS $budget$
DECLARE
    root_id uuid := (pin->>'read_budget_root')::uuid;
    member_id uuid := (pin->>'id')::uuid;
    cutoff timestamptz := (pin->>'available_until')::timestamptz;
    consumed bigint := (pin->>'reserved_read_bytes')::bigint;
    anchor jsonb; aggregate_bytes bigint; checked_at timestamptz;
BEGIN
    IF root_id=member_id THEN
        anchor := pin;
    ELSE
        SELECT c.material INTO anchor FROM hubuum_control.history_archive_captures c
            WHERE c.id=root_id AND c.principal=(pin->>'principal')::uuid
                AND c.expires_at>=cutoff AND NOT c.retrieval_withdrawn
                AND c.material->>'read_budget_root'=root_id::text
            FOR UPDATE;
    END IF;
    checked_at := clock_timestamp();
    aggregate_bytes := (anchor->>'reserved_read_bytes')::bigint;
    IF (anchor IS NOT NULL AND root_id::text=pin->>'read_budget_root'
        AND root_id<>'00000000-0000-0000-0000-000000000000'::uuid
        AND anchor->>'id'=root_id::text AND anchor->>'principal'=pin->>'principal'
        AND hubuum_control.archive_read_group_pin(anchor)
        AND hubuum_control.archive_read_group_pin(pin)
        AND (anchor->>'available_until')::timestamptz>=cutoff
        AND anchor->'fence'=pin->'fence'
        AND pin #>> '{execution,history,incarnation}'=pin #>> '{fence,incarnation}'
        AND (pin #>> '{execution,history,deletion_revision}')::bigint=(pin #>> '{fence,revision}')::bigint
        AND anchor #> '{execution,history}'=pin #> '{execution,history}'
        AND anchor #> '{execution,generation}'=pin #> '{execution,generation}'
        AND (pin #>> '{execution,history,authority_revision}')::bigint=
            (SELECT authority_revision FROM hubuum_control.history_lifecycle_control WHERE id=1)
        AND (pin #>> '{execution,generation}')::bigint=
            (SELECT generation FROM hubuum_control.history_publication_control WHERE id=1)
        AND cutoff>checked_at AND deadline>checked_at
        AND (pin #>> '{selection,resource}') IS NOT NULL AND (anchor #>> '{selection,resource}') IS NOT NULL
        AND public.hubuum_history_archive_resource_available((pin #>> '{selection,resource}')::uuid)
        AND public.hubuum_history_archive_resource_available((anchor #>> '{selection,resource}')::uuid)
        AND consumed BETWEEN 0 AND aggregate_bytes AND debit>=0) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive shared read budget unavailable' USING ERRCODE='55000';
    END IF;
    IF debit>67108864-aggregate_bytes THEN
        RAISE EXCEPTION 'Archive cumulative read work exhausted' USING ERRCODE='54000';
    END IF;
    IF root_id<>member_id AND debit>0 THEN
        UPDATE hubuum_control.history_archive_captures
            SET material=jsonb_set(anchor,'{reserved_read_bytes}',to_jsonb(aggregate_bytes+debit))
            WHERE id=root_id;
    END IF;
END $budget$;
REVOKE ALL ON FUNCTION hubuum_control.archive_read_budget(jsonb,bigint,timestamptz) FROM PUBLIC;

-- Reopen an existing attachment with a fresh registered reader. Never replace
-- the original producer or its cumulative read reservation.
CREATE FUNCTION public.hubuum_history_archive_resume_retrieval(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz,
    capture uuid, actor uuid, access_mode text)
RETURNS TABLE(material jsonb, observations jsonb, observed_at timestamptz, budget_limited boolean, withdrawn boolean, task_collection integer)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $resume$
DECLARE original jsonb; cutoff timestamptz; can_read boolean; bindings_match boolean; consumed bigint; checked_at timestamptz;
    task_number integer; task_resource text; debit bigint;
BEGIN
    IF access_mode='inspect_path' THEN
        -- A path is inspected in one fixed snapshot after external policy I/O.
        -- Do not lock captures here. The caller must also verify the original
        -- execution for a direct reader without a consumer subscription.
        IF current_setting('transaction_isolation') <> 'repeatable read'
           OR hubuum_control.archive_retrieval_reader(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
            RAISE EXCEPTION 'Archive path reader is unavailable' USING ERRCODE='55000';
        END IF;
        SELECT c.material,c.expires_at,c.retrieval_withdrawn INTO original,cutoff,withdrawn
            FROM hubuum_control.history_archive_captures c
            WHERE c.id=capture AND c.principal=actor AND hubuum_control.archive_read_group_pin(c.material);
        IF NOT FOUND THEN RAISE EXCEPTION 'Archive path capture unavailable' USING ERRCODE='55000'; END IF;
    ELSE
        IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
            RAISE EXCEPTION 'Archive reader is unavailable' USING ERRCODE='55000';
        END IF;
        IF access_mode NOT IN ('inspect','reserve_read','withdraw') THEN
            RAISE EXCEPTION 'Invalid archive retrieval access mode' USING ERRCODE='22023';
        END IF;
        -- Pin the task row before its capture, using the existing stable-identity index.
        SELECT t.id,(t.discovery_metadata #>> '{data,target,collection_id}')::integer,
            t.logical_identity #>> '{references,/discovery_metadata/data/target/collection_id,reference,identity}'
            INTO task_number,task_collection,task_resource
            FROM public.tasks t WHERE t.logical_identity #>> '{subject,identity,identity}'=capture::text
              AND t.kind='archive_query' AND t.discovery_metadata #>> '{data,target,type}'='collection'
              AND t.logical_identity #>> '{references,/submitted_by,reference,identity}'=actor::text
              AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL AND t.status NOT IN ('failed','cancelled')
              AND public.hubuum_task_admission_allowed(t.id) AND public.hubuum_task_outputs_visible(t.id)
            FOR SHARE OF t;
        SELECT c.material,c.expires_at,c.retrieval_withdrawn INTO original,cutoff,withdrawn
            FROM hubuum_control.history_archive_captures c
            WHERE c.id=capture AND c.principal=actor AND
              (CASE WHEN c.material ? 'task_id' THEN (c.material->>'task_id')::integer=task_number
                  AND c.material #>> '{selection,resource}'=task_resource AND task_collection IS NOT NULL
               ELSE task_number IS NULL AND (c.retrieval_withdrawn OR EXISTS (
                  SELECT 1 FROM hubuum_control.archive_retrieval_consumers sub WHERE sub.capture_id=c.id)) END)
            FOR UPDATE OF c;
    END IF;
    IF NOT FOUND THEN RETURN; END IF;
    checked_at := clock_timestamp();
    IF deadline <= checked_at OR (original #>> '{fence,incarnation}')::uuid IS DISTINCT FROM image
        OR (original #>> '{fence,revision}')::bigint IS DISTINCT FROM deletion
        OR (original #>> '{execution,history,authority_revision}')::bigint IS DISTINCT FROM history
        OR (original #>> '{execution,generation}')::bigint IS DISTINCT FROM generation
        OR public.hubuum_history_archive_resource_available((original #>> '{selection,resource}')::uuid) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive source unavailable' USING ERRCODE='55000';
    END IF;
    observed_at := checked_at;
    material := original;
    budget_limited := false;
    IF withdrawn THEN
        observations := '[]'::jsonb;
        RETURN NEXT;
        RETURN;
    END IF;
    -- At most two groups per observation kind, regardless of block count.
    SELECT jsonb_agg(jsonb_build_object('kind',g.kind,'until',g.until,'exhausted',g.exhausted)),
        bool_and(CASE g.kind WHEN 'direct' THEN true WHEN 'temporary' THEN g.until>checked_at ELSE false END),
        bool_and(g.bindings_match) INTO observations,can_read,bindings_match FROM (
            SELECT a.observation AS kind,min(a.readable_until) AS until,
                bool_and(a.incarnation=image AND a.deletion_revision=deletion AND a.ordinal=c.ordinal
                    AND a.location=(original #> '{archive,location}') AND c.principal=actor) AS bindings_match,
                (a.poll_count>=672 AND (a.poll_until IS NULL OR a.poll_until<=checked_at)) AS exhausted
            FROM hubuum_control.archive_retrieval_consumers c
            JOIN hubuum_control.archive_retrieval_attempts a ON a.id=c.attempt_id
            WHERE c.capture_id=capture
            GROUP BY a.observation,(a.poll_count>=672 AND (a.poll_until IS NULL OR a.poll_until<=checked_at))
        ) g;
    IF observations IS NULL THEN
        IF task_number IS NULL THEN RETURN; END IF;
        observations := '[]'::jsonb;
        can_read := original->>'coverage'='complete' AND jsonb_typeof(original->'archive')='object';
    ELSIF bindings_match IS NOT TRUE THEN RAISE EXCEPTION 'Archive retrieval subscription changed' USING ERRCODE='55000'; END IF;
    IF access_mode='withdraw' THEN
        UPDATE hubuum_control.history_archive_captures SET retrieval_withdrawn=true WHERE id=capture;
        withdrawn := true;
        observations := '[]'::jsonb;
    ELSIF access_mode='reserve_read' AND can_read AND checked_at<cutoff THEN
        consumed := (original->>'reserved_read_bytes')::bigint;
        debit := 16777216;
        IF original ? 'read_budget_root' THEN
            debit := 8388608;
            PERFORM hubuum_control.archive_read_budget(original,debit,deadline);
        END IF;
        IF consumed+debit>67108864 THEN budget_limited := true;
        ELSE
            UPDATE hubuum_control.history_archive_captures c
                SET material=jsonb_set(original,'{reserved_read_bytes}',to_jsonb(consumed+debit))
                WHERE c.id=capture RETURNING c.material INTO material;
        END IF;
    END IF;
    RETURN NEXT;
END $resume$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_resume_retrieval(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,text) FROM PUBLIC;

-- Each output fragment shares its source capture's inventory, staging
-- reservation and reclamation. A hot row is already in the captured material.
ALTER TABLE hubuum_control.history_archive_captures
    ADD COLUMN timeline_id uuid, ADD COLUMN timeline_ordinal smallint,
    ADD COLUMN timeline_header bytea, ADD COLUMN timeline_row bytea;
ALTER TABLE hubuum_control.history_archive_captures ADD CONSTRAINT archive_timeline_member CHECK (
    (timeline_id IS NULL AND timeline_ordinal IS NULL AND timeline_header IS NULL AND timeline_row IS NULL)
    OR (timeline_id IS NOT NULL AND timeline_id <> '00000000-0000-0000-0000-000000000000'::uuid
        AND timeline_ordinal IS NOT NULL AND timeline_ordinal BETWEEN 0 AND 999
        AND (timeline_ordinal=0)=(timeline_header IS NOT NULL)
        AND (timeline_header IS NULL OR octet_length(timeline_header) BETWEEN 1 AND 262144)
        AND (timeline_row IS NULL OR (octet_length(timeline_row) BETWEEN 1 AND 4194304
            AND jsonb_typeof(material #> '{hot,verified_primary_v1}') IS NOT DISTINCT FROM 'object')))
) NOT VALID;
ALTER TABLE hubuum_control.history_archive_captures VALIDATE CONSTRAINT archive_timeline_member;
CREATE UNIQUE INDEX history_archive_timeline_members ON hubuum_control.history_archive_captures
    (timeline_id,timeline_ordinal) WHERE timeline_id IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- A new reader can check only the ordered pins already enrolled for its
-- checkpoint. Direct pins still require the original producer and runtime.
CREATE FUNCTION public.hubuum_history_archive_validate_timeline(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz,
    subject uuid, actor uuid, common_fields jsonb, pins jsonb, checkpoint uuid)
RETURNS TABLE(unchanged boolean, observed_at timestamptz)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $timeline$
DECLARE binding jsonb; direct boolean; cutoff timestamptz;
BEGIN
    IF current_setting('transaction_isolation') <> 'repeatable read'
       OR hubuum_control.archive_retrieval_reader(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive timeline reader is unavailable' USING ERRCODE='55000';
    END IF;
    IF jsonb_typeof(common_fields) IS DISTINCT FROM 'object' OR jsonb_typeof(pins) IS DISTINCT FROM 'array'
       OR jsonb_array_length(pins) NOT BETWEEN 1 AND 1000
       OR public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN; END IF;
    binding := jsonb_build_object('selection',jsonb_build_object('resource',subject));
    IF checkpoint IS NULL THEN
        binding := binding || jsonb_build_object('runtime',runtime, 'execution',jsonb_build_object('parent',parent,'child',child));
    ELSIF (common_fields #>> '{fence,incarnation}')::uuid IS DISTINCT FROM image
          OR (common_fields #>> '{fence,revision}')::bigint IS DISTINCT FROM deletion
          OR (common_fields #>> '{execution,history,authority_revision}')::bigint IS DISTINCT FROM history
          OR (common_fields #>> '{execution,generation}')::bigint IS DISTINCT FROM generation THEN
        RETURN;
    END IF;
    -- Keep missing rows in the aggregate. Hash only the potentially large
    -- description, with no serialization or timezone assumptions for metadata.
    -- Check the binding after the ID join so a hash join need not decompress
    -- unrelated captures belonging to the same actor.
    SELECT min(c.expires_at),
           bool_and(c.id IS NOT NULL AND c.material @> binding AND NOT c.retrieval_withdrawn AND NOT EXISTS (
               SELECT 1 FROM hubuum_control.archive_retrieval_consumers s WHERE s.capture_id=c.id)),
           bool_and((checkpoint IS NULL OR (c.timeline_id IS NOT DISTINCT FROM checkpoint
                     AND c.timeline_ordinal IS NOT DISTINCT FROM p.n-1)) AND
                    CASE WHEN jsonb_typeof(c.material #> '{hot,payload,description}')='string'
                    THEN jsonb_set(c.material,'{hot,payload,description}',to_jsonb(encode(
                        sha256(convert_to(c.material #>> '{hot,payload,description}', 'UTF8')), 'hex')),false)
                    ELSE c.material END IS NOT DISTINCT FROM (common_fields || p.pin))
        INTO cutoff, direct, unchanged
        FROM jsonb_array_elements(pins) WITH ORDINALITY AS p(pin,n)
        LEFT JOIN hubuum_control.history_archive_captures c
            ON c.id=(p.pin->>'id')::uuid AND c.principal=actor;
    observed_at := clock_timestamp();
    IF direct AND observed_at < cutoff AND observed_at < deadline THEN RETURN NEXT; END IF;
END $timeline$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_validate_timeline(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,jsonb,jsonb,uuid) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_stage_timeline(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz,
    subject uuid, actor uuid, common_fields jsonb, pins jsonb, checkpoint uuid, header bytea, bodies bytea[])
RETURNS TABLE(unchanged boolean, observed_at timestamptz)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $stage$
DECLARE used bigint; extra bigint; largest integer; inputs bigint; cutoff timestamptz; members integer; updated integer;
BEGIN
    SELECT decision.unchanged,decision.observed_at INTO unchanged,observed_at
        FROM public.hubuum_history_archive_validate_timeline(parent,parent_token,child,child_token,
            runtime,runtime_token,image,deletion,history,generation,deadline,subject,actor,common_fields,pins,NULL) decision;
    IF NOT FOUND THEN RETURN; END IF;
    IF NOT unchanged OR cardinality(bodies)<>jsonb_array_length(pins)
       OR checkpoint='00000000-0000-0000-0000-000000000000'::uuid OR octet_length(header) NOT BETWEEN 1 AND 262144
       OR EXISTS (SELECT 1 FROM hubuum_control.history_archive_captures WHERE timeline_id=checkpoint) THEN
        unchanged := false;
        RETURN NEXT;
        RETURN;
    END IF;

    -- Use the same lock order as capture reclamation. An attachment made
    -- since this snapshot also changes the retrieval counter, aborting the
    -- write before publishing an already-subscribed member.
    SELECT bytes INTO STRICT used FROM hubuum_control.history_archive_capture_capacity WHERE id=1 FOR UPDATE;
    SELECT count(DISTINCT m.id),sum(m.charge),max(m.bytes+m.charge),sum(m.input_bytes),min(m.expires_at)
        INTO members,extra,largest,inputs,cutoff FROM (
            SELECT c.id,c.bytes,c.expires_at,octet_length(c.material::text) AS input_bytes,
                   32+COALESCE(octet_length(p.body),0)+CASE WHEN p.n=1 THEN octet_length(header) ELSE 0 END AS charge
            FROM ROWS FROM (jsonb_array_elements(pins),unnest(bodies)) WITH ORDINALITY AS p(pin,body,n)
            JOIN hubuum_control.history_archive_captures c ON c.id=(p.pin->>'id')::uuid
            WHERE c.timeline_id IS NULL AND NOT (c.material ?| ARRAY['task_id','movement','receipt_scope','read_budget_root'])
            ORDER BY c.id FOR UPDATE OF c
        ) m;
    IF members<>jsonb_array_length(pins) THEN
        unchanged := false;
        RETURN NEXT;
        RETURN;
    END IF;
    PERFORM 1 FROM hubuum_control.archive_retrieval_capacity WHERE id=1 FOR SHARE;
    IF clock_timestamp()>=LEAST(cutoff,deadline) THEN RETURN; END IF;
    -- Check the size PostgreSQL will send on reload as well as the shared
    -- adapter's canonical limit. JSONB text can include extra whitespace.
    IF inputs>67108864 OR extra-32*members>16777216 OR largest>5242880 OR used+extra>1073741824 THEN
        RAISE EXCEPTION 'Archive timeline staging capacity exhausted' USING ERRCODE='54000';
    END IF;
    UPDATE hubuum_control.history_archive_captures c
       SET timeline_id=checkpoint, timeline_ordinal=p.n-1,
           timeline_header=CASE WHEN p.n=1 THEN header END, timeline_row=p.body,
           bytes=c.bytes+32+COALESCE(octet_length(p.body),0)+CASE WHEN p.n=1 THEN octet_length(header) ELSE 0 END
      FROM ROWS FROM (jsonb_array_elements(pins),unnest(bodies)) WITH ORDINALITY AS p(pin,body,n)
      WHERE c.id=(p.pin->>'id')::uuid AND c.timeline_id IS NULL;
    GET DIAGNOSTICS updated = ROW_COUNT;
    UPDATE hubuum_control.history_archive_capture_capacity SET bytes=bytes+extra WHERE id=1;
    observed_at := clock_timestamp();
    IF updated<>members OR observed_at>=LEAST(cutoff,deadline) THEN
        RAISE EXCEPTION 'Archive source unavailable' USING ERRCODE='55000';
    END IF;
    RETURN NEXT;
END $stage$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_stage_timeline(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid,jsonb,jsonb,uuid,bytea,bytea[]) FROM PUBLIC;

-- Never filter out an unavailable member and return the remainder. Check
-- aggregate limits before transferring any material to the reader.
CREATE FUNCTION public.hubuum_history_archive_load_timeline(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz,
    checkpoint uuid, actor uuid)
RETURNS TABLE(ordinal smallint, material text, header bytea, body bytea)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $load$
DECLARE subject uuid; cutoff timestamptz; direct boolean; inputs bigint; output_bytes bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'repeatable read'
       OR hubuum_control.archive_retrieval_reader(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive timeline reader is unavailable' USING ERRCODE='55000';
    END IF;
    SELECT (c.material #>> '{selection,resource}')::uuid INTO subject
        FROM hubuum_control.history_archive_captures c
        WHERE c.timeline_id=checkpoint AND c.timeline_ordinal=0 AND c.principal=actor;
    IF subject IS NULL OR public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN; END IF;
    SELECT min(c.expires_at),count(*)=max(c.timeline_ordinal)+1 AND bool_and(
               c.principal=actor AND NOT c.retrieval_withdrawn
               AND (c.material #>> '{selection,resource}')::uuid IS NOT DISTINCT FROM subject
               AND (c.material #>> '{fence,incarnation}')::uuid IS NOT DISTINCT FROM image
               AND (c.material #>> '{fence,revision}')::bigint IS NOT DISTINCT FROM deletion
               AND (c.material #>> '{execution,history,authority_revision}')::bigint IS NOT DISTINCT FROM history
               AND (c.material #>> '{execution,generation}')::bigint IS NOT DISTINCT FROM generation
               AND NOT EXISTS (SELECT 1 FROM hubuum_control.archive_retrieval_consumers s WHERE s.capture_id=c.id)),
           sum(octet_length(c.material::text)),
           sum(COALESCE(octet_length(c.timeline_header),0)+COALESCE(octet_length(c.timeline_row),0))
        INTO cutoff,direct,inputs,output_bytes FROM hubuum_control.history_archive_captures c
        WHERE c.timeline_id=checkpoint;
    IF direct IS NOT TRUE OR clock_timestamp()>=LEAST(cutoff,deadline) THEN RETURN; END IF;
    IF inputs>67108864 OR output_bytes>16777216 THEN
        RAISE EXCEPTION 'Archive timeline staging capacity exhausted' USING ERRCODE='54000';
    END IF;
    RETURN QUERY SELECT c.timeline_ordinal,c.material::text,c.timeline_header,c.timeline_row
        FROM hubuum_control.history_archive_captures c WHERE c.timeline_id=checkpoint;
END $load$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_load_timeline(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,uuid) FROM PUBLIC;

-- Archive query task vocabulary.

SELECT singleton FROM hubuum_control.task_policy WHERE singleton FOR UPDATE;

SELECT public.hubuum_validate_task_policy(policy) FROM hubuum_control.task_policy WHERE singleton;

ALTER TABLE public.tasks DROP CONSTRAINT tasks_kind_check; -- hubuum-compat: widen-enum-check
ALTER TABLE public.tasks ADD CONSTRAINT tasks_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query')) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT tasks_kind_check;
ALTER TABLE hubuum_control.task_accounting DROP CONSTRAINT task_accounting_kind_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE hubuum_control.task_accounting ADD CONSTRAINT task_accounting_kind_check CHECK (kind IN ('import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query')) NOT VALID;
ALTER TABLE hubuum_control.task_accounting VALIDATE CONSTRAINT task_accounting_kind_check;

ALTER TABLE public.tasks DROP CONSTRAINT tasks_wait_shape; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE public.tasks ADD CONSTRAINT tasks_wait_shape CHECK (
    (status = 'waiting') = (wait_token IS NOT NULL)
    AND (wait_token IS NULL OR wait_token <> '00000000-0000-0000-0000-000000000000'::UUID)
    AND (status <> 'waiting' OR task_checkpoint IS NOT NULL)
    AND (task_checkpoint IS NULL OR (
        kind IN ('export','backup','history_expiry','archive_query')
        AND status IN ('queued','validating','running','waiting')
        AND attempt_count > 0 AND started_at IS NOT NULL AND finished_at IS NULL
        AND execution_deadline_at IS NOT NULL
        AND import_effects_committed_at IS NULL AND remote_dispatched_at IS NULL
        AND octet_length(task_checkpoint) BETWEEN 1 AND 65536
        AND jsonb_typeof(task_checkpoint::JSONB) = 'object'
        AND jsonb_typeof(task_checkpoint::JSONB->'format') = 'string'
        AND (task_checkpoint::JSONB->>'format') ~ '^[a-z0-9][a-z0-9._-]{0,63}$'
        AND jsonb_typeof(task_checkpoint::JSONB->'version') = 'number'
        AND (task_checkpoint::JSONB->>'version') ~ '^[1-9][0-9]*$'
        AND (task_checkpoint::JSONB->>'version')::NUMERIC <= 4294967295
        AND jsonb_typeof(task_checkpoint::JSONB->'data') = 'object'
        AND (task_checkpoint::JSONB - ARRAY['format','version','data']) = '{}'::JSONB
    ) IS TRUE)
    AND (status <> 'waiting' OR (lease_token IS NULL AND lease_expires_at IS NULL))
) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT tasks_wait_shape;

CREATE OR REPLACE FUNCTION hubuum_validate_task_admission_policy(candidate JSONB) RETURNS VOID
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
DECLARE scope JSONB; member JSONB; key TEXT; kinds TEXT[];
BEGIN
    IF jsonb_typeof(candidate) IS DISTINCT FROM 'object'
       OR (SELECT count(*) FROM jsonb_object_keys(candidate)) <> 6 THEN
        RAISE EXCEPTION 'Invalid task policy shape';
    END IF;
    FOR scope IN
        SELECT candidate->name FROM unnest(ARRAY['deployment','principal','collection','internal']) AS names(name)
        UNION ALL SELECT value->'capacity' FROM jsonb_array_elements(candidate->'kinds')
    LOOP
        IF jsonb_typeof(scope) IS DISTINCT FROM 'object'
           OR (SELECT count(*) FROM jsonb_object_keys(scope)) <> 3 THEN
            RAISE EXCEPTION 'Invalid task policy scope';
        END IF;
        FOREACH key IN ARRAY ARRAY['outstanding','executing','resident_bytes'] LOOP
            IF jsonb_typeof(scope->key) IS DISTINCT FROM 'number'
               OR (scope->>key) !~ '^[1-9][0-9]*$' OR (scope->>key)::NUMERIC > 9223372036854775807 THEN
                RAISE EXCEPTION 'Invalid task policy capacity';
            END IF;
        END LOOP;
    END LOOP;
    IF jsonb_array_length(candidate->'kinds') IS DISTINCT FROM 9 THEN
        RAISE EXCEPTION 'Task policy must contain every task kind';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(candidate->'kinds');
    IF kinds IS DISTINCT FROM ARRAY['archive_query','backup','export','history_expiry','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
        RAISE EXCEPTION 'Task policy must contain every task kind exactly once';
    END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(candidate->'kinds') LOOP
        IF (SELECT count(*) FROM jsonb_object_keys(member)) <> 3
           OR jsonb_typeof(member->'principal_outstanding') IS DISTINCT FROM 'number'
           OR (member->>'principal_outstanding') !~ '^[1-9][0-9]*$'
           OR (member->>'principal_outstanding')::NUMERIC > 9223372036854775807 THEN
            RAISE EXCEPTION 'Invalid per-principal kind capacity';
        END IF;
    END LOOP;
    IF jsonb_typeof(candidate->'cumulative_input_bytes_per_task') IS DISTINCT FROM 'number'
       OR (candidate->>'cumulative_input_bytes_per_task') !~ '^[1-9][0-9]*$'
       OR (candidate->>'cumulative_input_bytes_per_task')::NUMERIC > 9223372036854775807 THEN
        RAISE EXCEPTION 'Invalid cumulative task byte capacity';
    END IF;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_validate_task_policy(candidate JSONB) RETURNS VOID
LANGUAGE plpgsql SET search_path = pg_catalog AS $function$
DECLARE s JSONB; member JSONB; key TEXT; kinds TEXT[]; slots INTEGER; reserved INTEGER;
BEGIN
    PERFORM public.hubuum_validate_task_admission_policy(candidate - 'scheduling');
    s := candidate->'scheduling';
    IF jsonb_typeof(s) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(s)) <> 5 THEN
        RAISE EXCEPTION 'Invalid scheduling policy shape';
    END IF;
    FOREACH key IN ARRAY ARRAY['execution_slots','internal_reserved_slots','promotion_interval','overdue_seconds'] LOOP
        IF jsonb_typeof(s->key) IS DISTINCT FROM 'number' OR (s->>key) !~ '^[1-9][0-9]*$'
            OR (s->>key)::NUMERIC > 604800 THEN RAISE EXCEPTION 'Invalid scheduling limit'; END IF;
    END LOOP;
    slots := (s->>'execution_slots')::INTEGER;
    reserved := (s->>'internal_reserved_slots')::INTEGER;
    IF slots > 1024 OR reserved > slots OR (slots > 1 AND reserved = slots)
        OR (s->>'promotion_interval')::INTEGER NOT BETWEEN 2 AND 1024 THEN
        RAISE EXCEPTION 'Scheduling reservation must leave ordinary capacity; one slot uses shared mode';
    END IF;
    IF jsonb_typeof(s->'weights') IS DISTINCT FROM 'array' OR jsonb_array_length(s->'weights') <> 9 THEN
        RAISE EXCEPTION 'Every task kind requires a scheduling weight';
    END IF;
    SELECT array_agg(DISTINCT value->>'kind' ORDER BY value->>'kind') INTO kinds FROM jsonb_array_elements(s->'weights');
    IF kinds IS DISTINCT FROM ARRAY['archive_query','backup','export','history_expiry','import','reindex','remote_call','schema_profiling','schema_validation'] THEN
        RAISE EXCEPTION 'Scheduling weights must contain every kind exactly once';
    END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(s->'weights') LOOP
        IF jsonb_typeof(member) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(member)) <> 2
            OR jsonb_typeof(member->'weight') IS DISTINCT FROM 'number' OR (member->>'weight') !~ '^[1-9][0-9]*$'
            OR (member->>'weight')::NUMERIC > 32 THEN RAISE EXCEPTION 'Scheduling weight must be between 1 and 32'; END IF;
    END LOOP;
END
$function$;

CREATE OR REPLACE FUNCTION hubuum_task_scheduling_snapshot() RETURNS JSONB
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $function$
    WITH policy AS MATERIALIZED (SELECT policy->'scheduling' AS settings,generation FROM hubuum_control.task_policy WHERE singleton),
    live AS MATERIALIZED (SELECT w.* FROM hubuum_control.task_workers w JOIN policy p USING(generation) WHERE expires_at > clock_timestamp()),
    pool AS (SELECT least(count(*),(SELECT (settings->>'execution_slots')::BIGINT FROM policy)) AS slots,
        count(*) FILTER (WHERE kinds && ARRAY['reindex','schema_validation','history_expiry']) AS internal,
        count(*) FILTER (WHERE kinds && ARRAY['import','export','backup','remote_call','schema_profiling','archive_query']) AS ordinary FROM live),
    mode AS (SELECT CASE
        WHEN (settings->>'execution_slots')::INTEGER=1 THEN 'single_slot'
        WHEN slots <= (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_workers'
        WHEN internal < (settings->>'internal_reserved_slots')::INTEGER THEN 'insufficient_internal_workers'
        WHEN ordinary=0 THEN 'no_ordinary_workers' END AS reason FROM pool CROSS JOIN policy)
    SELECT jsonb_build_object(
        'mode',CASE WHEN reason IS NULL THEN jsonb_build_object('mode','reserved') ELSE jsonb_build_object('mode','shared','reason',reason) END,
        'eligible_slots',slots,'internal_capable_slots',internal,
        'unsupported_kinds',(SELECT coalesce(jsonb_agg(kind),'[]') FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query']) kind
            WHERE NOT EXISTS (SELECT 1 FROM live WHERE kind=ANY(kinds))),
        'successful_claims',s.successful_claims,'promoted_claims',s.promoted_claims,'ordinary_position',s.ordinary_position)
    FROM hubuum_control.task_scheduler s CROSS JOIN pool CROSS JOIN mode WHERE singleton
$function$;

CREATE OR REPLACE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 9
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query'] THEN
        RAISE EXCEPTION 'Invalid worker registration';
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    lock_wait := (extract(epoch FROM clock_timestamp()-started)*1000000)::BIGINT;
    SELECT * INTO STRICT p FROM hubuum_control.task_policy WHERE singleton;
    SELECT * INTO STRICT s FROM hubuum_control.task_scheduler WHERE singleton;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_workers w JOIN hubuum_control.task_accounting a
        ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.worker_identity=worker) THEN RETURN NULL; END IF;
    DELETE FROM hubuum_control.task_workers w WHERE (expires_at <= clock_timestamp() OR generation <> p.generation)
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation);
    INSERT INTO hubuum_control.task_workers(worker_identity,kinds,expires_at,generation,last_lock_wait_us)
        VALUES(worker,supported,clock_timestamp()+lease_ms*interval '1 millisecond',p.generation,
            lock_wait)
        ON CONFLICT(worker_identity) DO UPDATE SET kinds=EXCLUDED.kinds,expires_at=EXCLUDED.expires_at,generation=EXCLUDED.generation,
            task_identity=NULL,lease_token=NULL,last_lock_wait_us=EXCLUDED.last_lock_wait_us;
    -- Register idle workers before returning so reserved capacity still reflects
    -- the live worker population. Read one supported head in tasks_scheduler_queue
    -- order. Unordered EXISTS can scan the heap past an arbitrarily long
    -- prefix of terminal tasks or unsupported kinds.
    IF (SELECT t.id FROM public.tasks t WHERE t.status='queued' AND t.kind=ANY(supported)
        ORDER BY t.kind, coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            '00000000-0000-0000-0000-000000000000'::UUID), t.created_at, t.id LIMIT 1) IS NULL THEN
        RETURN NULL;
    END IF;
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation','history_expiry'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation','history_expiry'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query']) WITH ORDINALITY AS kinds(kind,ordinal)
        JOIN jsonb_array_elements(settings->'weights') w ON w->>'kind'=kind
        CROSS JOIN LATERAL generate_series(1,(w->>'weight')::INTEGER) weight_slot;
    pos := s.ordinary_position % cardinality(rotation);
    promote := s.successful_claims+1-s.last_promoted_at >= (settings->>'promotion_interval')::BIGINT;
    overdue_before := (clock_timestamp() AT TIME ZONE 'UTC')-(settings->>'overdue_seconds')::INTEGER*interval '1 second';
    IF promote THEN
        -- The existing status/created_at index proves absence cheaply. A due
        -- promotion must not force every ordinary poll to inspect all heads
        -- while the queue is still young. Eligibility is checked below.
        SELECT coalesce(min(created_at)<=overdue_before,FALSE) INTO promote
            FROM public.tasks WHERE status='queued';
    END IF;
    WITH occupied AS MATERIALIZED (
        SELECT * FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL
    ), totals AS (SELECT count(*) FILTER (WHERE internal) AS internal,
        count(*) FILTER (WHERE NOT internal) AS ordinary FROM occupied),
    principals AS (SELECT principal_identity,count(*) AS used FROM occupied WHERE NOT internal GROUP BY principal_identity),
    kinds AS (SELECT kind,count(*) AS used FROM occupied GROUP BY kind),
    collections AS (SELECT identity FROM occupied CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE NOT internal GROUP BY identity HAVING count(*) >= (p.policy #>> '{collection,executing}')::BIGINT),
    distances AS (SELECT kind,min((ordinal-1-pos+cardinality(rotation)) % cardinality(rotation)) AS distance
        FROM unnest(rotation) WITH ORDINALITY AS kinds(kind,ordinal) GROUP BY kind),
    groups AS NOT MATERIALIZED (
        SELECT service.*,d.distance,
            CASE WHEN promote THEN 0 ELSE d.distance END AS lane_distance,
            CASE WHEN promote THEN 0 ELSE service.last_served END AS lane_served
        FROM hubuum_control.task_principal_service service
        JOIN distances d USING(kind) CROSS JOIN totals
        LEFT JOIN principals ON principals.principal_identity=service.principal_identity
        LEFT JOIN kinds ON kinds.kind=service.kind
        JOIN jsonb_array_elements(p.policy->'kinds') limits ON limits->>'kind'=service.kind
        WHERE service.kind=ANY(supported)
        AND coalesce(kinds.used,0) < (limits #>> '{capacity,executing}')::BIGINT
        AND ((service.kind IN ('reindex','schema_validation','history_expiry') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation','history_expiry') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND hubuum_control.task_row_admission_allowed(t)
                -- A kind advertisement never authorizes reinterpreting a future
                -- payload or checkpoint. Rust validates its complete binding
                -- before this claim transaction can commit.
                AND (t.kind<>'history_expiry' OR (
                    ((t.request_payload->'version'='1'::JSONB
                        AND t.request_payload->>'action'='expire_configured_hot_history'
                        AND NOT t.request_payload ? 'recovery')
                     OR (t.request_payload->'version'='2'::JSONB
                        AND t.request_payload->>'action'='resume_retained_batch'
                        AND jsonb_typeof(t.request_payload->'recovery')='object'))
                    AND (t.task_checkpoint IS NULL OR (
                        t.task_checkpoint::JSONB->>'format'='hubuum.history_expiry'
                        AND t.task_checkpoint::JSONB->'version'='1'::JSONB))))
                AND coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
                    '00000000-0000-0000-0000-000000000000'::UUID)=g.principal_identity
                -- Keep eligibility as a per-row lookup so LIMIT can stop the
                -- ordered queue index. A join can sort the entire backlog first.
                AND (SELECT a.identity_resolved AND a.lease_token IS NULL
                    AND a.cumulative_input_bytes::NUMERIC+a.resident_input_bytes <= (p.policy->>'cumulative_input_bytes_per_task')::BIGINT
                    AND (a.internal OR NOT EXISTS (SELECT 1 FROM collections c WHERE c.identity=ANY(a.collection_identities)))
                    FROM hubuum_control.task_accounting a WHERE a.task_id=t.id AND a.generation=p.generation)
            ORDER BY t.created_at,t.id FOR UPDATE OF t SKIP LOCKED LIMIT 1
        ) candidate
    CROSS JOIN LATERAL (SELECT promote AND candidate.created_at <= overdue_before AS promoted) promotion
    -- Preserve the sorted group prefix so ordinary claims can stop after the
    -- first eligible service-history tie. Promotion compares every queue head
    -- by age instead: both prefix keys are zero on those turns.
    ORDER BY g.lane_distance,g.lane_served,promotion.promoted DESC,
        CASE WHEN promotion.promoted THEN candidate.created_at END,CASE WHEN promotion.promoted THEN candidate.id END,
        g.distance,g.last_served,candidate.created_at,candidate.id LIMIT 1;
    IF NOT FOUND THEN RETURN NULL; END IF;
    UPDATE hubuum_control.task_scheduler SET successful_claims=successful_claims+1,
        promoted_claims=promoted_claims+CASE WHEN selected.promoted THEN 1 ELSE 0 END,
        last_promoted_at=CASE WHEN selected.promoted THEN successful_claims+1 ELSE last_promoted_at END,
        ordinary_position=CASE WHEN selected.promoted THEN ordinary_position ELSE (pos+selected.distance+1) % cardinality(rotation) END WHERE singleton;
    INSERT INTO hubuum_control.task_principal_service VALUES(selected.kind,selected.principal,s.successful_claims+1)
        ON CONFLICT(kind,principal_identity) DO UPDATE SET last_served=EXCLUDED.last_served;
    UPDATE hubuum_control.task_workers SET last_claim_sequence=s.successful_claims+1,last_claim_promoted=selected.promoted,
        task_identity=(SELECT task_identity FROM hubuum_control.task_accounting WHERE task_id=selected.id AND generation=p.generation)
        WHERE worker_identity=worker;
    RETURN selected.id;
END
$function$;

CREATE OR REPLACE FUNCTION valid_task_discovery(metadata jsonb, task_kind text) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE data jsonb := metadata->'data';
DECLARE target jsonb := data->'target';
DECLARE output jsonb := data->'output';
DECLARE allowed text[];
DECLARE field text;
DECLARE scalar text;
BEGIN
    IF metadata IS NULL THEN RETURN true; END IF;
    IF jsonb_typeof(metadata) IS DISTINCT FROM 'object' OR metadata->'version' IS DISTINCT FROM '1'::jsonb
       OR (metadata - ARRAY['version','data']) <> '{}'::jsonb OR jsonb_typeof(data) IS DISTINCT FROM 'object'
       OR data->>'kind' IS DISTINCT FROM task_kind THEN RETURN false; END IF;
    allowed := CASE task_kind
        WHEN 'archive_query' THEN ARRAY['kind','target','output']
        WHEN 'history_expiry' THEN ARRAY['kind','recovery_batch','admission_scope']
        WHEN 'import' THEN ARRAY['kind','dry_run','atomicity','collision_policy','permission_policy','has_failed_items']
        WHEN 'export' THEN ARRAY['kind','scope_kind','target','template_id','missing_data_policy','max_items','max_output_bytes','warning_count','truncated','output']
        WHEN 'backup' THEN ARRAY['kind','include_history','output']
        WHEN 'schema_profiling' THEN ARRAY['kind','class_id','output']
        WHEN 'schema_validation' THEN ARRAY['kind','class_id','schema_revision','work_kind']
        WHEN 'reindex' THEN ARRAY['kind','class_id','computation_revision']
        WHEN 'remote_call' THEN ARRAY['kind','remote_target_id','target']
        ELSE NULL END;
    IF allowed IS NULL OR (data - allowed) <> '{}'::jsonb THEN RETURN false; END IF;
    IF data->>'recovery_batch' IS NOT NULL AND (
        jsonb_typeof(data->'recovery_batch') <> 'string'
        OR data->>'recovery_batch' !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
        OR data->>'recovery_batch' = '00000000-0000-0000-0000-000000000000'
    ) THEN RETURN false; END IF;
    IF data->>'admission_scope' IS NOT NULL THEN
        IF jsonb_typeof(data->'admission_scope') <> 'object'
           OR ((data->'admission_scope') - ARRAY['family','scope']) <> '{}'::jsonb
           OR jsonb_typeof(data #> '{admission_scope,family}') IS DISTINCT FROM 'string'
           OR data #>> '{admission_scope,family}' NOT IN ('collection','class','object','class_relation','object_relation','export_template','remote_target','computed_definitions','class_schema')
           OR jsonb_typeof(data #> '{admission_scope,scope}') IS DISTINCT FROM 'object'
        THEN RETURN false; END IF;
        target := data #> '{admission_scope,scope}';
        IF target->>'kind' = 'deployment' THEN
            IF target - 'kind' <> '{}'::jsonb THEN RETURN false; END IF;
        ELSIF target->>'kind' IN ('collection','class') THEN
            IF target - ARRAY['kind','identity'] <> '{}'::jsonb
               OR jsonb_typeof(target->'identity') IS DISTINCT FROM 'string'
               OR target->>'identity' !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
               OR target->>'identity' = '00000000-0000-0000-0000-000000000000'
               OR (target->>'kind' = 'class' AND data #>> '{admission_scope,family}' = 'collection')
            THEN RETURN false; END IF;
        ELSE RETURN false; END IF;
        target := data->'target';
    END IF;
    FOREACH field IN ARRAY ARRAY['dry_run','has_failed_items','truncated','include_history'] LOOP
        IF data->>field IS NOT NULL AND jsonb_typeof(data->field) <> 'boolean' THEN RETURN false; END IF;
    END LOOP;
    FOREACH field IN ARRAY ARRAY['class_id','remote_target_id','template_id','schema_revision','computation_revision','max_items','max_output_bytes','warning_count'] LOOP
        scalar := data->>field;
        IF scalar IS NOT NULL THEN
            IF jsonb_typeof(data->field) <> 'number' OR scalar !~ '^[0-9]+$' THEN RETURN false; END IF;
            IF scalar::numeric < (CASE WHEN field IN ('warning_count','computation_revision') THEN 0 ELSE 1 END) THEN RETURN false; END IF;
            IF field IN ('class_id','remote_target_id','template_id','warning_count') AND scalar::numeric > 2147483647 THEN RETURN false; END IF;
            IF field IN ('schema_revision','computation_revision') AND scalar::numeric > 9223372036854775807 THEN RETURN false; END IF;
            IF field IN ('max_items','max_output_bytes') AND scalar::numeric > 18446744073709551615 THEN RETURN false; END IF;
        END IF;
    END LOOP;
    IF (data->>'schema_revision' IS NOT NULL OR data->>'computation_revision' IS NOT NULL) AND data->>'class_id' IS NULL THEN RETURN false; END IF;
    IF data->>'atomicity' IS NOT NULL AND data->>'atomicity' NOT IN ('strict','best_effort') THEN RETURN false; END IF;
    IF data->>'collision_policy' IS NOT NULL AND data->>'collision_policy' NOT IN ('abort','overwrite') THEN RETURN false; END IF;
    IF data->>'permission_policy' IS NOT NULL AND data->>'permission_policy' NOT IN ('abort','continue') THEN RETURN false; END IF;
    IF data->>'missing_data_policy' IS NOT NULL AND data->>'missing_data_policy' NOT IN ('strict','null','omit') THEN RETURN false; END IF;
    IF data->>'work_kind' IS NOT NULL AND data->>'work_kind' NOT IN ('impact','revalidation') THEN RETURN false; END IF;
    IF data->>'scope_kind' IS NOT NULL AND data->>'scope_kind' NOT IN ('collections','classes','objects_in_class','class_relations','object_relations','related_objects') THEN RETURN false; END IF;
    IF target IS NOT NULL AND target <> 'null'::jsonb THEN
        IF jsonb_typeof(target) <> 'object' THEN RETURN false; END IF;
        allowed := CASE target->>'type'
            WHEN 'collection' THEN ARRAY['type','collection_id']
            WHEN 'class' THEN ARRAY['type','class_id']
            WHEN 'object' THEN ARRAY['type','class_id','object_id']
            WHEN 'class_relation' THEN ARRAY['type','relation_id']
            WHEN 'object_relation' THEN ARRAY['type','relation_id'] ELSE NULL END;
        IF allowed IS NULL OR target - allowed <> '{}'::jsonb THEN RETURN false; END IF;
        FOREACH field IN ARRAY allowed LOOP
            IF field = 'type' THEN CONTINUE; END IF;
            scalar := target->>field;
            IF target->>'type' = 'object' AND field = 'class_id' AND scalar IS NULL THEN CONTINUE; END IF;
            IF scalar IS NULL OR jsonb_typeof(target->field) <> 'number' OR scalar !~ '^[1-9][0-9]*$' OR scalar::numeric > 2147483647 THEN RETURN false; END IF;
        END LOOP;
        IF task_kind='archive_query' AND target->>'type' IS DISTINCT FROM 'collection' THEN RETURN false; END IF;
        IF task_kind = 'export' AND (
            (data->>'scope_kind' = 'objects_in_class' AND target->>'type' = 'class') OR
            (data->>'scope_kind' = 'related_objects' AND target->>'type' = 'object' AND target->>'class_id' IS NOT NULL)
        ) IS NOT TRUE THEN RETURN false; END IF;
    END IF;
    IF output IS NOT NULL THEN
        IF jsonb_typeof(output) <> 'object' OR output->>'state' IS NULL THEN RETURN false; END IF;
        IF output->>'state' = 'produced' THEN
            IF output - ARRAY['state','expires_at'] <> '{}'::jsonb OR jsonb_typeof(output->'expires_at') IS DISTINCT FROM 'string'
                OR output->>'expires_at' !~ '(Z|[+-][0-9]{2}:[0-9]{2})$' THEN RETURN false; END IF;
            PERFORM (output->>'expires_at')::timestamptz;
        ELSIF output->>'state' NOT IN ('unknown','not_produced') OR output - 'state' <> '{}'::jsonb THEN RETURN false;
        END IF;
    END IF;
    RETURN true;
EXCEPTION WHEN OTHERS THEN RETURN false;
END;
$$;

UPDATE hubuum_control.task_policy SET revision=revision+1,
    policy=jsonb_set(jsonb_set(policy,'{kinds}',policy->'kinds' ||
        (SELECT jsonb_build_array(entry || '{"kind":"archive_query"}'::jsonb)
         FROM jsonb_array_elements(policy->'kinds') entry WHERE entry->>'kind'='export')),
        '{scheduling,weights}',(policy #> '{scheduling,weights}') ||
        (SELECT jsonb_build_array(entry || '{"kind":"archive_query"}'::jsonb)
         FROM jsonb_array_elements(policy #> '{scheduling,weights}') entry WHERE entry->>'kind'='export'))
WHERE singleton;

SELECT public.hubuum_validate_task_policy(policy) FROM hubuum_control.task_policy WHERE singleton;
-- End archive_retrieval

-- Begin archive_task_results
-- Generic task updates refresh updated_at, including changes to the submitting
-- credential. The poll clock belongs to a specific fenced wait.
ALTER TABLE public.tasks ADD COLUMN archive_wait_started_at TIMESTAMP;
UPDATE public.tasks SET archive_wait_started_at=updated_at
    WHERE kind='archive_query' AND status='waiting';
CREATE FUNCTION hubuum_control.clock_archive_task_wait() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $clock$
BEGIN
    IF NEW.status <> 'waiting' THEN
        NEW.archive_wait_started_at := NULL;
    ELSIF TG_OP='INSERT' OR OLD.wait_token IS DISTINCT FROM NEW.wait_token THEN
        NEW.archive_wait_started_at := clock_timestamp() AT TIME ZONE 'UTC';
    END IF;
    RETURN NEW;
END $clock$;
REVOKE ALL ON FUNCTION hubuum_control.clock_archive_task_wait() FROM PUBLIC;
CREATE TRIGGER clock_archive_task_wait BEFORE INSERT OR UPDATE OF kind,status,wait_token
    ON public.tasks FOR EACH ROW WHEN (NEW.kind='archive_query')
    EXECUTE FUNCTION hubuum_control.clock_archive_task_wait();
CREATE INDEX tasks_due_archive_waits ON public.tasks(archive_wait_started_at,id)
    WHERE kind='archive_query' AND status='waiting' AND deleted_at IS NULL; -- hubuum-compat: bounded-transactional-index
ALTER TABLE public.tasks ADD CONSTRAINT archive_wait_original_capture CHECK (
    ((kind='archive_query' AND status='waiting') = (archive_wait_started_at IS NOT NULL))
    AND (kind<>'archive_query' OR task_checkpoint IS NULL OR
    ((logical_identity #>> '{subject,identity,identity}') IS NOT NULL AND task_checkpoint::jsonb =
      jsonb_build_object('format','hubuum.archive_retrieval','version',1,'data',
        jsonb_build_object('capture',logical_identity #>> '{subject,identity,identity}'))))
) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT archive_wait_original_capture;

-- Keep source identity on the physical reservation. It survives expiry of the
-- input pin, task deletion and restore. Existing purge budgets charge the row.
ALTER TABLE public.artifact_task_owners ADD COLUMN archive_resource uuid, ADD COLUMN archive_version uuid,
    ADD COLUMN archive_ready_at timestamptz, ADD COLUMN archive_scope jsonb;
ALTER TABLE public.artifact_task_owners ADD CONSTRAINT archive_result_copy_source
    CHECK ((archive_version IS NULL OR archive_resource IS NOT NULL)
       AND (archive_ready_at IS NULL) = (archive_scope IS NULL)
       AND (archive_ready_at IS NULL OR
           (archive_resource IS NOT NULL AND isfinite(archive_ready_at)
            AND archive_ready_at < output_expires_at AND jsonb_typeof(archive_scope)='object'
            AND octet_length(archive_scope::text) <= 256))) NOT VALID;
ALTER TABLE public.artifact_task_owners VALIDATE CONSTRAINT archive_result_copy_source;
CREATE INDEX archive_result_copies_source ON public.artifact_task_owners(archive_resource,archive_version,artifact_id)
    WHERE archive_resource IS NOT NULL; -- hubuum-compat: bounded-transactional-index
CREATE UNIQUE INDEX archive_result_ready_task ON public.artifact_task_owners(task_identity)
    WHERE archive_ready_at IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- Upgrade any unsettled attempts produced by an earlier worker. Integer task
-- identifiers alone cannot identify a source after logical replacement.
UPDATE public.artifact_task_owners o
    SET archive_resource=(c.material #>> '{selection,resource}')::uuid,
        archive_version=COALESCE(c.material #>> '{authorization,identity,version}',c.material #>> '{selection,point,version}')::uuid
    FROM hubuum_control.task_accounting a, hubuum_control.history_archive_captures c
    WHERE a.task_identity=o.task_identity AND a.kind='archive_query' AND c.id=o.task_identity
        AND (c.material->>'task_id')::integer=o.task_id;
DO $upgrade$
BEGIN
    IF EXISTS (SELECT 1 FROM public.artifact_task_owners o JOIN hubuum_control.task_accounting a USING(task_identity)
               WHERE a.kind='archive_query' AND o.archive_resource IS NULL) THEN
        RAISE EXCEPTION 'Recover or clean up archive result attempts with missing source pins before upgrading' USING ERRCODE='55000';
    END IF;
END $upgrade$;

CREATE FUNCTION hubuum_control.bind_archive_result_copy() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $bind$
BEGIN
    NEW.archive_resource := NULL;
    NEW.archive_version := NULL;
    NEW.archive_ready_at := NULL;
    NEW.archive_scope := NULL;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=NEW.task_identity AND a.kind='archive_query') THEN
        SELECT (c.material #>> '{selection,resource}')::uuid,
               COALESCE(c.material #>> '{authorization,identity,version}',c.material #>> '{selection,point,version}')::uuid
          INTO NEW.archive_resource,NEW.archive_version
          FROM hubuum_control.history_archive_captures c
          JOIN public.tasks t ON t.id=NEW.task_id AND t.kind='archive_query' AND t.lease_token=NEW.lease_token
          WHERE c.id=NEW.task_identity AND (c.material->>'task_id')::integer=NEW.task_id
            AND t.logical_identity #>> '{subject,identity,identity}'=c.id::text
            AND t.logical_identity #>> '{references,/submitted_by,reference,identity}'=c.principal::text
            AND t.logical_identity #>> '{references,/discovery_metadata/data/target/collection_id,reference,identity}'
                =c.material #>> '{selection,resource}'
            AND c.expires_at>clock_timestamp() AND NOT c.retrieval_withdrawn
          FOR SHARE OF c;
        IF NEW.archive_resource IS NULL OR public.hubuum_history_archive_resource_available(NEW.archive_resource) IS NOT TRUE THEN
            RAISE EXCEPTION 'Archive result requires its available original source pin' USING ERRCODE='55000';
        END IF;
    END IF;
    RETURN NEW;
END $bind$;
REVOKE ALL ON FUNCTION hubuum_control.bind_archive_result_copy() FROM PUBLIC;
CREATE TRIGGER bind_archive_result_copy BEFORE INSERT ON public.artifact_task_owners
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.bind_archive_result_copy();

CREATE FUNCTION hubuum_control.guard_archive_result_copy() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $guard$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF ROW(NEW.artifact_id,NEW.task_identity,NEW.task_id,NEW.lease_token,NEW.archive_resource,NEW.archive_version)
           IS DISTINCT FROM ROW(OLD.artifact_id,OLD.task_identity,OLD.task_id,OLD.lease_token,OLD.archive_resource,OLD.archive_version) THEN
            RAISE EXCEPTION 'Artifact task binding and archive source are immutable' USING ERRCODE='55000';
        END IF;
        IF OLD.archive_ready_at IS NOT NULL AND NEW.output_expires_at IS DISTINCT FROM OLD.output_expires_at THEN
            RAISE EXCEPTION 'Published archive result expiry is immutable' USING ERRCODE='55000';
        END IF;
        IF ROW(NEW.archive_ready_at,NEW.archive_scope) IS DISTINCT FROM ROW(OLD.archive_ready_at,OLD.archive_scope) THEN
            IF OLD.archive_ready_at IS NOT NULL OR NEW.archive_ready_at IS NULL OR NOT EXISTS (
                SELECT 1 FROM hubuum_control.history_archive_captures c
                JOIN public.artifact_attempts a ON a.artifact_id=OLD.artifact_id AND a.state='published'
                JOIN public.tasks t ON t.id=OLD.task_id AND t.lease_token=OLD.lease_token
                WHERE c.id=OLD.task_identity AND c.material->'receipt_scope'=NEW.archive_scope
                  AND c.expires_at>clock_timestamp() AND NOT c.retrieval_withdrawn
                  AND public.hubuum_history_archive_resource_available(OLD.archive_resource)
                  AND t.cancel_requested_at IS NULL AND t.lease_expires_at>clock_timestamp()
                  AND (t.execution_deadline_at IS NULL OR t.execution_deadline_at>clock_timestamp())) THEN
                RAISE EXCEPTION 'Archive result requires its live reviewed task and published bytes' USING ERRCODE='55000';
            END IF;
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.archive_resource IS NOT NULL AND
       (NOT EXISTS (SELECT 1 FROM public.artifact_attempts a WHERE a.artifact_id=OLD.artifact_id AND a.state='discarded')
        OR EXISTS (SELECT 1 FROM public.artifact_chunks b WHERE b.artifact_id=OLD.artifact_id)) THEN
        RAISE EXCEPTION 'Archive result still owns physical bytes' USING ERRCODE='55000';
    END IF;
    RETURN OLD;
END $guard$;
REVOKE ALL ON FUNCTION hubuum_control.guard_archive_result_copy() FROM PUBLIC;
CREATE TRIGGER guard_archive_result_copy BEFORE UPDATE OF archive_resource,archive_version,artifact_id,task_identity,task_id,lease_token,archive_ready_at,archive_scope,output_expires_at OR DELETE
    ON public.artifact_task_owners FOR EACH ROW EXECUTE FUNCTION hubuum_control.guard_archive_result_copy();
-- End archive_task_results

-- Begin archive_handoff_membership
CREATE INDEX history_archive_handoff_membership
    ON hubuum_control.history_archive_reconciled_handoffs
    (((record #>> '{manifest,identity,resource}')::uuid), ((record #>> '{manifest,identity,version}')::uuid),
     ((record->>'generation')::bigint) DESC, publication_id DESC); -- hubuum-compat: bounded-transactional-index

-- A restored queue row may predate its first claim. Its real next claim can
-- recover the settled assignment without creating another artifact attempt.
CREATE INDEX history_archive_handoff_task ON hubuum_control.history_archive_reconciled_handoffs
    ((record #>> '{manifest,movement,run}')) WHERE record #>> '{manifest,movement,run}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION public.hubuum_history_warm_claim_deadline(task_number integer, worker_lease uuid)
RETURNS timestamptz LANGUAGE sql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT min(least(coalesce((h.record #>> '{manifest,movement,task_deadline}')::timestamptz,
                              (h.record #>> '{manifest,captured_at}')::timestamptz),
                     (h.record #>> '{manifest,execution,deadline}')::timestamptz,
                     (h.record #>> '{manifest,available_until}')::timestamptz))
    FROM public.tasks t JOIN hubuum_control.history_archive_reconciled_handoffs h
        ON h.record #>> '{manifest,movement,run}'=t.logical_identity #>> '{subject,identity,identity}'
       AND h.record #>> '{manifest,movement,task}'=t.id::text
       AND h.record #> '{manifest,movement,assignment}'=t.request_payload
    WHERE t.id=task_number AND t.kind='history_expiry' AND t.status='validating'
      AND t.lease_token=worker_lease AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
      AND t.cancel_requested_at IS NULL AND h.record #>> '{manifest,execution,deadline}' IS NOT NULL;
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_claim_deadline(integer,uuid) FROM PUBLIC;

-- Record physical removal without retaining a collection name or payload.
CREATE TABLE hubuum_control.history_archive_source_retirements (
    publication_id UUID PRIMARY KEY REFERENCES hubuum_control.history_archive_reconciled_handoffs,
    resource_uuid UUID NOT NULL,
    version_uuid UUID NOT NULL,
    removal_xid XID8 NOT NULL,
    policy JSONB NOT NULL,
    retired_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(publication_id, removal_xid)
);
REVOKE ALL ON hubuum_control.history_archive_source_retirements FROM PUBLIC;
-- Built on the new, empty receipt table before the trigger can insert rows.
CREATE INDEX history_archive_latest_source_retirement
    ON hubuum_control.history_archive_source_retirements(resource_uuid, version_uuid, retired_at DESC, publication_id DESC); -- hubuum-compat: bounded-transactional-index

-- Erase original authorization and mutation attribution together.
CREATE TABLE hubuum_control.history_archive_retired_sources (
    archive_dataset UUID NOT NULL,
    resource_uuid UUID NOT NULL,
    version_uuid UUID NOT NULL,
    publication_id UUID NOT NULL UNIQUE,
    history_id BIGINT NOT NULL,
    op VARCHAR NOT NULL,
    actor_kind TEXT,
    actor_id INTEGER,
    initiator_user_id INTEGER,
    task_id INTEGER,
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
DECLARE manifest JSONB; history_fence JSONB; policy JSONB; reference JSONB; assignment JSONB;
    original_cutoff TIMESTAMPTZ;
BEGIN
    IF TG_OP='UPDATE' THEN RAISE EXCEPTION 'Retired archive source is immutable'; END IF;
    SELECT h.record->'manifest' INTO STRICT manifest
      FROM hubuum_control.history_archive_reconciled_handoffs h WHERE h.publication_id=NEW.publication_id;
    history_fence := manifest #> '{execution,history}';
    -- Pin the same lock order used by lifecycle policy, hold and expiry commits.
    PERFORM 1 FROM hubuum_control.deletion_authority WHERE id=1
        AND material->>'revision'=history_fence->>'deletion_revision' FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive removal deletion authority changed'; END IF;
    SELECT archive_dataset INTO NEW.archive_dataset FROM hubuum_control.application_control WHERE id=1
        AND incarnation=(history_fence->>'incarnation')::uuid FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive removal application incarnation changed'; END IF;
    reference := NEW.material->'policy';
    assignment := manifest #> '{movement,assignment}';
    IF assignment IS NOT NULL THEN
        original_cutoff := (assignment->>'recheck_at')::timestamptz;
        IF assignment #> '{sample,policy}' IS DISTINCT FROM reference
            OR assignment->'fence' IS DISTINCT FROM history_fence
            OR assignment->'location' IS DISTINCT FROM manifest->'location'
            OR assignment #> '{sample,target}' IS DISTINCT FROM manifest->'identity'
            OR ((NEW.material->>'selected_at')::timestamptz >= (assignment->>'selected_at')::timestamptz) IS NOT TRUE
            OR (original_cutoff IS NOT NULL AND
                ((NEW.material->>'recheck_at')::timestamptz <= original_cutoff) IS NOT TRUE) THEN
            RAISE EXCEPTION 'Archive removal differs from the original movement assignment';
        END IF;
    END IF;
    SELECT (c.material #> '{authority,policies}')->((reference->>'revision')::integer - 1)
        INTO policy FROM hubuum_control.history_lifecycle_control c WHERE id=1
        AND authority_revision=(history_fence->>'authority_revision')::bigint FOR SHARE;
    IF NOT FOUND OR policy IS NULL OR policy->>'revision' IS DISTINCT FROM reference->>'revision'
        OR policy #>> '{proposal,family}' IS DISTINCT FROM 'collection'
        OR reference #>> '{key,family}' IS DISTINCT FROM 'collection'
        OR policy #> '{proposal,scope}' IS DISTINCT FROM reference #> '{key,scope}'
        OR (reference #> '{key,scope}' IN (jsonb_build_object('kind','deployment'),
            jsonb_build_object('kind','collection','identity',NEW.resource_uuid))) IS NOT TRUE
        OR policy #>> '{proposal,warm_archive,kind}' IS DISTINCT FROM 'archive'
        OR policy #>> '{proposal,warm_archive,destination}' IS DISTINCT FROM manifest #>> '{location,destination}'
        OR public.hubuum_history_archive_resource_available(NEW.resource_uuid) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive removal lifecycle authority changed';
    END IF;
    PERFORM 1 FROM hubuum_control.history_archive_catalogs WHERE resource=NEW.resource_uuid
        AND generation=(NEW.material->>'catalog_generation')::bigint FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Archive removal catalog changed'; END IF;
    -- Read attribution from the native row. The confirmation trigger compares it
    -- with the row actually removed, including legacy NULLs.
    SELECT h.op, h.actor_kind, h.actor_id, h.initiator_user_id, h.task_id
      INTO STRICT NEW.op, NEW.actor_kind, NEW.actor_id, NEW.initiator_user_id, NEW.task_id
      FROM public.collections_history h WHERE h.history_id=NEW.history_id;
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
    IF (staged.op, staged.actor_kind, staged.actor_id, staged.initiator_user_id, staged.task_id)
        IS DISTINCT FROM (OLD.op, OLD.actor_kind, OLD.actor_id, OLD.initiator_user_id, OLD.task_id) THEN
        RAISE EXCEPTION 'History mutation attribution changed before archive removal';
    END IF;
    IF (clock_timestamp() >= (staged.material->>'selected_at')::timestamptz) IS NOT TRUE
        OR clock_timestamp() >= (staged.material->>'recheck_at')::timestamptz
        OR public.hubuum_history_expiry_dependency('collection',OLD.logical_identity) IS NOT FALSE THEN
        RAISE EXCEPTION 'Archive removal requires a new retention or dependency review';
    END IF;
    INSERT INTO hubuum_control.history_archive_source_retirements(publication_id,resource_uuid,version_uuid,removal_xid,policy)
        SELECT h.publication_id, staged.resource_uuid, staged.version_uuid, staged.removal_xid, staged.material->'policy' FROM hubuum_control.history_archive_reconciled_handoffs h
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
) RETURNS TABLE(source jsonb, handoff jsonb, retired_dataset uuid, active_dataset uuid)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE
        OR public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN; END IF;
    RETURN QUERY
    SELECT s.material, jsonb_build_object(
        'original_image', h.record #>> '{manifest,execution,history,incarnation}',
        'publication', h.publication_id, 'identity', h.record #> '{manifest,identity}',
        'valid_from', h.record #> '{manifest,valid_from}', 'valid_to', h.record #> '{manifest,valid_to}',
        'generation', h.record->'generation', 'authorization_digest', h.record #> '{manifest,authorization_digest}',
        'location', jsonb_build_object('identity',h.record #> '{manifest,location}','manifest_digest',h.record->'verified_digest')
    ), s.archive_dataset, a.archive_dataset
    FROM hubuum_control.history_archive_retired_sources s
    JOIN hubuum_control.application_control a ON a.id=1 AND a.incarnation=image AND a.archive_dataset=s.archive_dataset
    JOIN hubuum_control.history_archive_source_retirements t USING(publication_id,removal_xid)
    JOIN hubuum_control.history_archive_reconciled_handoffs h USING(publication_id)
    JOIN public.collections c ON c.id=(s.material #>> '{primary,authorization,collection}')::integer
        AND c.logical_identity #>> '{subject,identity,identity}'=subject::text
    WHERE s.resource_uuid=subject AND s.version_uuid=version
      AND s.material->>'image'=h.record #>> '{manifest,execution,history,incarnation}'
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

-- Traversal positions are disposable hints. Membership is rechecked at task
-- admission. An allocation ID never establishes that all older rows committed.
CREATE TABLE hubuum_control.history_warm_scan (
    destination UUID PRIMARY KEY, image UUID NOT NULL,
    after_id BIGINT NOT NULL CHECK (after_id >= 0),
    through_id BIGINT NOT NULL CHECK (after_id <= through_id)
);
REVOKE ALL ON hubuum_control.history_warm_scan FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_warm_scan_page(
    dest uuid, page_size integer, registration uuid, ownership uuid, image_id uuid, revision bigint
) RETURNS SETOF bigint
LANGUAGE plpgsql VOLATILE STRICT ROWS 4 SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE cursor_row hubuum_control.history_warm_scan; positions bigint[];
BEGIN
    IF page_size NOT BETWEEN 1 AND 4 THEN RAISE EXCEPTION 'Invalid warm archive page size'; END IF;
    IF public.hubuum_application_execution_allowed(registration,ownership,image_id,revision) IS NOT TRUE
        OR public.hubuum_history_read_authority(registration,ownership,FALSE) IS DISTINCT FROM 1 THEN
        RAISE EXCEPTION 'Warm archive discovery requires a current online runtime' USING ERRCODE='55000';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM hubuum_control.history_lifecycle_control c,
        LATERAL jsonb_array_elements(c.material #> '{authority,policies}') p
        WHERE p #>> '{proposal,warm_archive,destination}'=dest::text) THEN RETURN; END IF;

    -- Serialize replicas sharing this destination. Reset the traversal after
    -- image replacement even when the new history has lower allocated IDs.
    INSERT INTO hubuum_control.history_warm_scan AS s VALUES(dest,image_id,0,0)
        ON CONFLICT(destination) DO UPDATE SET image=EXCLUDED.image,
            after_id=CASE WHEN s.image=EXCLUDED.image THEN s.after_id ELSE 0 END,
            through_id=CASE WHEN s.image=EXCLUDED.image THEN s.through_id ELSE 0 END
        RETURNING * INTO cursor_row;
    IF cursor_row.through_id=0 THEN
        SELECT coalesce(max(h.history_id),0) INTO cursor_row.through_id FROM public.collections_history h;
    END IF;
    SELECT array_agg(page.history_id ORDER BY page.history_id) INTO positions
        FROM (SELECT h.history_id FROM public.collections_history h
              WHERE h.history_id>cursor_row.after_id AND h.history_id<=cursor_row.through_id
              ORDER BY h.history_id LIMIT page_size) page;
    IF positions IS NULL OR cardinality(positions)<page_size OR positions[cardinality(positions)]=cursor_row.through_id THEN
        DELETE FROM hubuum_control.history_warm_scan WHERE destination=dest;
    ELSE
        UPDATE hubuum_control.history_warm_scan SET after_id=positions[cardinality(positions)], through_id=cursor_row.through_id
            WHERE destination=dest;
    END IF;
    RETURN QUERY SELECT unnest(positions);
END
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_scan_page(uuid,integer,uuid,uuid,uuid,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_history_archive_capture_save(replacement jsonb, expected_work bigint,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE target uuid := (replacement->>'id')::uuid; encoded integer := octet_length(replacement::text)+64;
    counter hubuum_control.history_archive_capture_capacity%ROWTYPE; expired record; original jsonb; deadline timestamptz;
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE
        OR (replacement #>> '{fence,incarnation}')::uuid IS DISTINCT FROM image
        OR (replacement #>> '{fence,revision}')::bigint IS DISTINCT FROM revision
        OR (replacement->>'runtime')::uuid IS DISTINCT FROM registration THEN RETURN FALSE; END IF;
    IF replacement ? 'read_budget_root' THEN
        deadline := COALESCE((replacement #>> '{execution,deadline}')::timestamptz,'infinity'::timestamptz);
        IF expected_work IS NOT NULL THEN
            SELECT c.material INTO original FROM hubuum_control.history_archive_captures c
                WHERE c.id=target AND c.principal=(replacement->>'principal')::uuid
                  AND NOT c.retrieval_withdrawn AND c.expires_at>clock_timestamp()
                  AND c.material-'reserved_read_bytes'=replacement-'reserved_read_bytes'
                  AND (c.material->>'reserved_read_bytes')::bigint=expected_work FOR UPDATE;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'Archive shared read budget unavailable' USING ERRCODE='55000';
            END IF;
            PERFORM hubuum_control.archive_read_budget(original,
                (replacement->>'reserved_read_bytes')::bigint-expected_work,deadline);
            UPDATE hubuum_control.history_archive_captures SET material=replacement WHERE id=target;
            RETURN TRUE;
        END IF;
        IF (replacement->>'reserved_read_bytes')::bigint IS DISTINCT FROM 0 THEN
            RAISE EXCEPTION 'Archive shared read budget unavailable' USING ERRCODE='55000';
        END IF;
    END IF;
    IF expected_work IS NOT NULL THEN
        UPDATE hubuum_control.history_archive_captures SET material=replacement
            WHERE id=target AND principal=(replacement->>'principal')::uuid AND expires_at>clock_timestamp()
            AND material-'reserved_read_bytes'=replacement-'reserved_read_bytes'
            AND (material->>'reserved_read_bytes')::bigint=expected_work
            AND (replacement->>'reserved_read_bytes')::bigint>=expected_work;
        RETURN FOUND;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('hubuum-history-archive:'||(replacement #>> '{selection,resource}'),0));
    IF COALESCE((SELECT generation FROM hubuum_control.history_archive_catalogs WHERE resource=(replacement #>> '{selection,resource}')::uuid),0)
        <>(replacement->>'generation')::bigint THEN RETURN FALSE; END IF;
    SELECT * INTO STRICT counter FROM hubuum_control.history_archive_capture_capacity WHERE id=1 FOR UPDATE;
    -- Expired subscriptions release retrieval capacity under their capture
    -- locks. Lock a new member's root before cleanup can take that capacity,
    -- in the same order as attachment and withdrawal. Recheck after cleanup.
    IF replacement ? 'read_budget_root' AND replacement->>'read_budget_root' <> target::text THEN
        PERFORM hubuum_control.archive_read_budget(replacement,0,deadline);
    END IF;
    -- Select the batch once. Rescanning a locking subquery during DELETE can
    -- select more expired captures as earlier rows disappear. Both cleanup
    -- paths skip locked rows so tied expiries cannot invert member/root order.
    FOR expired IN
        WITH batch AS MATERIALIZED (
            SELECT id FROM hubuum_control.history_archive_captures
            WHERE expires_at <= clock_timestamp() AND NOT publication_claimed
            ORDER BY expires_at, id LIMIT 16 FOR UPDATE SKIP LOCKED
        )
        DELETE FROM hubuum_control.history_archive_captures c USING batch
        WHERE c.id=batch.id RETURNING c.bytes
    LOOP
        counter.captures := counter.captures-1; counter.bytes := counter.bytes-expired.bytes;
    END LOOP;
    IF encoded>5242880 OR counter.captures>=1024 OR counter.bytes+encoded>1073741824 THEN
        UPDATE hubuum_control.history_archive_capture_capacity SET captures=counter.captures,bytes=counter.bytes WHERE id=1;
        RETURN FALSE;
    END IF;
    IF replacement ? 'read_budget_root' THEN
        PERFORM hubuum_control.archive_read_budget(replacement,0,deadline);
    END IF;
    INSERT INTO hubuum_control.history_archive_captures(id,principal,expires_at,material,bytes)
        VALUES(target,(replacement->>'principal')::uuid,(replacement->>'available_until')::timestamptz,replacement,encoded);
    UPDATE hubuum_control.history_archive_capture_capacity SET captures=counter.captures+1,bytes=counter.bytes+encoded WHERE id=1;
    RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_capture_save(jsonb,bigint,uuid,uuid,uuid,bigint) FROM PUBLIC;

-- A movement capture remembers its original task lease for live writes. The
-- commitment is local to one capture and stays out of manifests and audit data.
ALTER TABLE hubuum_control.history_archive_captures ADD COLUMN movement_lease_digest BYTEA;

-- A crashed worker can outlive its queue row. The protected capture pin owns
-- the version until live settlement or independently verified recovery.
CREATE UNIQUE INDEX history_archive_pinned_movement_version ON hubuum_control.history_archive_captures
    ((material #> '{movement,assignment,sample,target}'))
    WHERE publication_claimed AND movement_lease_digest IS NOT NULL; -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION hubuum_control.check_archive_task_version()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE original JSONB;
BEGIN
    SELECT c.material->'movement' INTO original FROM hubuum_control.history_archive_captures c
        WHERE c.publication_claimed AND c.movement_lease_digest IS NOT NULL
          AND c.material #> '{movement,assignment,sample,target}'=NEW.request_payload #> '{sample,target}';
    IF FOUND AND (NEW.id IS DISTINCT FROM (original->>'task')::integer
        OR NEW.logical_identity #>> '{subject,identity,identity}' IS DISTINCT FROM original->>'run'
        OR NEW.request_payload IS DISTINCT FROM original->'assignment') THEN
        RAISE EXCEPTION 'hubuum_archive_movement_pending' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.check_archive_task_version() FROM PUBLIC;
CREATE TRIGGER check_archive_task_version BEFORE INSERT OR UPDATE OF status,kind,request_payload ON public.tasks
    FOR EACH ROW WHEN (NEW.kind='history_expiry' AND NEW.status IN ('queued','validating','running','waiting')
        AND NEW.request_payload->>'action'='archive_selected_warm_history')
    EXECUTE FUNCTION hubuum_control.check_archive_task_version();

CREATE FUNCTION hubuum_control.archive_movement_lease_current(source UUID, movement JSONB, commitment BYTEA)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog AS $function$
DECLARE token UUID; original_id INTEGER := (movement->>'task')::INTEGER;
BEGIN
    IF octet_length(commitment) IS DISTINCT FROM 32 THEN RETURN FALSE; END IF;
    -- Productive entry already holds application/history authority. Never wait
    -- behind a task-control transaction which may need those locks itself.
    SELECT t.lease_token INTO token FROM public.tasks t
        JOIN hubuum_control.task_execution_claims q ON q.task_id=t.id AND q.lease_token=t.lease_token
        WHERE t.id=original_id AND q.incarnation=(movement #>> '{assignment,fence,incarnation}')::uuid
        AND q.revision=(movement #>> '{assignment,fence,deletion_revision}')::bigint
        AND t.kind='history_expiry' AND t.status IN ('validating','running')
        AND (NOT movement ? 'task_deadline' OR t.execution_deadline_at AT TIME ZONE 'UTC'=(movement->>'task_deadline')::timestamptz)
        AND t.cancel_requested_at IS NULL AND t.lease_token IS NOT NULL
        AND t.lease_expires_at > clock_timestamp() AT TIME ZONE 'UTC'
        AND t.execution_deadline_at > clock_timestamp() AT TIME ZONE 'UTC'
        AND t.logical_identity #>> '{subject,identity,identity}'=movement->>'run'
        AND t.request_payload=movement->'assignment'
        AND t.request_payload->>'action'='archive_selected_warm_history'
        AND t.request_payload->'version'='3'::jsonb
        FOR SHARE OF t NOWAIT;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    RETURN sha256(uuid_send(source) || uuid_send(token))=commitment;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.archive_movement_lease_current(UUID,JSONB,BYTEA) FROM PUBLIC;

-- Replayed checkpoints and handoffs can succeed without a row update. Check
-- the original lease on productive entry as well as on the actual writes.
CREATE OR REPLACE FUNCTION public.hubuum_history_producer_execution(parent UUID, identity UUID, ownership UUID)
RETURNS BOOLEAN LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE claimed BOOLEAN; source UUID; movement JSONB; commitment BYTEA;
BEGIN
    SELECT c.publication_claimed INTO claimed FROM hubuum_control.history_publication_producers c
        WHERE c.publication_id=parent AND c.id=identity AND c.ownership_token=ownership
            AND NOT c.retired FOR SHARE NOWAIT;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    IF NOT claimed THEN RETURN TRUE; END IF;
    SELECT h.id, CASE WHEN h.movement_lease_digest IS NOT NULL THEN h.material->'movement' END,
            h.movement_lease_digest INTO source,movement,commitment
        FROM hubuum_control.history_archive_publication_claims a
        JOIN hubuum_control.history_archive_captures h ON h.id=a.capture_id
        WHERE a.publication_id=parent AND a.producer_id=identity;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    IF commitment IS NULL THEN RETURN TRUE; END IF;
    RETURN hubuum_control.archive_movement_lease_current(source,movement,commitment);
EXCEPTION WHEN lock_not_available THEN RETURN FALSE;
END
$function$;

CREATE FUNCTION hubuum_control.pin_archive_movement_lease()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
DECLARE movement JSONB := NEW.material->'movement'; selection JSONB := NEW.material->'selection';
BEGIN
    NEW.movement_lease_digest := decode(current_setting('hubuum.archive_movement_lease',true),'hex');
    IF hubuum_control.archive_movement_lease_current(NEW.id,movement,NEW.movement_lease_digest) IS NOT TRUE
        OR movement->>'task_deadline' IS NULL OR NEW.expires_at>(movement->>'task_deadline')::timestamptz
        OR selection #>> '{point,kind}' IS DISTINCT FROM 'exact'
        OR selection->'resource' IS DISTINCT FROM movement #> '{assignment,sample,target,resource}'
        OR selection #> '{point,version}' IS DISTINCT FROM movement #> '{assignment,sample,target,version}'
        OR NEW.material #> '{execution,history}' IS DISTINCT FROM movement #> '{assignment,fence}' THEN
        RAISE EXCEPTION 'Archive capture requires its original active task assignment' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.pin_archive_movement_lease() FROM PUBLIC;
CREATE TRIGGER pin_archive_movement_lease BEFORE INSERT ON hubuum_control.history_archive_captures
    FOR EACH ROW WHEN (NEW.material ? 'movement') EXECUTE FUNCTION hubuum_control.pin_archive_movement_lease();

CREATE FUNCTION hubuum_control.require_live_archive_movement(source UUID, manifest JSONB)
RETURNS VOID LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
DECLARE movement JSONB; commitment BYTEA;
BEGIN
    SELECT c.material->'movement',c.movement_lease_digest INTO STRICT movement,commitment
        FROM hubuum_control.history_archive_captures c WHERE c.id=source;
    IF movement IS DISTINCT FROM manifest->'movement' THEN
        RAISE EXCEPTION 'Archive claim differs from its captured movement' USING ERRCODE='55000';
    END IF;
    IF movement IS NOT NULL AND (
        movement #> '{assignment,location}' IS DISTINCT FROM manifest->'location'
        OR movement #> '{assignment,sample,target}' IS DISTINCT FROM manifest->'identity'
        OR hubuum_control.archive_movement_lease_current(source,movement,commitment) IS NOT TRUE) THEN
        RAISE EXCEPTION 'Archive publication lost its original task assignment' USING ERRCODE='55000';
    END IF;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.require_live_archive_movement(UUID,JSONB) FROM PUBLIC;

CREATE FUNCTION hubuum_control.fence_archive_movement_claim()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
BEGIN
    PERFORM hubuum_control.require_live_archive_movement(NEW.capture_id,convert_from(NEW.material,'UTF8')::jsonb);
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.fence_archive_movement_claim() FROM PUBLIC;
CREATE TRIGGER fence_archive_movement_claim BEFORE INSERT OR UPDATE OF material,verified_manifest_digest,catalog_generation
    ON hubuum_control.history_archive_publication_claims FOR EACH ROW
    EXECUTE FUNCTION hubuum_control.fence_archive_movement_claim();

CREATE FUNCTION hubuum_control.fence_live_archive_movement_receipt()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
BEGIN
    PERFORM hubuum_control.require_live_archive_movement((NEW.record #>> '{manifest,capture}')::uuid,NEW.record->'manifest');
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.fence_live_archive_movement_receipt() FROM PUBLIC;
-- Offline settlement separately requires proven producer quiescence. Its
-- original live task may already have expired or been purged.
CREATE TRIGGER fence_live_archive_movement_receipt BEFORE INSERT ON hubuum_control.history_archive_reconciled_handoffs
    FOR EACH ROW WHEN (NEW.live_receipt IS NOT NULL) EXECUTE FUNCTION hubuum_control.fence_live_archive_movement_receipt();

-- A version awaiting retirement must not occupy the hot-expiry slot for its
-- complete policy scope. Competing movement runs can own a version only once.
CREATE UNIQUE INDEX tasks_warm_archive_version_active ON public.tasks
    ((request_payload #> '{sample,target}'))
    WHERE kind='history_expiry' AND request_payload->>'action'='archive_selected_warm_history'
        AND status IN ('queued','validating','running','waiting'); -- hubuum-compat: bounded-transactional-index

CREATE OR REPLACE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 9
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query'] THEN
        RAISE EXCEPTION 'Invalid worker registration';
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    lock_wait := (extract(epoch FROM clock_timestamp()-started)*1000000)::BIGINT;
    SELECT * INTO STRICT p FROM hubuum_control.task_policy WHERE singleton;
    SELECT * INTO STRICT s FROM hubuum_control.task_scheduler WHERE singleton;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_workers w JOIN hubuum_control.task_accounting a
        ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.worker_identity=worker) THEN RETURN NULL; END IF;
    DELETE FROM hubuum_control.task_workers w WHERE (expires_at <= clock_timestamp() OR generation <> p.generation)
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation);
    INSERT INTO hubuum_control.task_workers(worker_identity,kinds,expires_at,generation,last_lock_wait_us)
        VALUES(worker,supported,clock_timestamp()+lease_ms*interval '1 millisecond',p.generation,
            lock_wait)
        ON CONFLICT(worker_identity) DO UPDATE SET kinds=EXCLUDED.kinds,expires_at=EXCLUDED.expires_at,generation=EXCLUDED.generation,
            task_identity=NULL,lease_token=NULL,last_lock_wait_us=EXCLUDED.last_lock_wait_us;
    -- Register idle workers before returning so reserved capacity still reflects
    -- the live worker population. Read one supported head in tasks_scheduler_queue
    -- order. Unordered EXISTS can scan the heap past an arbitrarily long
    -- prefix of terminal tasks or unsupported kinds.
    IF (SELECT t.id FROM public.tasks t WHERE t.status='queued' AND t.kind=ANY(supported)
        ORDER BY t.kind, coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            '00000000-0000-0000-0000-000000000000'::UUID), t.created_at, t.id LIMIT 1) IS NULL THEN
        RETURN NULL;
    END IF;
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation','history_expiry'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation','history_expiry'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query']) WITH ORDINALITY AS kinds(kind,ordinal)
        JOIN jsonb_array_elements(settings->'weights') w ON w->>'kind'=kind
        CROSS JOIN LATERAL generate_series(1,(w->>'weight')::INTEGER) weight_slot;
    pos := s.ordinary_position % cardinality(rotation);
    promote := s.successful_claims+1-s.last_promoted_at >= (settings->>'promotion_interval')::BIGINT;
    overdue_before := (clock_timestamp() AT TIME ZONE 'UTC')-(settings->>'overdue_seconds')::INTEGER*interval '1 second';
    IF promote THEN
        -- The existing status/created_at index proves absence cheaply. A due
        -- promotion must not force every ordinary poll to inspect all heads
        -- while the queue is still young. Eligibility is checked below.
        SELECT coalesce(min(created_at)<=overdue_before,FALSE) INTO promote
            FROM public.tasks WHERE status='queued';
    END IF;
    WITH occupied AS MATERIALIZED (
        SELECT * FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL
    ), totals AS (SELECT count(*) FILTER (WHERE internal) AS internal,
        count(*) FILTER (WHERE NOT internal) AS ordinary FROM occupied),
    principals AS (SELECT principal_identity,count(*) AS used FROM occupied WHERE NOT internal GROUP BY principal_identity),
    kinds AS (SELECT kind,count(*) AS used FROM occupied GROUP BY kind),
    collections AS (SELECT identity FROM occupied CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE NOT internal GROUP BY identity HAVING count(*) >= (p.policy #>> '{collection,executing}')::BIGINT),
    distances AS (SELECT kind,min((ordinal-1-pos+cardinality(rotation)) % cardinality(rotation)) AS distance
        FROM unnest(rotation) WITH ORDINALITY AS kinds(kind,ordinal) GROUP BY kind),
    groups AS NOT MATERIALIZED (
        SELECT service.*,d.distance,
            CASE WHEN promote THEN 0 ELSE d.distance END AS lane_distance,
            CASE WHEN promote THEN 0 ELSE service.last_served END AS lane_served
        FROM hubuum_control.task_principal_service service
        JOIN distances d USING(kind) CROSS JOIN totals
        LEFT JOIN principals ON principals.principal_identity=service.principal_identity
        LEFT JOIN kinds ON kinds.kind=service.kind
        JOIN jsonb_array_elements(p.policy->'kinds') limits ON limits->>'kind'=service.kind
        WHERE service.kind=ANY(supported)
        AND coalesce(kinds.used,0) < (limits #>> '{capacity,executing}')::BIGINT
        AND ((service.kind IN ('reindex','schema_validation','history_expiry') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation','history_expiry') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND hubuum_control.task_row_admission_allowed(t)
                -- A kind advertisement never authorizes reinterpreting a future
                -- payload or checkpoint. Rust validates its complete binding
                -- before this claim transaction can commit.
                AND (t.kind<>'history_expiry' OR (
                    ((t.request_payload->'version'='1'::JSONB
                        AND t.request_payload->>'action'='expire_configured_hot_history'
                        AND NOT t.request_payload ? 'recovery')
                     OR (t.request_payload->'version'='2'::JSONB
                        AND t.request_payload->>'action'='resume_retained_batch'
                        AND jsonb_typeof(t.request_payload->'recovery')='object'))
                    AND (t.task_checkpoint IS NULL OR (
                        t.task_checkpoint::JSONB->>'format'='hubuum.history_expiry'
                        AND t.task_checkpoint::JSONB->'version'='1'::JSONB)))
                    OR (t.kind='history_expiry'
                        AND nullif(current_setting('hubuum.history_warm_archive_destination', TRUE),'')=(t.request_payload #>> '{sample,destination}')
                        AND t.request_payload->'version'='3'::JSONB
                        AND t.request_payload->>'action'='archive_selected_warm_history'
                        AND (t.task_checkpoint IS NULL OR (
                            t.task_checkpoint::JSONB->>'format'='hubuum.history_archive_published'
                            AND t.task_checkpoint::JSONB->'version'='1'::JSONB))))
                AND coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
                    '00000000-0000-0000-0000-000000000000'::UUID)=g.principal_identity
                -- Keep eligibility as a per-row lookup so LIMIT can stop the
                -- ordered queue index. A join can sort the entire backlog first.
                AND (SELECT a.identity_resolved AND a.lease_token IS NULL
                    AND a.cumulative_input_bytes::NUMERIC+a.resident_input_bytes <= (p.policy->>'cumulative_input_bytes_per_task')::BIGINT
                    AND (a.internal OR NOT EXISTS (SELECT 1 FROM collections c WHERE c.identity=ANY(a.collection_identities)))
                    FROM hubuum_control.task_accounting a WHERE a.task_id=t.id AND a.generation=p.generation)
            ORDER BY t.created_at,t.id FOR UPDATE OF t SKIP LOCKED LIMIT 1
        ) candidate
    CROSS JOIN LATERAL (SELECT promote AND candidate.created_at <= overdue_before AS promoted) promotion
    -- Preserve the sorted group prefix so ordinary claims can stop after the
    -- first eligible service-history tie. Promotion compares every queue head
    -- by age instead: both prefix keys are zero on those turns.
    ORDER BY g.lane_distance,g.lane_served,promotion.promoted DESC,
        CASE WHEN promotion.promoted THEN candidate.created_at END,CASE WHEN promotion.promoted THEN candidate.id END,
        g.distance,g.last_served,candidate.created_at,candidate.id LIMIT 1;
    IF NOT FOUND THEN RETURN NULL; END IF;
    UPDATE hubuum_control.task_scheduler SET successful_claims=successful_claims+1,
        promoted_claims=promoted_claims+CASE WHEN selected.promoted THEN 1 ELSE 0 END,
        last_promoted_at=CASE WHEN selected.promoted THEN successful_claims+1 ELSE last_promoted_at END,
        ordinary_position=CASE WHEN selected.promoted THEN ordinary_position ELSE (pos+selected.distance+1) % cardinality(rotation) END WHERE singleton;
    INSERT INTO hubuum_control.task_principal_service VALUES(selected.kind,selected.principal,s.successful_claims+1)
        ON CONFLICT(kind,principal_identity) DO UPDATE SET last_served=EXCLUDED.last_served;
    UPDATE hubuum_control.task_workers SET last_claim_sequence=s.successful_claims+1,last_claim_promoted=selected.promoted,
        task_identity=(SELECT task_identity FROM hubuum_control.task_accounting WHERE task_id=selected.id AND generation=p.generation)
        WHERE worker_identity=worker;
    RETURN selected.id;
END
$function$;
-- End archive_handoff_membership

-- Begin archive_source_retirement
-- Existing owners predate this upgrade. Existing handoffs predate every
-- stamped admission, so only unstamped owners can still predate their cutover.
ALTER TABLE hubuum_control.history_publication_owners ADD COLUMN admitted_revision bigint;
ALTER TABLE hubuum_control.history_archive_reconciled_handoffs ADD COLUMN reader_cutoff bigint;

CREATE FUNCTION hubuum_control.stamp_history_reader_admission()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
BEGIN
    -- Ordinary admission has already incremented and locked this counter.
    SELECT admission_revision INTO STRICT NEW.admitted_revision
        FROM hubuum_control.history_publication_control WHERE id=1 FOR SHARE;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.stamp_history_reader_admission() FROM PUBLIC;
CREATE TRIGGER stamp_history_reader_admission BEFORE INSERT ON hubuum_control.history_publication_owners
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.stamp_history_reader_admission();

CREATE FUNCTION hubuum_control.stamp_archive_reader_cutoff()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
BEGIN
    -- A producer already owns its handoff locks. Retry on concurrent admission
    -- instead of waiting in reverse order. Mutating the counter also prevents a
    -- repeatable-read snapshot from entering later with a pre-handoff catalog.
    PERFORM 1 FROM hubuum_control.history_publication_control WHERE id=1 FOR UPDATE NOWAIT;
    UPDATE hubuum_control.history_publication_control SET admission_revision=admission_revision+1
        WHERE id=1 RETURNING admission_revision INTO STRICT NEW.reader_cutoff;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.stamp_archive_reader_cutoff() FROM PUBLIC;
CREATE TRIGGER stamp_archive_reader_cutoff BEFORE INSERT ON hubuum_control.history_archive_reconciled_handoffs
    FOR EACH ROW WHEN (NEW.record #>> '{manifest,movement}' IS NOT NULL)
    EXECUTE FUNCTION hubuum_control.stamp_archive_reader_cutoff();

-- The staged projection supplies the cutoff checked again by the native DELETE.
-- Bind it to the original worker's evidence even for an older runtime.
CREATE FUNCTION hubuum_control.guard_archive_retirement_window()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
DECLARE
    handoff jsonb;
    task_deadline timestamptz;
    cutoff timestamptz;
    reader_cutoff bigint;
    reviewed timestamptz := (NEW.material->>'selected_at')::timestamptz;
    recheck timestamptz := (NEW.material->>'recheck_at')::timestamptz;
BEGIN
    SELECT h.record, h.reader_cutoff INTO STRICT handoff, reader_cutoff
        FROM hubuum_control.history_archive_reconciled_handoffs h
        WHERE h.publication_id = NEW.publication_id;
    IF handoff #>> '{manifest,movement}' IS NULL THEN RETURN NEW; END IF;

    task_deadline := (handoff #>> '{manifest,movement,task_deadline}')::timestamptz;
    cutoff := least(task_deadline, (handoff #>> '{manifest,execution,deadline}')::timestamptz,
                    (handoff #>> '{manifest,available_until}')::timestamptz);
    IF task_deadline IS NULL OR handoff #>> '{manifest,available_until}' IS NULL
        OR (reviewed >= (handoff->>'reconciled_at')::timestamptz
            AND reviewed < recheck AND recheck <= cutoff AND clock_timestamp() < recheck) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive retirement requires a current review within the original movement window'
            USING ERRCODE = '55000';
    END IF;
    IF public.hubuum_history_producers_fenced(
        (handoff #>> '{manifest,execution,history,incarnation}')::uuid,
        (handoff #>> '{manifest,execution,history,deletion_revision}')::bigint) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive retirement requires an online history-aware fleet' USING ERRCODE = '55000';
    END IF;
    IF EXISTS (SELECT 1 FROM hubuum_control.history_publication_owners
        WHERE admitted_revision IS NULL OR admitted_revision <= reader_cutoff) THEN
        RAISE EXCEPTION 'Archive retirement is waiting for readers admitted before handoff' USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.guard_archive_retirement_window() FROM PUBLIC;
CREATE TRIGGER guard_archive_retirement_window BEFORE INSERT ON hubuum_control.history_archive_retired_sources
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.guard_archive_retirement_window();

-- The queue is restorable independently of the physical removal receipt.
-- Verify both under the current worker lease before reporting completion.
CREATE FUNCTION public.hubuum_history_warm_source_retired(task_number integer, worker_lease uuid)
RETURNS boolean LANGUAGE sql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
    SELECT EXISTS (
        SELECT 1 FROM public.tasks t
        JOIN hubuum_control.history_archive_reconciled_handoffs h
          ON h.record #>> '{manifest,movement,run}' = t.logical_identity #>> '{subject,identity,identity}'
         AND h.record #>> '{manifest,movement,task}' = t.id::text
         AND h.record #> '{manifest,movement,assignment}' = t.request_payload
        JOIN hubuum_control.history_archive_source_retirements r ON r.publication_id=h.publication_id
        WHERE t.id=task_number AND t.kind='history_expiry' AND t.status IN ('validating','running')
          AND t.request_payload->>'action'='archive_selected_warm_history'
          AND t.request_payload->'version'='3'::jsonb AND t.deleted_at IS NULL
          AND t.cancel_requested_at IS NULL AND t.lease_token=worker_lease
          AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
          AND t.execution_deadline_at>clock_timestamp() AT TIME ZONE 'UTC'
          AND r.resource_uuid::text=t.request_payload #>> '{sample,target,resource}'
          AND r.version_uuid::text=t.request_payload #>> '{sample,target,version}'
          AND r.policy=t.request_payload #> '{sample,policy}'
          AND NOT EXISTS (SELECT 1 FROM public.collections_history v
              WHERE v.logical_identity #>> '{subject,identity,identity}'=r.resource_uuid::text
                AND v.logical_identity #>> '{subject,version}'=r.version_uuid::text)
    );
$function$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_source_retired(integer,uuid) FROM PUBLIC;

-- A wait clock belongs to its token. A credential change can refresh updated_at
-- without restarting the wait. Existing movements start from their last update.
ALTER TABLE public.tasks DROP CONSTRAINT archive_wait_original_capture; -- hubuum-compat: reviewed-offline-drop
CREATE TRIGGER clock_warm_archive_wait BEFORE INSERT OR UPDATE OF kind,status,wait_token
    ON public.tasks FOR EACH ROW WHEN (NEW.kind='history_expiry' AND
        (NEW.status <> 'waiting' OR NEW.request_payload->>'action'='archive_selected_warm_history'))
    EXECUTE FUNCTION hubuum_control.clock_archive_task_wait();
UPDATE public.tasks SET archive_wait_started_at=updated_at WHERE kind='history_expiry'
    AND status='waiting' AND request_payload->>'action'='archive_selected_warm_history';
ALTER TABLE public.tasks ADD CONSTRAINT archive_wait_original_capture CHECK (
    ((status='waiting' AND (kind='archive_query' OR (kind='history_expiry' AND
        coalesce(request_payload->>'action'='archive_selected_warm_history',false)))) =
        (archive_wait_started_at IS NOT NULL))
    AND (kind<>'archive_query' OR task_checkpoint IS NULL OR
    ((logical_identity #>> '{subject,identity,identity}') IS NOT NULL AND task_checkpoint::jsonb =
      jsonb_build_object('format','hubuum.archive_retrieval','version',1,'data',
        jsonb_build_object('capture',logical_identity #>> '{subject,identity,identity}'))))
) NOT VALID;
ALTER TABLE public.tasks VALIDATE CONSTRAINT archive_wait_original_capture;
CREATE INDEX tasks_due_warm_archive_waits ON public.tasks
    ((request_payload #>> '{sample,destination}'),archive_wait_started_at,id)
    WHERE kind='history_expiry' AND status='waiting' AND deleted_at IS NULL
      AND request_payload->>'action'='archive_selected_warm_history'; -- hubuum-compat: bounded-transactional-index

-- A replacement worker can check retained bytes at its assigned filesystem.
-- Offline recovery identity and producer ownership stay inside protected storage.
CREATE FUNCTION public.hubuum_history_warm_retirement_publication(
    task_number integer, worker_lease uuid, registration uuid, ownership uuid, image uuid, revision bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE publication jsonb;
BEGIN
    IF public.hubuum_application_execution_allowed(registration,ownership,image,revision) IS NOT TRUE
        OR public.hubuum_history_read_authority(registration,ownership,FALSE) IS DISTINCT FROM 1
        OR public.hubuum_task_execution_claim_allowed(task_number,worker_lease) IS NOT TRUE THEN
        RETURN NULL;
    END IF;
    SELECT h.record - 'isolation' INTO STRICT publication
      FROM public.tasks t JOIN hubuum_control.history_archive_reconciled_handoffs h
        ON h.record #>> '{manifest,movement,run}'=t.logical_identity #>> '{subject,identity,identity}'
       AND h.record #>> '{manifest,movement,task}'=t.id::text
       AND h.record #> '{manifest,movement,assignment}'=t.request_payload
     WHERE t.id=task_number AND t.kind='history_expiry' AND t.status IN ('validating','running')
       AND t.lease_token=worker_lease AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL
       AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
       AND t.execution_deadline_at>clock_timestamp() AT TIME ZONE 'UTC'
       AND t.request_payload->>'action'='archive_selected_warm_history'
       AND t.task_checkpoint::jsonb = jsonb_build_object(
           'format','hubuum.history_archive_published','version',1,'data',jsonb_build_object(
               'target',t.request_payload #> '{sample,target}', 'location',t.request_payload->'location',
               'policy',t.request_payload #> '{sample,policy}'))
       AND (h.record #>> '{manifest,movement,task_deadline}')::timestamptz>clock_timestamp()
       AND (h.record #>> '{manifest,execution,deadline}')::timestamptz>clock_timestamp()
       AND (h.record #>> '{manifest,available_until}')::timestamptz>clock_timestamp()
       AND h.record #>> '{manifest,execution,history,incarnation}'=image::text
       AND public.hubuum_history_archive_resource_available((h.record #>> '{manifest,identity,resource}')::uuid)
       AND NOT EXISTS (SELECT 1 FROM hubuum_control.history_publication_owners p
            WHERE p.admitted_revision IS NULL OR p.admitted_revision <= h.reader_cutoff)
     LIMIT 2;
    RETURN publication;
EXCEPTION WHEN NO_DATA_FOUND THEN RETURN NULL;
END $function$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_retirement_publication(integer,uuid,uuid,uuid,uuid,bigint) FROM PUBLIC;

-- The worker reopens the immutable file outside this transaction. Bind its
-- original issuer response and canonical row to the leased handoff before
-- touching either the protected read projection or the physical source.
CREATE FUNCTION public.hubuum_history_retire_warm_source(
    task_number integer, worker_lease uuid, registration uuid, ownership uuid, image uuid, revision bigint,
    provider_response bytea, captured_row bytea, projection jsonb)
RETURNS boolean LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
DECLARE handoff jsonb; manifest jsonb; original json; payload jsonb; source public.collections_history%ROWTYPE;
    resource uuid; version_id uuid; publication uuid; payload_hash bytea; issuer_hash bytea; source_hash bytea;
BEGIN
    IF octet_length(provider_response)<>32 OR octet_length(captured_row)>4194304
        OR octet_length(projection::text)>8192 THEN RETURN FALSE; END IF;
    -- Serialize cancellation, lease replacement and completion through the same task row.
    PERFORM 1 FROM public.tasks t WHERE t.id=task_number AND t.lease_token=worker_lease FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    handoff := public.hubuum_history_warm_retirement_publication(task_number,worker_lease,registration,ownership,image,revision);
    IF handoff IS NULL THEN RETURN FALSE; END IF;
    manifest := handoff->'manifest';
    issuer_hash := sha256(provider_response);
    source_hash := sha256(captured_row);
    IF manifest->'live_publication_commitment' IS DISTINCT FROM
            (SELECT jsonb_agg(get_byte(issuer_hash,i) ORDER BY i) FROM generate_series(0,31) i)
        OR manifest->'source_digest' IS DISTINCT FROM
            (SELECT jsonb_agg(get_byte(source_hash,i) ORDER BY i) FROM generate_series(0,31) i)
        THEN RETURN FALSE; END IF;
    resource := (manifest #>> '{identity,resource}')::uuid;
    version_id := (manifest #>> '{identity,version}')::uuid;
    publication := (manifest #>> '{execution,parent}')::uuid;
    original := convert_from(captured_row,'UTF8')::json;
    payload := (original->'payload')::jsonb;
    -- json preserves the original canonical payload spelling for the Rust digest.
    payload_hash := sha256(convert_to((original->'payload')::text,'UTF8'));
    SELECT h.* INTO STRICT source FROM public.collections_history h
      WHERE h.logical_identity #>> '{subject,identity,identity}'=resource::text
        AND h.logical_identity #>> '{subject,version}'=version_id::text FOR UPDATE;
    IF source.op='D' OR source.valid_to IS NULL
        OR source.valid_from IS DISTINCT FROM (original->>'valid_from')::timestamptz
        OR source.valid_to IS DISTINCT FROM (original->>'valid_to')::timestamptz
        OR source.id IS DISTINCT FROM (payload->>'id')::integer OR source.name IS DISTINCT FROM payload->>'name'
        OR source.description IS DISTINCT FROM payload->>'description'
        OR source.parent_collection_id IS DISTINCT FROM (payload->>'parent_collection_id')::integer
        OR source.revision IS DISTINCT FROM (payload->>'revision')::bigint
        OR source.logical_identity IS DISTINCT FROM payload->'logical_identity'
        OR source.created_at IS DISTINCT FROM ((payload->>'created_at')::timestamptz AT TIME ZONE 'UTC')
        OR source.updated_at IS DISTINCT FROM ((payload->>'updated_at')::timestamptz AT TIME ZONE 'UTC')
        OR projection #> '{primary,payload_digest}' IS DISTINCT FROM
            (SELECT jsonb_agg(get_byte(payload_hash,i) ORDER BY i) FROM generate_series(0,31) i)
        THEN RETURN FALSE; END IF;
    -- The adapter decoded the locked catalog and checked the source descriptor.
    -- The stage and DELETE triggers recheck its generation, policy, dependency,
    -- reader cutoff, original assignment, authorization and source attribution.
    INSERT INTO hubuum_control.history_archive_retired_sources
        (resource_uuid,version_uuid,publication_id,material,history_id)
        VALUES(resource,version_id,publication,projection,source.history_id);
    DELETE FROM public.collections_history WHERE history_id=source.history_id;
    IF NOT FOUND OR public.hubuum_history_warm_source_retired(task_number,worker_lease) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive source retirement lost its worker or receipt' USING ERRCODE='55000';
    END IF;
    RETURN TRUE;
END $function$;
REVOKE ALL ON FUNCTION public.hubuum_history_retire_warm_source(integer,uuid,uuid,uuid,uuid,bigint,bytea,bytea,jsonb) FROM PUBLIC;

-- A worker leases tickets only for the immutable destination it can observe.
CREATE INDEX archive_retrieval_destination_due ON hubuum_control.archive_retrieval_attempts
    (incarnation,deletion_revision,(location #>> '{identity,destination}'),due_at,id)
    WHERE due_at IS NOT NULL AND poll_count < 672; -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION public.hubuum_history_archive_claim_destination_poll(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz, destination uuid)
RETURNS TABLE(attempt_id uuid, lease_token uuid, location jsonb, ordinal integer,
              physical_identity bytea, block_bytes integer, ticket bytea)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $claim$
DECLARE selected uuid; observed timestamptz;
BEGIN
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive observation worker unavailable' USING ERRCODE='55000';
    END IF;
    observed := clock_timestamp();
    IF deadline <= observed THEN RAISE EXCEPTION 'Archive observation worker expired' USING ERRCODE='55000'; END IF;
    SELECT a.id INTO selected FROM hubuum_control.archive_retrieval_attempts a
        WHERE a.incarnation=image AND a.deletion_revision=deletion AND a.location #>> '{identity,destination}' = destination::text
            AND a.due_at <= observed AND a.poll_count < 672
            AND (a.poll_until IS NULL OR a.poll_until <= observed)
        ORDER BY a.due_at,a.id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF FOUND THEN
        RETURN QUERY UPDATE hubuum_control.archive_retrieval_attempts a SET
            poll_worker=child,poll_token=gen_random_uuid(),poll_until=observed+interval '2 minutes',poll_count=poll_count+1
            WHERE a.id=selected RETURNING a.id,a.poll_token,a.location,a.ordinal,a.physical_identity,a.block_bytes,a.ticket;
    END IF;
END $claim$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_claim_destination_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid) FROM PUBLIC;
-- End archive_source_retirement

-- Begin archive_capture_erasure
-- At most 1,024 captures are retained. A capture can contain a full hot row
-- or a historical authorization projection without naming any archive segment.
CREATE INDEX history_archive_capture_authorization_version ON hubuum_control.history_archive_captures
    (((material #>> '{authorization,identity,resource}')::uuid), ((material #>> '{authorization,identity,version}')::uuid))
    INCLUDE (id)
    WHERE material #>> '{authorization,identity,version}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- Older readers use the text index until every binary has been upgraded.
CREATE INDEX history_archive_capture_uuid_version ON hubuum_control.history_archive_captures
    (((material #>> '{archive,identity,resource}')::uuid), ((material #>> '{archive,identity,version}')::uuid))
    WHERE material #>> '{archive,identity,version}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index
-- End archive_capture_erasure

-- Begin archive_segment_readers
-- The admission ledger is capped at 1,024 captures. Locate every retained
-- pin on an immutable segment without fetching unrelated captured payloads.
CREATE INDEX history_archive_capture_segment_readers ON hubuum_control.history_archive_captures
    (((material #>> '{archive,location,identity,artifact}')::uuid),
     ((material #>> '{archive,location,identity,attempt}')::uuid),
     ((material #>> '{archive,location,identity,destination}')::uuid),
     ((material #>> '{archive,location,identity,version}')::uuid))
    INCLUDE (id)
    WHERE material #>> '{archive,location,identity,artifact}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- Archive catalog erasure decisions retain exact physical obligations in signed control.
ALTER TABLE hubuum_control.deletion_authority DROP CONSTRAINT deletion_authority_material_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE hubuum_control.deletion_authority
    ADD CONSTRAINT deletion_authority_material_check CHECK ((
        jsonb_typeof(material) = 'object'
        AND octet_length(material::text) <= 4194304
        AND material->>'format' IN ('1', '2', '3', '4')
        AND material ?& ARRAY['lineage', 'epoch', 'revision', 'intents']
        AND (material->>'revision')::bigint >= 0
        AND jsonb_typeof(material->'intents') = 'object'
    ) IS TRUE) NOT VALID;
ALTER TABLE hubuum_control.deletion_authority VALIDATE CONSTRAINT deletion_authority_material_check;

CREATE FUNCTION hubuum_control.record_archive_displacements(
    subject uuid, committed_generation bigint, locations jsonb) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $record$
DECLARE
    item jsonb;
    location jsonb;
    digest jsonb;
    digest_bytes bytea;
BEGIN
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
REVOKE ALL ON FUNCTION hubuum_control.record_archive_displacements(uuid,bigint,jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_history_archive_record_displacements(
    subject uuid, committed_generation bigint, locations jsonb,
    registration uuid, ownership uuid, image uuid, revision bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $record$
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE THEN RETURN false; END IF;
    RETURN hubuum_control.record_archive_displacements(subject,committed_generation,locations);
END $record$;
-- End archive_segment_readers

-- Begin archive_result_expiry
-- The availability deadline survives detail purge, source-pin expiry, and
-- physical cleanup by a protected retention sweep. There is one pending row
-- per published request. The queue holds no provider ticket or result payload.
CREATE TABLE hubuum_control.archive_result_expiries (
    request_id uuid PRIMARY KEY,
    principal uuid NOT NULL,
    collection uuid NOT NULL,
    ready_at timestamptz NOT NULL,
    available_until timestamptz NOT NULL,
    CHECK (isfinite(ready_at) AND isfinite(available_until) AND ready_at < available_until)
);
REVOKE ALL ON hubuum_control.archive_result_expiries FROM PUBLIC;
CREATE INDEX archive_result_expiries_due ON hubuum_control.archive_result_expiries(available_until,request_id); -- hubuum-compat: bounded-transactional-index

-- Exclude old-worker publication between the historical snapshot and trigger installation.
LOCK TABLE public.artifact_task_owners IN SHARE ROW EXCLUSIVE MODE;

-- Recover original attribution from the capture, the task or the canonical ready event when upgrading
-- an existing result. Integer principal and collection IDs can be reused.
INSERT INTO hubuum_control.archive_result_expiries
    (request_id,principal,collection,ready_at,available_until)
SELECT o.task_identity, origin.principal, o.archive_resource, o.archive_ready_at, o.output_expires_at
FROM public.artifact_task_owners o
LEFT JOIN hubuum_control.history_archive_captures c
    ON c.id=o.task_identity AND (c.material #>> '{selection,resource}')::uuid=o.archive_resource
LEFT JOIN public.tasks t
    ON t.id=o.task_id AND t.kind='archive_query'
        AND t.logical_identity #>> '{subject,identity,identity}'=o.task_identity::text
        AND t.logical_identity #>> '{references,/discovery_metadata/data/target/collection_id,family}'='collection'
        AND t.logical_identity #>> '{references,/discovery_metadata/data/target/collection_id,reference,identity}'=o.archive_resource::text
LEFT JOIN public.events e
    ON e.entity_type='lifecycle' AND e.action='succeeded'
        AND e.metadata #>> '{lifecycle,name}'='lifecycle.data_request.ready'
        AND e.metadata #>> '{lifecycle,operation_id}'=o.task_identity::text
        AND e.metadata #>> '{lifecycle,scope,collection_uuid}'=o.archive_resource::text
        AND e.occurred_at=o.archive_ready_at AT TIME ZONE 'UTC'
        AND (e.metadata #>> '{lifecycle,availability,ready_at}')::timestamptz=o.archive_ready_at
        AND (e.metadata #>> '{lifecycle,availability,available_until}')::timestamptz=o.output_expires_at
CROSS JOIN LATERAL (
    SELECT min(value::text)::uuid AS principal
    FROM (VALUES (c.principal),
        ((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::uuid),
        ((e.metadata #>> '{lifecycle,attribution,initiator_principal_uuid}')::uuid)) AS evidence(value)
    HAVING count(DISTINCT value)=1
) origin
WHERE o.archive_ready_at IS NOT NULL;

DO $upgrade$
BEGIN
    IF EXISTS (
        SELECT 1 FROM public.artifact_task_owners o WHERE o.archive_ready_at IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM hubuum_control.archive_result_expiries q WHERE q.request_id=o.task_identity)
    ) THEN
        RAISE EXCEPTION 'Restore matching original archive result attribution or drain the affected outputs before upgrade' USING ERRCODE='55000';
    END IF;
END $upgrade$;

CREATE FUNCTION hubuum_control.schedule_archive_result_expiry() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $schedule$
BEGIN
    INSERT INTO hubuum_control.archive_result_expiries
        (request_id,principal,collection,ready_at,available_until)
    SELECT NEW.task_identity,c.principal,NEW.archive_resource,NEW.archive_ready_at,NEW.output_expires_at
    FROM hubuum_control.history_archive_captures c
    WHERE c.id=NEW.task_identity AND (c.material #>> '{selection,resource}')::uuid=NEW.archive_resource;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Ready archive result requires its original capture' USING ERRCODE='55000';
    END IF;
    RETURN NULL;
END $schedule$;
REVOKE ALL ON FUNCTION hubuum_control.schedule_archive_result_expiry() FROM PUBLIC;
CREATE TRIGGER schedule_archive_result_expiry AFTER UPDATE OF archive_ready_at ON public.artifact_task_owners
    FOR EACH ROW WHEN (OLD.archive_ready_at IS NULL AND NEW.archive_ready_at IS NOT NULL)
    EXECUTE FUNCTION hubuum_control.schedule_archive_result_expiry();

-- Early withdrawal of the physical result supersedes its scheduled deadline.
-- Once due, the fact can still commit after the physical owner disappears.
CREATE FUNCTION hubuum_control.forget_early_archive_result_expiry() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $forget$
BEGIN
    DELETE FROM hubuum_control.archive_result_expiries
    WHERE request_id=OLD.task_identity AND available_until > clock_timestamp();
    RETURN NULL;
END $forget$;
REVOKE ALL ON FUNCTION hubuum_control.forget_early_archive_result_expiry() FROM PUBLIC;
CREATE TRIGGER forget_early_archive_result_expiry AFTER DELETE ON public.artifact_task_owners
    FOR EACH ROW WHEN (OLD.archive_ready_at IS NOT NULL)
    EXECUTE FUNCTION hubuum_control.forget_early_archive_result_expiry();

-- Looking at due work retains it. Only the canonical event can acknowledge
-- the obligation. Both calls run in the worker's event transaction.
CREATE FUNCTION public.hubuum_due_archive_result_expiry()
RETURNS TABLE(request_id uuid, principal uuid, collection uuid, ready_at timestamptz, available_until timestamptz)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $due$
    SELECT q.request_id,q.principal,q.collection,q.ready_at,q.available_until
    FROM hubuum_control.archive_result_expiries q
    WHERE q.available_until <= statement_timestamp()
    ORDER BY q.available_until,q.request_id LIMIT 1 FOR UPDATE SKIP LOCKED
$due$;
REVOKE ALL ON FUNCTION public.hubuum_due_archive_result_expiry() FROM PUBLIC;

CREATE FUNCTION public.hubuum_ack_archive_result_expiry(subject uuid, fact uuid) RETURNS boolean
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $ack$
    WITH recorded AS (
        DELETE FROM hubuum_control.archive_result_expiries q USING public.events e
        WHERE q.request_id=subject AND q.available_until <= statement_timestamp()
          AND e.event_id=fact AND e.entity_type='lifecycle' AND e.action='updated'
          AND e.occurred_at=q.available_until AT TIME ZONE 'UTC'
          AND (e.metadata #>> '{lifecycle,availability,ready_at}')::timestamptz=q.ready_at
          AND (e.metadata #>> '{lifecycle,availability,available_until}')::timestamptz=q.available_until
          AND e.metadata #>> '{lifecycle,name}'='lifecycle.data_request.result_expired'
          AND e.metadata #>> '{lifecycle,operation_id}'=q.request_id::text
          AND e.metadata #>> '{lifecycle,scope,collection_uuid}'=q.collection::text
          AND e.metadata #>> '{lifecycle,attribution,initiator_principal_uuid}'=q.principal::text
        RETURNING q.request_id
    ) SELECT EXISTS (SELECT 1 FROM recorded)
$ack$;
REVOKE ALL ON FUNCTION public.hubuum_ack_archive_result_expiry(uuid,uuid) FROM PUBLIC;

-- A worker can reacquire its lease after the audit row has expired. Retain the
-- phase marker for the lifetime of the original capture, including such retries.
ALTER TABLE hubuum_control.history_archive_captures ADD COLUMN preparation_recorded boolean NOT NULL DEFAULT false;
CREATE FUNCTION public.hubuum_archive_preparation_recorded(subject uuid, actor uuid, claim uuid, fact uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $prepare$
DECLARE capture hubuum_control.history_archive_captures%ROWTYPE;
BEGIN
    SELECT c.* INTO STRICT capture FROM hubuum_control.history_archive_captures c
    JOIN public.tasks t ON t.id=(c.material->>'task_id')::integer
    WHERE c.id=subject AND c.principal=actor AND c.expires_at>clock_timestamp()
      AND t.logical_identity #>> '{subject,identity,identity}'=subject::text
      AND t.kind='archive_query' AND t.status IN ('validating','running')
      AND t.lease_token=claim AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
      AND t.cancel_requested_at IS NULL AND t.deleted_at IS NULL
      AND t.execution_deadline_at>clock_timestamp() AT TIME ZONE 'UTC'
    FOR UPDATE OF c;
    IF capture.preparation_recorded OR fact IS NULL THEN RETURN capture.preparation_recorded; END IF;
    UPDATE hubuum_control.history_archive_captures c SET preparation_recorded=true
    WHERE c.id=subject AND EXISTS (
        SELECT 1 FROM public.events e WHERE e.event_id=fact
          AND e.entity_type='lifecycle' AND e.action='running' AND e.actor_kind='worker'
          AND e.metadata #>> '{lifecycle,name}'='lifecycle.data_request.preparing'
          AND e.metadata #>> '{lifecycle,operation_id}'=subject::text
          AND e.metadata #>> '{lifecycle,scope,collection_uuid}'=c.material #>> '{selection,resource}'
          AND e.metadata #>> '{lifecycle,attribution,initiator_principal_uuid}'=actor::text
    );
    RETURN FOUND;
END $prepare$;
REVOKE ALL ON FUNCTION public.hubuum_archive_preparation_recorded(uuid,uuid,uuid,uuid) FROM PUBLIC;
-- End archive_result_expiry

-- Begin erased_task_receipt_keys
-- Admission reads only a scalar before loading saved settings. Build the same
-- measurement for existing templates and future writes while writers are stopped.
LOCK TABLE public.export_templates IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE hubuum_control.export_template_run_sizes (
    template_id integer PRIMARY KEY REFERENCES public.export_templates(id) ON DELETE CASCADE,
    source_bytes bigint NOT NULL CHECK (source_bytes >= 0)
);
REVOKE ALL ON hubuum_control.export_template_run_sizes FROM PUBLIC;

CREATE FUNCTION hubuum_control.export_template_run_size(t public.export_templates) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog AS $$
    SELECT octet_length(t.kind)::bigint + COALESCE(octet_length(t.scope_kind), 0)
        + CASE WHEN t.class_id IS NULL THEN 0 ELSE 4 END
        + COALESCE(octet_length(t.default_query), 0) + COALESCE(octet_length(t.default_missing_data_policy), 0)
        + COALESCE(octet_length(t.include::text), 0) + COALESCE(octet_length(t.relation_context::text), 0)
        + COALESCE(octet_length(t.default_limits::text), 0)
$$;
REVOKE ALL ON FUNCTION hubuum_control.export_template_run_size(public.export_templates) FROM PUBLIC;
INSERT INTO hubuum_control.export_template_run_sizes(template_id, source_bytes)
    SELECT t.id, hubuum_control.export_template_run_size(t) FROM public.export_templates t;

CREATE FUNCTION hubuum_control.record_export_template_run_size() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO hubuum_control.export_template_run_sizes(template_id, source_bytes)
        VALUES (NEW.id, hubuum_control.export_template_run_size(NEW))
        ON CONFLICT (template_id) DO UPDATE SET source_bytes = EXCLUDED.source_bytes;
    RETURN NULL;
END
$$;
REVOKE ALL ON FUNCTION hubuum_control.record_export_template_run_size() FROM PUBLIC;
CREATE TRIGGER record_export_template_run_size AFTER INSERT OR UPDATE OF
    kind, scope_kind, class_id, default_query, default_missing_data_policy, include, relation_context, default_limits
    ON public.export_templates FOR EACH ROW EXECUTE FUNCTION hubuum_control.record_export_template_run_size();

CREATE FUNCTION public.hubuum_export_template_run_source_bytes(selected_id integer) RETURNS bigint
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT source_bytes FROM hubuum_control.export_template_run_sizes WHERE template_id = selected_id
$$;
REVOKE ALL ON FUNCTION public.hubuum_export_template_run_source_bytes(integer) FROM PUBLIC;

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
    WHERE material->'predecessor_protected'='true'::jsonb; -- hubuum-compat: bounded-transactional-index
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

-- One small receipt for each distinct committed transition of an assigned
-- collection version. The source claim and ordinary event have shorter lifetimes.
CREATE TABLE hubuum_control.archive_movement_audit (
    publication_id UUID NOT NULL,
    name TEXT NOT NULL CHECK (name IN ('lifecycle.archive.transfer_started','lifecycle.archive.verified',
                                      'lifecycle.archive.published','lifecycle.archive.source_retired')),
    run_uuid UUID NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    resource_uuid UUID NOT NULL,
    version_uuid UUID NOT NULL,
    policy_id UUID NOT NULL,
    policy_revision BIGINT NOT NULL CHECK (policy_revision>0),
    review_id UUID,
    verified_manifest_digest BYTEA,
    recorded_at TIMESTAMPTZ NOT NULL,
    recording_xid XID8 NOT NULL,
    event_id UUID UNIQUE,
    PRIMARY KEY (publication_id,name),
    UNIQUE (run_uuid,revision),
    CHECK (CASE WHEN name IN ('lifecycle.archive.verified','lifecycle.archive.published')
                THEN verified_manifest_digest IS NOT NULL AND octet_length(verified_manifest_digest)=32
                ELSE verified_manifest_digest IS NULL END)
);
REVOKE ALL ON hubuum_control.archive_movement_audit FROM PUBLIC;

CREATE FUNCTION hubuum_control.record_archive_movement_transition() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE stage text; manifest jsonb; recorded timestamptz; run uuid; next_revision bigint; verified bytea;
    reference jsonb; applied jsonb; root_policy uuid;
BEGIN
    IF TG_TABLE_NAME='history_archive_source_retirements' THEN
        SELECT record->'manifest' INTO STRICT manifest FROM hubuum_control.history_archive_reconciled_handoffs
            WHERE publication_id=NEW.publication_id;
        stage := 'lifecycle.archive.source_retired';
        recorded := NEW.retired_at;
    ELSE
        IF TG_OP='INSERT' THEN stage := 'lifecycle.archive.transfer_started';
        ELSIF OLD.verified_manifest_digest IS NULL AND NEW.verified_manifest_digest IS NOT NULL THEN stage := 'lifecycle.archive.verified';
        ELSIF OLD.catalog_generation IS NULL AND NEW.catalog_generation IS NOT NULL THEN stage := 'lifecycle.archive.published';
        ELSE RETURN NULL;
        END IF;
        IF stage IN ('lifecycle.archive.verified','lifecycle.archive.published') THEN verified := NEW.verified_manifest_digest; END IF;
        manifest := convert_from(NEW.material,'UTF8')::jsonb;
        recorded := clock_timestamp();
    END IF;
    run := (manifest #>> '{movement,run}')::uuid;
    IF run IS NULL THEN RETURN NULL; END IF;
    -- Read only the policy ledger. The original key identifies the policy;
    -- the exact revision supplies its retrospective review where applicable.
    reference := manifest #> '{movement,assignment,sample,policy}';
    SELECT root.id,(c.material #> '{authority,policies}')->((reference->>'revision')::integer-1)
      INTO STRICT root_policy,applied FROM hubuum_control.history_lifecycle_control c
      CROSS JOIN LATERAL (
          SELECT (entry->>'operation')::uuid AS id
          FROM jsonb_array_elements(c.material #> '{authority,policies}') WITH ORDINALITY AS history(entry,position)
          WHERE entry #> '{proposal,family}'=reference #> '{key,family}' AND entry #> '{proposal,scope}'=reference #> '{key,scope}'
          ORDER BY position LIMIT 1
      ) root WHERE c.id=1;
    IF applied->>'revision' IS DISTINCT FROM reference->>'revision'
       OR applied #> '{proposal,family}' IS DISTINCT FROM reference #> '{key,family}'
       OR applied #> '{proposal,scope}' IS DISTINCT FROM reference #> '{key,scope}' THEN
        RAISE EXCEPTION 'Warm archive movement requires its applied policy revision' USING ERRCODE='55000';
    END IF;
    -- Serialize even a retried assignment with a new producer identity.
    PERFORM pg_advisory_xact_lock(hashtextextended(run::text,903144));
    SELECT COALESCE(max(revision),0)+1 INTO next_revision FROM hubuum_control.archive_movement_audit WHERE run_uuid=run;
    INSERT INTO hubuum_control.archive_movement_audit(publication_id,name,run_uuid,revision,resource_uuid,version_uuid,
        policy_id,policy_revision,review_id,verified_manifest_digest,recorded_at,recording_xid)
        VALUES(NEW.publication_id,stage,run,next_revision,(manifest #>> '{identity,resource}')::uuid,
               (manifest #>> '{identity,version}')::uuid,root_policy,(applied->>'revision')::bigint,
               (applied #>> '{review,reference,preview_id}')::uuid,verified,recorded,pg_current_xact_id());
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION hubuum_control.record_archive_movement_transition() FROM PUBLIC;
CREATE TRIGGER record_assigned_archive_transfer AFTER INSERT OR UPDATE OF verified_manifest_digest,catalog_generation
    ON hubuum_control.history_archive_publication_claims FOR EACH ROW EXECUTE FUNCTION hubuum_control.record_archive_movement_transition();
CREATE TRIGGER record_assigned_archive_retirement AFTER INSERT ON hubuum_control.history_archive_source_retirements
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.record_archive_movement_transition();

CREATE FUNCTION public.hubuum_history_current_archive_movement(selected_publication uuid, selected_name text)
RETURNS TABLE(recorded_at timestamptz,revision bigint,policy_id uuid,policy_revision bigint,review_id uuid)
LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT a.recorded_at,a.revision,a.policy_id,a.policy_revision,a.review_id FROM hubuum_control.archive_movement_audit a
    WHERE a.publication_id=selected_publication AND a.name=selected_name AND a.event_id IS NULL
      AND a.recording_xid=pg_current_xact_id_if_assigned()
$$;
REVOKE ALL ON FUNCTION public.hubuum_history_current_archive_movement(uuid,text) FROM PUBLIC;

CREATE FUNCTION hubuum_control.index_archive_movement_event() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE fact jsonb := NEW.metadata->'lifecycle';
BEGIN
    UPDATE hubuum_control.archive_movement_audit a SET event_id=NEW.event_id
    WHERE a.publication_id=(fact #>> '{evidence,membership,membership_id}')::uuid AND a.name=fact->>'name'
      AND a.event_id IS NULL AND a.recording_xid=pg_current_xact_id_if_assigned()
      AND a.recorded_at=NEW.occurred_at AT TIME ZONE 'UTC'
      AND a.revision::text=fact->>'operation_revision'
      AND a.policy_id::text=fact #>> '{authority,policy_id}' AND a.policy_revision::text=fact #>> '{authority,policy_revision}'
      AND a.review_id::text IS NOT DISTINCT FROM fact #>> '{authority,review_id}'
      AND a.run_uuid::text=fact->>'operation_id' AND a.run_uuid::text=fact->>'run_id'
      AND a.resource_uuid::text=fact #>> '{scope,collection_uuid}'
      AND fact #>> '{evidence,membership,count}'='1'
      AND fact #>> '{evidence,membership,sha256}'=encode(sha256(convert_to(
          format(E'hubuum-lifecycle-membership-v1\n%s\n%s\n%s\n%s\t%s\n',
                 a.publication_id,a.resource_uuid,a.run_uuid,a.resource_uuid,a.version_uuid),'UTF8')), 'hex')
      AND (fact #>> '{evidence,verification_id}') IS NOT DISTINCT FROM
          CASE WHEN a.verified_manifest_digest IS NOT NULL THEN a.publication_id::text END
      AND (fact #>> '{evidence,receipt_id}') IS NOT DISTINCT FROM
          CASE WHEN a.name IN ('lifecycle.archive.published','lifecycle.archive.source_retired') THEN a.publication_id::text END;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Warm archive event requires its original transition in this transaction' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION hubuum_control.index_archive_movement_event() FROM PUBLIC;
CREATE TRIGGER index_archive_movement_event AFTER INSERT ON public.events
    FOR EACH ROW WHEN (NEW.entity_type='lifecycle' AND NEW.metadata #>> '{lifecycle,name}' IN
        ('lifecycle.archive.transfer_started','lifecycle.archive.verified','lifecycle.archive.published','lifecycle.archive.source_retired'))
    EXECUTE FUNCTION hubuum_control.index_archive_movement_event();

CREATE FUNCTION hubuum_control.require_archive_movement_audit() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM hubuum_control.archive_movement_audit a
                   WHERE a.publication_id=NEW.publication_id AND a.name=NEW.name AND a.event_id IS NOT NULL)
    THEN
        RAISE EXCEPTION 'Assigned warm archive transition requires its canonical audit membership' USING ERRCODE='55000';
    END IF;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION hubuum_control.require_archive_movement_audit() FROM PUBLIC;
CREATE CONSTRAINT TRIGGER require_archive_movement_audit AFTER INSERT ON hubuum_control.archive_movement_audit
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hubuum_control.require_archive_movement_audit();

CREATE FUNCTION public.hubuum_read_archive_movement_member(selected_event uuid)
RETURNS TABLE(run uuid,publication uuid,resource uuid,version uuid)
LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT a.run_uuid,a.publication_id,a.resource_uuid,a.version_uuid FROM hubuum_control.archive_movement_audit a
    WHERE a.event_id=selected_event
$$;
REVOKE ALL ON FUNCTION public.hubuum_read_archive_movement_member(uuid) FROM PUBLIC;
-- End erased_task_receipt_keys

-- Begin lifecycle_audit_and_retrieval_accounting
-- Admission serializes the capacity and catalog reviews. The unique index also
-- preserves single ownership if overlapping requests reach the tasks table.
CREATE UNIQUE INDEX tasks_warm_migration_catalog_active ON public.tasks
    ((request_payload #>> '{selection,window,resource}'))
    WHERE kind='history_expiry' AND request_payload->>'action'='migrate_warm_history'
      AND status IN ('queued','validating','running','waiting'); -- hubuum-compat: bounded-transactional-index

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
        SELECT DISTINCT i.batch, a->>'collection' AS collection, m #>> '{target,resource}' AS r, m #>> '{target,version}' AS v
        FROM intents i
        CROSS JOIN LATERAL jsonb_array_elements(i.intent #> '{manifest,members}') m
        CROSS JOIN LATERAL jsonb_array_elements(m->'attributions') a
        WHERE include_system OR EXISTS (SELECT 1 FROM scope s WHERE s.collection=a->>'collection')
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

-- Bound a grouped request before PostgreSQL evaluates user filters or touches
-- large object values. The fixed charge covers scalar IDs, timestamps and
-- field framing. Text and JSONB are measured before physical TOAST compression.
LOCK TABLE public.hubuumobject IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE hubuum_control.object_aggregate_sizes (
    object_id integer PRIMARY KEY REFERENCES public.hubuumobject(id) ON DELETE CASCADE,
    source_bytes bigint NOT NULL CHECK (source_bytes >= 256)
);
REVOKE ALL ON hubuum_control.object_aggregate_sizes FROM PUBLIC;

CREATE FUNCTION hubuum_control.object_aggregate_size(n text, description text, data jsonb)
RETURNS bigint LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog AS $$
    SELECT 256::bigint + octet_length(to_json(n)::text) + octet_length(to_json(description)::text)
           + octet_length(data::text)
$$;
REVOKE ALL ON FUNCTION hubuum_control.object_aggregate_size(text,text,jsonb) FROM PUBLIC;

INSERT INTO hubuum_control.object_aggregate_sizes(object_id,source_bytes)
    SELECT id,hubuum_control.object_aggregate_size(name,description,data) FROM public.hubuumobject;

CREATE FUNCTION hubuum_control.record_object_aggregate_size() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO hubuum_control.object_aggregate_sizes(object_id,source_bytes)
        VALUES (NEW.id,hubuum_control.object_aggregate_size(NEW.name,NEW.description,NEW.data))
        ON CONFLICT (object_id) DO UPDATE SET source_bytes=EXCLUDED.source_bytes;
    RETURN NULL;
END
$$;
REVOKE ALL ON FUNCTION hubuum_control.record_object_aggregate_size() FROM PUBLIC;
CREATE TRIGGER record_object_aggregate_size AFTER INSERT OR UPDATE OF name,description,data
    ON public.hubuumobject FOR EACH ROW EXECUTE FUNCTION hubuum_control.record_object_aggregate_size();

-- The caller builds the bounded ID subquery using the same class, collection
-- and token scope as the grouped query, in the same repeatable-read snapshot.
CREATE FUNCTION public.hubuum_aggregate_source_work(ids integer[], OUT candidates integer, OUT source_bytes bigint)
RETURNS record LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT cardinality(ids), CASE WHEN cardinality(ids) <= 10000 THEN (
        SELECT CASE WHEN count(*)=cardinality(ids) THEN coalesce(sum(s.source_bytes),0)::bigint END
        FROM hubuum_control.object_aggregate_sizes s WHERE s.object_id=ANY(ids)
    ) END
$$;
REVOKE ALL ON FUNCTION public.hubuum_aggregate_source_work(integer[]) FROM PUBLIC;

-- Measure variable-width event fields at write time. Dispatch bookkeeping
-- never changes these fields. Retention removes the measurement with its row.
LOCK TABLE public.events IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE hubuum_control.audit_event_sizes (
    event_seq bigint PRIMARY KEY REFERENCES public.events(id) ON DELETE CASCADE,
    base_bytes bigint NOT NULL CHECK(base_bytes >= 0),
    snapshot_bytes bigint NOT NULL CHECK(snapshot_bytes >= 0)
);
REVOKE ALL ON hubuum_control.audit_event_sizes FROM PUBLIC;

CREATE FUNCTION hubuum_control.audit_event_sizes(e public.events)
RETURNS TABLE(base_bytes bigint, snapshot_bytes bigint)
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog AS $$
    SELECT 256::bigint + octet_length(e.entity_type) + octet_length(e.action)
           + octet_length(e.actor_kind) + octet_length(e.summary)
           + coalesce(octet_length(e.entity_name),0) + coalesce(octet_length(e.correlation_id),0)
           + coalesce(octet_length(e.trace_id),0) + coalesce(octet_length(e.trace_span_id),0)
           + octet_length(e.metadata::text) + coalesce(octet_length(e.logical_identity::text),0),
           coalesce(octet_length(e.before::text),0)::bigint + coalesce(octet_length(e.after::text),0)
$$;
REVOKE ALL ON FUNCTION hubuum_control.audit_event_sizes(public.events) FROM PUBLIC;

INSERT INTO hubuum_control.audit_event_sizes(event_seq,base_bytes,snapshot_bytes)
    SELECT e.id,s.base_bytes,s.snapshot_bytes FROM public.events e
    CROSS JOIN LATERAL hubuum_control.audit_event_sizes(e) s;

CREATE FUNCTION hubuum_control.capture_audit_event_sizes() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO hubuum_control.audit_event_sizes(event_seq,base_bytes,snapshot_bytes)
        SELECT NEW.id,s.base_bytes,s.snapshot_bytes FROM hubuum_control.audit_event_sizes(NEW) s
        ON CONFLICT (event_seq) DO UPDATE SET base_bytes=EXCLUDED.base_bytes, snapshot_bytes=EXCLUDED.snapshot_bytes;
    RETURN NULL;
END
$$;
REVOKE ALL ON FUNCTION hubuum_control.capture_audit_event_sizes() FROM PUBLIC;
CREATE TRIGGER capture_audit_event_sizes AFTER INSERT OR UPDATE OF
    entity_type,action,actor_kind,summary,entity_name,correlation_id,trace_id,trace_span_id,metadata,logical_identity,before,after
    ON public.events FOR EACH ROW EXECUTE FUNCTION hubuum_control.capture_audit_event_sizes();

CREATE FUNCTION public.hubuum_audit_event_source_bytes(seq bigint, include_snapshots boolean) RETURNS bigint
LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT base_bytes + CASE WHEN include_snapshots THEN snapshot_bytes ELSE 0 END
        FROM hubuum_control.audit_event_sizes WHERE event_seq=seq
$$;
REVOKE ALL ON FUNCTION public.hubuum_audit_event_source_bytes(bigint,boolean) FROM PUBLIC;

-- Older dispatch grants lack a provable owner and remain fully charged.
ALTER TABLE hubuum_control.archive_retrieval_attempts
    ADD COLUMN dispatch_owner uuid,
    ADD COLUMN dispatch_confirmed boolean NOT NULL DEFAULT false,
    ADD COLUMN latest_copy_until timestamptz,
    ADD COLUMN release_ready boolean NOT NULL DEFAULT false;
ALTER TABLE hubuum_control.archive_retrieval_capacity
    ADD COLUMN released_attempts bigint NOT NULL DEFAULT 0,
    ADD COLUMN released_bytes bigint NOT NULL DEFAULT 0;

CREATE FUNCTION public.hubuum_history_archive_reserve_dispatch(
    capture uuid, actor uuid, location jsonb, slot integer, physical bytea, size_bytes integer, ticket bytea,
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid)
RETURNS TABLE(attempt_id uuid, created boolean)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reserve$
DECLARE reservation record;
BEGIN
    SELECT * INTO reservation FROM public.hubuum_history_archive_reserve_retrieval(
        capture,actor,location,slot,physical,size_bytes,ticket,parent,parent_token,child,child_token,runtime,runtime_token);
    IF NOT FOUND THEN RETURN; END IF;
    IF reservation.created THEN
        UPDATE hubuum_control.archive_retrieval_attempts SET dispatch_owner=child WHERE id=reservation.attempt_id;
    END IF;
    RETURN QUERY SELECT reservation.attempt_id,reservation.created;
END $reserve$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reserve_dispatch(uuid,uuid,jsonb,integer,bytea,integer,bytea,uuid,uuid,uuid,uuid,uuid,uuid) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_confirm_dispatch(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz,
    attempt uuid, physical bytea, reference jsonb, slot integer, size_bytes integer, expected_ticket bytea,
    outcome text, temporary_until timestamptz)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $confirm$
DECLARE existing boolean;
BEGIN
    IF outcome IS NULL OR outcome NOT IN ('archived','restoring','direct','temporary')
        OR (outcome='temporary') <> (temporary_until IS NOT NULL)
        OR (temporary_until IS NOT NULL AND NOT isfinite(temporary_until)) OR deadline IS NULL
        OR hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE
        THEN RETURN false; END IF;
    SELECT a.dispatch_confirmed INTO existing FROM hubuum_control.archive_retrieval_attempts a
        WHERE a.id=attempt AND a.dispatch_owner=child AND a.incarnation=image AND a.deletion_revision=deletion
        AND a.physical_identity=physical AND a.location=reference AND a.ordinal=slot
        AND a.block_bytes=size_bytes AND a.ticket=expected_ticket FOR UPDATE;
    IF NOT FOUND OR deadline<=clock_timestamp() THEN RETURN false; END IF;
    IF NOT existing THEN
        -- Invalidate any observation begun while the one-shot dispatch grant was outstanding.
        UPDATE hubuum_control.archive_retrieval_attempts SET dispatch_confirmed=true,
            latest_copy_until=temporary_until, poll_worker=NULL,poll_token=NULL,poll_until=NULL,
            observation=NULL,observed_at=NULL,readable_until=NULL,due_at=clock_timestamp() WHERE id=attempt;
    END IF;
    RETURN true;
END $confirm$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_confirm_dispatch(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,bytea,jsonb,integer,integer,bytea,text,timestamptz) FROM PUBLIC;

CREATE FUNCTION hubuum_control.record_archive_retrieval_settlement() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $record$
BEGIN
    IF NEW.dispatch_confirmed AND NEW.observation IS NOT NULL THEN
        IF NEW.observation='temporary' THEN
            NEW.latest_copy_until := greatest(OLD.latest_copy_until,NEW.readable_until);
        ELSIF NEW.observation='direct' THEN
            NEW.release_ready := true;
        ELSIF NEW.observation='archived' AND NEW.latest_copy_until <= NEW.observed_at THEN
            NEW.release_ready := true;
            -- Attached consumers keep their original temporary-copy expiry.
            NEW.observation := 'temporary';
            NEW.readable_until := NEW.latest_copy_until;
            NEW.due_at := NULL;
        END IF;
    END IF;
    RETURN NEW;
END $record$;
REVOKE ALL ON FUNCTION hubuum_control.record_archive_retrieval_settlement() FROM PUBLIC;
CREATE TRIGGER record_archive_retrieval_settlement BEFORE UPDATE OF observation ON hubuum_control.archive_retrieval_attempts
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.record_archive_retrieval_settlement();

CREATE FUNCTION hubuum_control.release_confirmed_retrievals(
    image uuid, deletion bigint, destination uuid, deadline timestamptz)
RETURNS void LANGUAGE plpgsql VOLATILE STRICT SET search_path=pg_catalog AS $release$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.archive_retrieval_attempts a WHERE a.release_ready
            AND a.incarnation=image AND a.deletion_revision=deletion AND a.location #>> '{identity,destination}'=destination::text) THEN
        -- Admissions acquire this same row before adding an attempt or consumer.
        PERFORM 1 FROM hubuum_control.archive_retrieval_capacity WHERE id=1 FOR UPDATE;
        IF deadline<=clock_timestamp() THEN RAISE EXCEPTION 'Archive observation worker expired' USING ERRCODE='55000'; END IF;
        WITH ready AS (
            SELECT a.id FROM hubuum_control.archive_retrieval_attempts a
                WHERE a.release_ready AND a.incarnation=image AND a.deletion_revision=deletion
                AND a.location #>> '{identity,destination}'=destination::text
                AND NOT EXISTS (SELECT 1 FROM hubuum_control.archive_retrieval_consumers c WHERE c.attempt_id=a.id)
                ORDER BY a.id LIMIT 16 FOR UPDATE
        ), removed AS (
            DELETE FROM hubuum_control.archive_retrieval_attempts a USING ready r WHERE r.id=a.id RETURNING a.block_bytes
        ), totals AS (
            SELECT count(*)::integer AS n,coalesce(sum(r.block_bytes),0) AS bytes FROM removed r
        )
        UPDATE hubuum_control.archive_retrieval_capacity c SET attempts=c.attempts-t.n,reserved_bytes=c.reserved_bytes-t.bytes,
            released_attempts=c.released_attempts+t.n,released_bytes=c.released_bytes+t.bytes FROM totals t WHERE c.id=1 AND t.n>0;
    END IF;
END $release$;
REVOKE ALL ON FUNCTION hubuum_control.release_confirmed_retrievals(uuid,bigint,uuid,timestamptz) FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_reconcile_destination_poll(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, deadline timestamptz, destination uuid)
RETURNS TABLE(attempt_id uuid, lease_token uuid, location jsonb, ordinal integer,
              physical_identity bytea, block_bytes integer, ticket bytea)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reap$
BEGIN
    IF hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive observation worker unavailable' USING ERRCODE='55000';
    END IF;
    PERFORM hubuum_control.release_confirmed_retrievals(image,deletion,destination,deadline);
    RETURN QUERY SELECT * FROM public.hubuum_history_archive_claim_destination_poll(
        parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation,deadline,destination);
END $reap$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reconcile_destination_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid) FROM PUBLIC;

-- This record outlives the task and any individual producer. The packed assignment
-- retains the original frame descriptors, authorization evidence and policy clocks.
CREATE TABLE hubuum_control.history_warm_migration_attempts (
    run uuid PRIMARY KEY,
    resource uuid NOT NULL UNIQUE,
    source uuid NOT NULL,
    replacement uuid NOT NULL CHECK (replacement <> source),
    versions uuid[] NOT NULL CHECK (cardinality(versions) BETWEEN 1 AND 1000),
    assignment bytea NOT NULL CHECK (octet_length(assignment) BETWEEN 1 AND 16777216),
    intent bytea NOT NULL CHECK (octet_length(intent) BETWEEN 1 AND 262144),
    intent_digest bytea GENERATED ALWAYS AS (sha256(intent)) STORED,
    task_deadline timestamptz NOT NULL,
    published_generation bigint,
    published_reference jsonb,
    CHECK ((published_reference IS NULL) = (published_generation IS NULL)),
    publication uuid NOT NULL,
    producer uuid NOT NULL
);

CREATE FUNCTION public.hubuum_history_archive_reserve_migration(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, generation bigint, execution_deadline timestamptz,
    task integer, lease uuid, original_run uuid, original_deadline timestamptz, cutoff timestamptz,
    assignment_bytes bytea, intent_bytes bytea) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $reserve$
DECLARE
    work jsonb; encoded jsonb; owner_resource uuid; original_versions uuid[]; commitment bytea;
    prior hubuum_control.history_warm_migration_attempts%ROWTYPE;
BEGIN
    IF octet_length(assignment_bytes) NOT BETWEEN 1 AND 16777216
        OR octet_length(intent_bytes) NOT BETWEEN 1 AND 262144
        OR cutoff > least(original_deadline,execution_deadline)
        OR cutoff <= clock_timestamp()
        OR hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,generation) IS NOT TRUE
        THEN RETURN false; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    IF NOT EXISTS (SELECT FROM public.system_maintenance WHERE id=1 AND state='normal')
        OR public.hubuum_deletion_execution_allowed() IS NOT TRUE THEN RETURN false; END IF;
    work := convert_from(assignment_bytes,'UTF8')::jsonb;
    encoded := convert_from(intent_bytes,'UTF8')::jsonb;
    owner_resource := (work #>> '{selection,window,resource}')::uuid;
    commitment := sha256(convert_to('hubuum/warm-migration-assignment/v1','UTF8')
        || decode('00','hex') || assignment_bytes);
    IF work->'version' IS DISTINCT FROM '4'::jsonb OR work->>'action' IS DISTINCT FROM 'migrate_warm_history'
        OR work #>> '{history,incarnation}' IS DISTINCT FROM image::text
        OR work #>> '{history,deletion_revision}' IS DISTINCT FROM deletion::text
        OR work #>> '{history,authority_revision}' IS DISTINCT FROM history::text
        OR work #>> '{output,image}' IS DISTINCT FROM image::text
        OR (work->>'recheck_at')::timestamptz < cutoff
        OR encoded->'protocol' IS DISTINCT FROM '2'::jsonb
        OR jsonb_typeof(encoded->'filesystem') IS DISTINCT FROM 'object'
        OR encoded->'identity' IS DISTINCT FROM work #> '{output,location}'
        OR encoded #>> '{identity,destination}' IS DISTINCT FROM work #>> '{selection,replacement}'
        OR encoded->'incarnation' IS DISTINCT FROM to_jsonb(ARRAY(SELECT get_byte(uuid_send(image),i) FROM generate_series(0,15) i))
        OR encoded->'operation' IS DISTINCT FROM to_jsonb(ARRAY(SELECT get_byte(uuid_send((encoded #>> '{identity,attempt}')::uuid),i) FROM generate_series(0,15) i))
        OR encoded->'request_commitment' IS DISTINCT FROM to_jsonb(ARRAY(SELECT get_byte(commitment,i) FROM generate_series(0,31) i))
        THEN RETURN false; END IF;
    PERFORM 1 FROM public.tasks t JOIN hubuum_control.task_execution_claims q
        ON q.task_id=t.id AND q.lease_token=t.lease_token
        WHERE t.id=task AND t.lease_token=lease AND q.incarnation=image AND q.revision=deletion
        AND t.logical_identity #>> '{subject,identity,identity}'=original_run::text
        AND t.kind='history_expiry' AND t.status IN ('validating','running')
        AND t.request_payload=work AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL
        AND t.execution_deadline_at AT TIME ZONE 'UTC'=original_deadline
        AND t.lease_expires_at > clock_timestamp() AT TIME ZONE 'UTC' FOR SHARE OF t NOWAIT;
    IF NOT FOUND THEN RETURN false; END IF;
    PERFORM 1 FROM hubuum_control.history_archive_catalogs c WHERE c.resource=owner_resource
        AND c.generation=(work->>'catalog_generation')::bigint FOR SHARE NOWAIT;
    IF NOT FOUND THEN RETURN false; END IF;
    SELECT * INTO prior FROM hubuum_control.history_warm_migration_attempts WHERE resource=owner_resource FOR UPDATE;
    IF FOUND THEN
        IF prior.published_generation IS NOT NULL OR prior.run<>original_run OR prior.assignment<>assignment_bytes OR prior.intent<>intent_bytes
            OR prior.task_deadline<>original_deadline THEN RETURN false; END IF;
        IF (prior.publication,prior.producer)<>(parent,child)
            AND EXISTS (SELECT 1 FROM hubuum_control.history_publication_producers p
                WHERE p.publication_id=prior.publication AND p.id=prior.producer AND NOT p.retired)
            THEN RETURN false; END IF;
        UPDATE hubuum_control.history_warm_migration_attempts SET publication=parent, producer=child
            WHERE run=original_run;
    ELSE
        IF (SELECT count(*)>=256 OR COALESCE(sum(octet_length(assignment)+octet_length(intent)),0)
            + octet_length(assignment_bytes)+octet_length(intent_bytes)>1073741824
            FROM hubuum_control.history_warm_migration_attempts) THEN RETURN false; END IF;
        SELECT array_agg((m #>> '{source,identity,version}')::uuid ORDER BY i) INTO original_versions
            FROM jsonb_array_elements(work->'members') WITH ORDINALITY AS members(m,i);
        INSERT INTO hubuum_control.history_warm_migration_attempts
            (run,resource,source,replacement,versions,assignment,intent,task_deadline,publication,producer)
            VALUES(original_run,owner_resource,(work #>> '{selection,source}')::uuid,
                (work #>> '{selection,replacement}')::uuid,original_versions,assignment_bytes,
                intent_bytes,original_deadline,parent,child);
    END IF;
    IF cutoff <= clock_timestamp() OR NOT EXISTS (SELECT 1 FROM public.tasks t
        WHERE t.id=task AND t.lease_expires_at > clock_timestamp() AT TIME ZONE 'UTC') THEN
        RAISE EXCEPTION 'Migration execution expired before reservation' USING ERRCODE='55000';
    END IF;
    RETURN true;
END $reserve$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_reserve_migration(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,integer,uuid,uuid,timestamptz,timestamptz,bytea,bytea) FROM PUBLIC;

-- A retention purge can remove the old task before its output is reconciled.
-- Preserve that original run's exclusive right to the collection across a restart.
CREATE FUNCTION hubuum_control.check_migration_owner() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $owner$
BEGIN
    IF EXISTS (SELECT FROM hubuum_control.history_warm_migration_attempts m
        WHERE m.resource=(NEW.request_payload #>> '{selection,window,resource}')::uuid
        AND (NEW.logical_identity #>> '{subject,identity,identity}' IS DISTINCT FROM m.run::text
          OR NEW.request_payload IS DISTINCT FROM convert_from(m.assignment,'UTF8')::jsonb)) THEN
        RAISE EXCEPTION 'An unsettled migration still owns this collection' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END $owner$;
REVOKE ALL ON FUNCTION hubuum_control.check_migration_owner() FROM PUBLIC;
CREATE TRIGGER check_migration_owner BEFORE INSERT OR UPDATE OF status,kind,request_payload,logical_identity ON public.tasks
    FOR EACH ROW WHEN (NEW.kind='history_expiry' AND NEW.status IN ('queued','validating','running','waiting')
        AND NEW.request_payload->>'action'='migrate_warm_history')
    EXECUTE FUNCTION hubuum_control.check_migration_owner();

-- Older polls leave the migration source unset and retain their original eligibility.
CREATE OR REPLACE FUNCTION hubuum_schedule_task(worker UUID, supported TEXT[], lease_ms BIGINT) RETURNS INTEGER
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
DECLARE started TIMESTAMPTZ := clock_timestamp(); lock_wait BIGINT; p hubuum_control.task_policy; s hubuum_control.task_scheduler;
    settings JSONB; snapshot JSONB; selected RECORD; rotation TEXT[]; pos INTEGER; promote BOOLEAN; overdue_before TIMESTAMP;
    total_used BIGINT; ordinary_used BIGINT; internal_capable_ordinary BIGINT; ordinary_allowed BOOLEAN; reserved BIGINT;
BEGIN
    IF lease_ms <= 0 OR cardinality(supported) NOT BETWEEN 1 AND 9
        OR cardinality(supported) <> (SELECT count(DISTINCT k) FROM unnest(supported) k)
        OR NOT supported <@ ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query'] THEN
        RAISE EXCEPTION 'Invalid worker registration';
    END IF;
    PERFORM public.hubuum_task_capacity_lock();
    lock_wait := (extract(epoch FROM clock_timestamp()-started)*1000000)::BIGINT;
    SELECT * INTO STRICT p FROM hubuum_control.task_policy WHERE singleton;
    SELECT * INTO STRICT s FROM hubuum_control.task_scheduler WHERE singleton;
    IF EXISTS (SELECT 1 FROM hubuum_control.task_workers w JOIN hubuum_control.task_accounting a
        ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.worker_identity=worker) THEN RETURN NULL; END IF;
    DELETE FROM hubuum_control.task_workers w WHERE (expires_at <= clock_timestamp() OR generation <> p.generation)
        AND NOT EXISTS (SELECT 1 FROM hubuum_control.task_accounting a WHERE a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation);
    INSERT INTO hubuum_control.task_workers(worker_identity,kinds,expires_at,generation,last_lock_wait_us)
        VALUES(worker,supported,clock_timestamp()+lease_ms*interval '1 millisecond',p.generation,
            lock_wait)
        ON CONFLICT(worker_identity) DO UPDATE SET kinds=EXCLUDED.kinds,expires_at=EXCLUDED.expires_at,generation=EXCLUDED.generation,
            task_identity=NULL,lease_token=NULL,last_lock_wait_us=EXCLUDED.last_lock_wait_us;
    -- Register idle workers before returning so reserved capacity still reflects
    -- the live worker population. Read one supported head in tasks_scheduler_queue
    -- order. Unordered EXISTS can scan the heap past an arbitrarily long
    -- prefix of terminal tasks or unsupported kinds.
    IF (SELECT t.id FROM public.tasks t WHERE t.status='queued' AND t.kind=ANY(supported)
        ORDER BY t.kind, coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
            '00000000-0000-0000-0000-000000000000'::UUID), t.created_at, t.id LIMIT 1) IS NULL THEN
        RETURN NULL;
    END IF;
    snapshot := public.hubuum_task_scheduling_snapshot();
    settings := p.policy->'scheduling';
    reserved := (settings->>'internal_reserved_slots')::BIGINT;
    SELECT count(*),count(*) FILTER (WHERE NOT internal) INTO total_used,ordinary_used
        FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL;
    IF total_used >= (snapshot->>'eligible_slots')::BIGINT THEN RETURN NULL; END IF;
    SELECT count(*) INTO internal_capable_ordinary FROM hubuum_control.task_workers w
        JOIN hubuum_control.task_accounting a ON a.task_identity=w.task_identity AND a.lease_token=w.lease_token AND a.generation=p.generation
        WHERE w.expires_at > clock_timestamp() AND w.generation=p.generation AND NOT a.internal AND w.kinds && ARRAY['reindex','schema_validation','history_expiry'];
    ordinary_allowed := snapshot #>> '{mode,mode}' <> 'reserved' OR (
        ordinary_used < (snapshot->>'eligible_slots')::BIGINT-reserved AND
        (NOT supported && ARRAY['reindex','schema_validation','history_expiry'] OR internal_capable_ordinary < (snapshot->>'internal_capable_slots')::BIGINT-reserved));
    SELECT array_agg(kind ORDER BY ordinal,weight_slot) INTO rotation
        FROM unnest(ARRAY['import','export','backup','reindex','remote_call','schema_validation','schema_profiling','history_expiry','archive_query']) WITH ORDINALITY AS kinds(kind,ordinal)
        JOIN jsonb_array_elements(settings->'weights') w ON w->>'kind'=kind
        CROSS JOIN LATERAL generate_series(1,(w->>'weight')::INTEGER) weight_slot;
    pos := s.ordinary_position % cardinality(rotation);
    promote := s.successful_claims+1-s.last_promoted_at >= (settings->>'promotion_interval')::BIGINT;
    overdue_before := (clock_timestamp() AT TIME ZONE 'UTC')-(settings->>'overdue_seconds')::INTEGER*interval '1 second';
    IF promote THEN
        -- The existing status/created_at index proves absence cheaply. A due
        -- promotion must not force every ordinary poll to inspect all heads
        -- while the queue is still young. Eligibility is checked below.
        SELECT coalesce(min(created_at)<=overdue_before,FALSE) INTO promote
            FROM public.tasks WHERE status='queued';
    END IF;
    WITH occupied AS MATERIALIZED (
        SELECT * FROM hubuum_control.task_accounting WHERE generation=p.generation AND lease_token IS NOT NULL
    ), totals AS (SELECT count(*) FILTER (WHERE internal) AS internal,
        count(*) FILTER (WHERE NOT internal) AS ordinary FROM occupied),
    principals AS (SELECT principal_identity,count(*) AS used FROM occupied WHERE NOT internal GROUP BY principal_identity),
    kinds AS (SELECT kind,count(*) AS used FROM occupied GROUP BY kind),
    collections AS (SELECT identity FROM occupied CROSS JOIN LATERAL unnest(collection_identities) identity
        WHERE NOT internal GROUP BY identity HAVING count(*) >= (p.policy #>> '{collection,executing}')::BIGINT),
    distances AS (SELECT kind,min((ordinal-1-pos+cardinality(rotation)) % cardinality(rotation)) AS distance
        FROM unnest(rotation) WITH ORDINALITY AS kinds(kind,ordinal) GROUP BY kind),
    groups AS NOT MATERIALIZED (
        SELECT service.*,d.distance,
            CASE WHEN promote THEN 0 ELSE d.distance END AS lane_distance,
            CASE WHEN promote THEN 0 ELSE service.last_served END AS lane_served
        FROM hubuum_control.task_principal_service service
        JOIN distances d USING(kind) CROSS JOIN totals
        LEFT JOIN principals ON principals.principal_identity=service.principal_identity
        LEFT JOIN kinds ON kinds.kind=service.kind
        JOIN jsonb_array_elements(p.policy->'kinds') limits ON limits->>'kind'=service.kind
        WHERE service.kind=ANY(supported)
        AND coalesce(kinds.used,0) < (limits #>> '{capacity,executing}')::BIGINT
        AND ((service.kind IN ('reindex','schema_validation','history_expiry') AND totals.internal < (p.policy #>> '{internal,executing}')::BIGINT)
            OR (service.kind NOT IN ('reindex','schema_validation','history_expiry') AND ordinary_allowed
                AND totals.ordinary < (p.policy #>> '{deployment,executing}')::BIGINT
                AND coalesce(principals.used,0) < (p.policy #>> '{principal,executing}')::BIGINT))
        ORDER BY lane_distance,lane_served
    ) SELECT candidate.*,g.kind,g.principal_identity AS principal,g.last_served,g.distance,promotion.promoted
    INTO selected FROM groups g CROSS JOIN LATERAL (
            SELECT t.id,t.created_at FROM public.tasks t
            WHERE t.status='queued' AND t.kind=g.kind
                AND hubuum_control.task_row_admission_allowed(t)
                -- A kind advertisement never authorizes reinterpreting a future
                -- payload or checkpoint. Rust validates its complete binding
                -- before this claim transaction can commit.
                AND (t.kind<>'history_expiry' OR (
                    ((t.request_payload->'version'='1'::JSONB
                        AND t.request_payload->>'action'='expire_configured_hot_history'
                        AND NOT t.request_payload ? 'recovery')
                     OR (t.request_payload->'version'='2'::JSONB
                        AND t.request_payload->>'action'='resume_retained_batch'
                        AND jsonb_typeof(t.request_payload->'recovery')='object'))
                    AND (t.task_checkpoint IS NULL OR (
                        t.task_checkpoint::JSONB->>'format'='hubuum.history_expiry'
                        AND t.task_checkpoint::JSONB->'version'='1'::JSONB)))
                    OR (t.kind='history_expiry'
                        AND t.request_payload->'version'='4'::JSONB
                        AND t.request_payload->>'action'='migrate_warm_history'
                        AND nullif(current_setting('hubuum.history_warm_migration_source', TRUE),'')=(t.request_payload #>> '{selection,source}')
                        AND nullif(current_setting('hubuum.history_warm_archive_destination', TRUE),'')=(t.request_payload #>> '{selection,replacement}')
                        AND (t.task_checkpoint IS NULL OR (
                            t.task_checkpoint::JSONB->>'format'='hubuum.warm_migration_published'
                            AND t.task_checkpoint::JSONB->'version'='1'::JSONB)))
                    OR (t.kind='history_expiry'
                        AND nullif(current_setting('hubuum.history_warm_archive_destination', TRUE),'')=(t.request_payload #>> '{sample,destination}')
                        AND t.request_payload->'version'='3'::JSONB
                        AND t.request_payload->>'action'='archive_selected_warm_history'
                        AND (t.task_checkpoint IS NULL OR (
                            t.task_checkpoint::JSONB->>'format'='hubuum.history_archive_published'
                            AND t.task_checkpoint::JSONB->'version'='1'::JSONB))))
                AND coalesce((t.logical_identity #>> '{references,/submitted_by,reference,identity}')::UUID,
                    '00000000-0000-0000-0000-000000000000'::UUID)=g.principal_identity
                -- Keep eligibility as a per-row lookup so LIMIT can stop the
                -- ordered queue index. A join can sort the entire backlog first.
                AND (SELECT a.identity_resolved AND a.lease_token IS NULL
                    AND a.cumulative_input_bytes::NUMERIC+a.resident_input_bytes <= (p.policy->>'cumulative_input_bytes_per_task')::BIGINT
                    AND (a.internal OR NOT EXISTS (SELECT 1 FROM collections c WHERE c.identity=ANY(a.collection_identities)))
                    FROM hubuum_control.task_accounting a WHERE a.task_id=t.id AND a.generation=p.generation)
            ORDER BY t.created_at,t.id FOR UPDATE OF t SKIP LOCKED LIMIT 1
        ) candidate
    CROSS JOIN LATERAL (SELECT promote AND candidate.created_at <= overdue_before AS promoted) promotion
    -- Preserve the sorted group prefix so ordinary claims can stop after the
    -- first eligible service-history tie. Promotion compares every queue head
    -- by age instead: both prefix keys are zero on those turns.
    ORDER BY g.lane_distance,g.lane_served,promotion.promoted DESC,
        CASE WHEN promotion.promoted THEN candidate.created_at END,CASE WHEN promotion.promoted THEN candidate.id END,
        g.distance,g.last_served,candidate.created_at,candidate.id LIMIT 1;
    IF NOT FOUND THEN RETURN NULL; END IF;
    UPDATE hubuum_control.task_scheduler SET successful_claims=successful_claims+1,
        promoted_claims=promoted_claims+CASE WHEN selected.promoted THEN 1 ELSE 0 END,
        last_promoted_at=CASE WHEN selected.promoted THEN successful_claims+1 ELSE last_promoted_at END,
        ordinary_position=CASE WHEN selected.promoted THEN ordinary_position ELSE (pos+selected.distance+1) % cardinality(rotation) END WHERE singleton;
    INSERT INTO hubuum_control.task_principal_service VALUES(selected.kind,selected.principal,s.successful_claims+1)
        ON CONFLICT(kind,principal_identity) DO UPDATE SET last_served=EXCLUDED.last_served;
    UPDATE hubuum_control.task_workers SET last_claim_sequence=s.successful_claims+1,last_claim_promoted=selected.promoted,
        task_identity=(SELECT task_identity FROM hubuum_control.task_accounting WHERE task_id=selected.id AND generation=p.generation)
        WHERE worker_identity=worker;
    RETURN selected.id;
END
$function$;

-- Bind the current reader location to the immutable hot-row retirement. Erasure
-- of that separately protected authorization row also removes its successor.
CREATE TABLE hubuum_control.history_archive_migrated_custody (
    resource uuid NOT NULL, version uuid NOT NULL,
    receipt jsonb NOT NULL CHECK (octet_length(receipt::text)<=4096),
    PRIMARY KEY(resource,version),
    FOREIGN KEY(resource,version) REFERENCES hubuum_control.history_archive_retired_sources(resource_uuid,version_uuid) ON DELETE CASCADE
);
REVOKE ALL ON hubuum_control.history_archive_migrated_custody FROM PUBLIC;

CREATE FUNCTION public.hubuum_history_archive_finish_migration(
    parent uuid, parent_token uuid, child uuid, child_token uuid, runtime uuid, runtime_token uuid,
    image uuid, deletion bigint, history bigint, epoch bigint, execution_deadline timestamptz,
    task integer, lease uuid, original_run uuid, cutoff timestamptz, digest bytea,
    response bytea, reference jsonb, checkpoint text) RETURNS bigint
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $finish$
DECLARE
    held hubuum_control.history_warm_migration_attempts%ROWTYPE;
    work jsonb; selected jsonb; previous jsonb; version_id uuid; origin_record record; new_custody jsonb;
    requested bigint; recorded integer; original_checkpoint text;
BEGIN
    IF cutoff<=clock_timestamp() OR cutoff>execution_deadline OR octet_length(response)<>32
        OR octet_length(digest)<>32 OR octet_length(checkpoint)>8192
        OR hubuum_control.archive_retrieval_poll_worker(parent,parent_token,child,child_token,runtime,runtime_token,image,deletion,history,epoch) IS NOT TRUE
        THEN RETURN NULL; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    SELECT * INTO held FROM hubuum_control.history_warm_migration_attempts m
        WHERE m.run=original_run AND m.publication=parent AND m.producer=child
        AND m.intent_digest=digest AND m.task_deadline>=cutoff FOR UPDATE;
    IF NOT FOUND THEN RETURN NULL; END IF;
    work:=convert_from(held.assignment,'UTF8')::jsonb;
    requested:=(work->>'catalog_generation')::bigint+1;
    SELECT t.task_checkpoint INTO original_checkpoint FROM public.tasks t JOIN hubuum_control.task_execution_claims q
        ON q.task_id=t.id AND q.lease_token=t.lease_token
        WHERE t.id=task AND t.lease_token=lease AND q.incarnation=image AND q.revision=deletion
        AND t.logical_identity #>> '{subject,identity,identity}'=original_run::text
        AND t.kind='history_expiry' AND t.status IN ('validating','running')
        AND t.request_payload=work AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL
        AND t.execution_deadline_at AT TIME ZONE 'UTC'=held.task_deadline
        AND t.lease_expires_at > clock_timestamp() AT TIME ZONE 'UTC' FOR SHARE OF t NOWAIT;
    IF NOT FOUND OR work #>> '{history,incarnation}' IS DISTINCT FROM image::text
        OR work #>> '{history,deletion_revision}' IS DISTINCT FROM deletion::text
        OR work #>> '{history,authority_revision}' IS DISTINCT FROM history::text
        OR cutoff>(work->>'recheck_at')::timestamptz
        OR checkpoint::jsonb IS DISTINCT FROM jsonb_build_object('format','hubuum.warm_migration_published','version',1,
            'data',jsonb_build_object('review',work->'review','source_generation',work->'catalog_generation',
                'location',work #> '{output,location}','members',cardinality(held.versions)))
        OR reference->'identity' IS DISTINCT FROM work #> '{output,location}'
        OR jsonb_typeof(reference->'manifest_digest') IS DISTINCT FROM 'array'
        OR jsonb_array_length(reference->'manifest_digest') IS DISTINCT FROM 32
        OR work #> '{output,publication_commitment}' IS DISTINCT FROM
            to_jsonb(ARRAY(SELECT get_byte(sha256(response),i) FROM generate_series(0,31) i))
        THEN RETURN NULL; END IF;
    IF held.published_generation IS NOT NULL THEN
        IF held.published_reference=reference AND held.published_generation=requested
            AND original_checkpoint::jsonb=checkpoint::jsonb THEN RETURN requested; END IF;
        RETURN NULL;
    END IF;
    -- The complete adapter validates every descriptor against the old catalog
    -- under its lock, writes the new packed or JSON catalog, and retains each
    -- displacement. Only a change in this same transaction may take custody.
    IF original_checkpoint IS NOT NULL OR NOT EXISTS (
        SELECT FROM hubuum_control.history_archive_catalogs c WHERE c.resource=held.resource
          AND c.generation=requested AND c.xmin=pg_current_xact_id()::xid)
        OR NOT EXISTS (SELECT FROM public.system_maintenance WHERE id=1 AND state='normal')
        OR public.hubuum_deletion_execution_allowed() IS NOT TRUE THEN RETURN NULL; END IF;
    FOR selected IN SELECT member->'source' FROM jsonb_array_elements(work->'members') AS m(member) LOOP
        version_id:=(selected #>> '{identity,version}')::uuid;
        previous:=selected->'location';
        IF NOT EXISTS (SELECT FROM hubuum_control.history_archive_reclaimed_pins p
            WHERE p.resource=held.resource AND p.version=version_id AND p.destination=held.source
              AND p.artifact=(previous #>> '{identity,artifact}')::uuid
              AND p.attempt=(previous #>> '{identity,attempt}')::uuid
              AND p.object_version=(previous #>> '{identity,version}')::uuid
              AND previous->'manifest_digest'=to_jsonb(ARRAY(SELECT get_byte(p.manifest_digest,i) FROM generate_series(0,31) i)))
            THEN RAISE EXCEPTION 'Migration lost an original physical location' USING ERRCODE='55000'; END IF;
        SELECT s.publication_id, s.material, s.archive_dataset, h.record,
            jsonb_build_object('identity', h.record #> '{manifest,location}', 'manifest_digest', h.record->'verified_digest') AS original,
            prior.receipt INTO origin_record
            FROM hubuum_control.history_archive_retired_sources s
            JOIN hubuum_control.history_archive_reconciled_handoffs h USING(publication_id)
            LEFT JOIN hubuum_control.history_archive_migrated_custody prior ON prior.resource=s.resource_uuid AND prior.version=s.version_uuid
            WHERE s.resource_uuid=held.resource AND s.version_uuid=version_id FOR SHARE OF s;
        IF FOUND THEN
            IF NOT EXISTS (SELECT FROM hubuum_control.application_control a WHERE a.id=1 AND a.incarnation=image
                    AND a.archive_dataset=origin_record.archive_dataset)
                OR origin_record.material->>'image' IS DISTINCT FROM origin_record.record #>> '{manifest,execution,history,incarnation}'
                OR origin_record.material #> '{primary,authorization,identity}' IS DISTINCT FROM selected->'identity'
                OR origin_record.material #> '{primary,payload_digest}' IS DISTINCT FROM selected->'payload_digest'
                OR (origin_record.material #>> '{primary,valid_from}')::timestamptz IS DISTINCT FROM (selected->>'valid_from')::timestamptz
                OR (origin_record.material #>> '{primary,valid_to}')::timestamptz IS DISTINCT FROM (selected->>'valid_to')::timestamptz
                OR coalesce(origin_record.receipt->'location',origin_record.original) IS DISTINCT FROM previous
                OR (origin_record.receipt IS NOT NULL AND (origin_record.receipt->'original' IS DISTINCT FROM origin_record.original
                    OR (origin_record.receipt->>'generation')::bigint>=requested))
                THEN RAISE EXCEPTION 'Retired archive source differs from its original handoff' USING ERRCODE='55000'; END IF;
            new_custody:=jsonb_build_object('publication',origin_record.publication_id, 'identity',selected->'identity',
                'original',origin_record.original,'location',reference,'generation',requested,'run',original_run);
            INSERT INTO hubuum_control.history_archive_migrated_custody(resource,version,receipt) VALUES(held.resource,version_id,new_custody)
                ON CONFLICT (resource,version) DO UPDATE SET receipt=EXCLUDED.receipt;
        END IF;
    END LOOP;
    UPDATE hubuum_control.history_warm_migration_attempts SET published_reference=reference,published_generation=requested WHERE run=original_run;
    UPDATE public.tasks t SET task_checkpoint=checkpoint WHERE t.id=task AND t.lease_token=lease AND t.cancel_requested_at IS NULL
        AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC' AND clock_timestamp()<cutoff;
    GET DIAGNOSTICS recorded=ROW_COUNT;
    IF recorded<>1 THEN RAISE EXCEPTION 'Migration lease expired during catalog handoff' USING ERRCODE='55000'; END IF;
    RETURN requested;
END $finish$;
REVOKE ALL ON FUNCTION public.hubuum_history_archive_finish_migration(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,integer,uuid,uuid,timestamptz,bytea,bytea,jsonb,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.hubuum_history_archive_retired_source(
    subject uuid, version uuid, registration uuid, ownership uuid, image uuid, revision bigint
) RETURNS TABLE(source jsonb, handoff jsonb, retired_dataset uuid, active_dataset uuid)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $function$
BEGIN
    IF public.hubuum_archive_history_entry(registration,ownership,image,revision) IS NOT TRUE
        OR public.hubuum_history_archive_resource_available(subject) IS NOT TRUE THEN RETURN; END IF;
    RETURN QUERY
    SELECT s.material, jsonb_build_object(
        'original_image', h.record #>> '{manifest,execution,history,incarnation}',
        'publication', h.publication_id, 'identity', h.record #> '{manifest,identity}',
        'valid_from', h.record #> '{manifest,valid_from}', 'valid_to', h.record #> '{manifest,valid_to}',
        'generation', h.record->'generation', 'authorization_digest', h.record #> '{manifest,authorization_digest}',
        'location', jsonb_build_object('identity',h.record #> '{manifest,location}','manifest_digest',h.record->'verified_digest')
    ) || CASE WHEN m.receipt IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('migration',m.receipt) END,
        s.archive_dataset, a.archive_dataset
    FROM hubuum_control.history_archive_retired_sources s
    JOIN hubuum_control.application_control a ON a.id=1 AND a.incarnation=image AND a.archive_dataset=s.archive_dataset
    JOIN hubuum_control.history_archive_source_retirements t USING(publication_id,removal_xid)
    JOIN hubuum_control.history_archive_reconciled_handoffs h USING(publication_id)
    LEFT JOIN hubuum_control.history_archive_migrated_custody m ON m.resource=s.resource_uuid AND m.version=s.version_uuid
    JOIN public.collections c ON c.id=(s.material #>> '{primary,authorization,collection}')::integer
        AND c.logical_identity #>> '{subject,identity,identity}'=subject::text
    WHERE s.resource_uuid=subject AND s.version_uuid=hubuum_history_archive_retired_source.version
      AND s.material->>'image'=h.record #>> '{manifest,execution,history,incarnation}'
      AND h.record #> '{manifest,identity}' = s.material #> '{primary,authorization,identity}'
      AND (h.record->>'generation')::numeric = (h.record #>> '{manifest,generation}')::numeric + 1
      AND (
          (h.live_receipt IS NOT NULL AND h.record->>'live_producer' = h.record #>> '{manifest,execution,child}')
          OR (h.live_receipt IS NULL AND h.record #>> '{recovery,incarnation}' <> h.record #>> '{manifest,execution,history,incarnation}')
      )
      AND NOT EXISTS (
          SELECT 1 FROM public.collections_history v
          WHERE v.logical_identity #>> '{subject,identity,identity}'=subject::text AND (
              v.logical_identity #>> '{subject,version}'=hubuum_history_archive_retired_source.version::text OR (
                  v.valid_from < (s.material #>> '{primary,valid_to}')::timestamptz AND
                  (v.valid_to IS NULL OR (s.material #>> '{primary,valid_from}')::timestamptz < v.valid_to))));
END
$function$;

-- A new worker can recover the original clock before any new execution
-- admission. Only the worker that actually claimed this task can read the
-- receipt, including when the restored queue predates its first attempt.
CREATE FUNCTION public.hubuum_history_warm_migration_continuation(task_number integer, worker_lease uuid)
RETURNS TABLE(deadline timestamptz, generation bigint, reference jsonb)
LANGUAGE sql VOLATILE STRICT SECURITY DEFINER SET search_path=pg_catalog AS $resume$
    SELECT m.task_deadline,m.published_generation,m.published_reference
    FROM public.tasks t JOIN hubuum_control.history_warm_migration_attempts m
        ON m.run=(t.logical_identity #>> '{subject,identity,identity}')::uuid
        AND convert_from(m.assignment,'UTF8')::jsonb=t.request_payload
    WHERE t.id=task_number AND t.kind='history_expiry' AND t.status='validating'
        AND t.lease_token=worker_lease AND t.lease_expires_at>clock_timestamp() AT TIME ZONE 'UTC'
        AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL;
$resume$;
REVOKE ALL ON FUNCTION public.hubuum_history_warm_migration_continuation(integer,uuid) FROM PUBLIC;
-- End lifecycle_audit_and_retrieval_accounting

-- Begin lifecycle_delivery_capacity
-- A NULL collection is the system scope. The UUID is an incarnation, never
-- a reusable integer or a configuration revision. No transport payloads here.
CREATE TABLE lifecycle_delivery_slots (
    subscription_uuid uuid PRIMARY KEY,
    collection_uuid uuid,
    gap_seconds integer NOT NULL CHECK (gap_seconds > 0),
    retire_at timestamptz,
    gap_revision bigint NOT NULL DEFAULT 0 CHECK (gap_revision >= 0),
    omitted bigint DEFAULT 0 CHECK (omitted BETWEEN 0 AND 9007199254740991),
    first_observed timestamptz,
    last_observed timestamptz,
    gap_until timestamptz,
    CHECK ((gap_revision = 0 AND omitted IS NOT DISTINCT FROM 0 AND
            first_observed IS NULL AND last_observed IS NULL AND gap_until IS NULL)
        OR (gap_revision > 0 AND (omitted IS NULL OR omitted > 0) AND
            first_observed IS NOT NULL AND last_observed IS NOT NULL AND gap_until IS NOT NULL AND
            first_observed <= last_observed AND last_observed < gap_until))
);
CREATE INDEX lifecycle_slots_by_scope ON lifecycle_delivery_slots (collection_uuid, subscription_uuid)
    WHERE retire_at IS NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX lifecycle_slots_by_expiry ON lifecycle_delivery_slots (retire_at)
    WHERE retire_at IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- One row is one fixed 8192-byte reservation. Both charges end on DELETE.
CREATE TABLE lifecycle_delivery_reservations (
    event_uuid uuid NOT NULL REFERENCES events(event_id) ON DELETE RESTRICT,
    subscription_uuid uuid NOT NULL REFERENCES lifecycle_delivery_slots(subscription_uuid) ON DELETE RESTRICT,
    visibility_seconds integer NOT NULL CHECK (visibility_seconds > 0),
    purge_after timestamptz,
    PRIMARY KEY (event_uuid, subscription_uuid)
);
CREATE INDEX lifecycle_reservations_by_slot ON lifecycle_delivery_reservations (subscription_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX lifecycle_reservations_by_expiry ON lifecycle_delivery_reservations (purge_after)
    WHERE purge_after IS NOT NULL; -- hubuum-compat: bounded-transactional-index
-- End lifecycle_delivery_capacity

-- Begin lifecycle_gap_acknowledgement
-- One opaque review token per subscription slot. Acknowledgement never creates
-- another slot or extends its visibility. The receipt survives later omissions.
ALTER TABLE lifecycle_delivery_slots
    ADD COLUMN gap_id uuid NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN source_generation uuid NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN acknowledged_revision bigint,
    ADD COLUMN acknowledged_configuration bigint,
    ADD COLUMN acknowledged_generation uuid,
    ADD COLUMN acknowledged_actor uuid,
    ADD CONSTRAINT lifecycle_acknowledgement_complete CHECK (
        num_nonnulls(acknowledged_revision, acknowledged_configuration,
            acknowledged_generation, acknowledged_actor) = 0 OR (
        num_nonnulls(acknowledged_revision, acknowledged_configuration,
            acknowledged_generation, acknowledged_actor) = 4 AND
        acknowledged_revision BETWEEN 1 AND gap_revision - 1 AND
        acknowledged_configuration > 0
    )) NOT VALID;
ALTER TABLE lifecycle_delivery_slots VALIDATE CONSTRAINT lifecycle_acknowledgement_complete;
-- End lifecycle_gap_acknowledgement
