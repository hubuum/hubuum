SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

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
