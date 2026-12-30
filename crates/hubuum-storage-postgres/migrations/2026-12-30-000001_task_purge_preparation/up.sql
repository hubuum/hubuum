SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE OR REPLACE FUNCTION public.hubuum_task_purge_prepare(batch UUID, scope TEXT, max_tasks INTEGER)
RETURNS JSONB LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE c hubuum_control.task_retention_control; candidate RECORD; selected UUID[] := '{}';
    identity UUID; policy BIGINT; cutoff TIMESTAMPTZ := clock_timestamp(); ticket JSONB; decision JSONB;
    probe RECORD; pinned INTEGER := 0;
    bytes INTEGER; pending INTEGER; batches INTEGER;
BEGIN
    IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'Task purge requires READ COMMITTED' USING ERRCODE='25001'; END IF;
    IF scope IS NULL OR scope NOT IN ('task_details','expired_outputs')
       OR max_tasks IS NULL OR max_tasks NOT BETWEEN 1 AND 64 OR batch IS NULL
       OR batch='00000000-0000-0000-0000-000000000000' THEN RAISE EXCEPTION 'Invalid bounded task purge request' USING ERRCODE='22023'; END IF;
    PERFORM public.hubuum_task_retention_lock();
    SELECT * INTO STRICT c FROM hubuum_control.task_retention_control WHERE id=1;
    IF c.activation->>'state'<>'protected' THEN RAISE EXCEPTION 'Task retention is not activated'; END IF;
    PERFORM public.hubuum_task_capacity_lock();
    -- PostgreSQL can evaluate a volatile blocker before cheaper filters
    -- or a sort. Walk the eligible IDs in order and skip existing targets
    -- before checking blockers. A held task must not consume a slot.
    FOR probe IN
        SELECT t.id, t.ctid AS row_version,
            t.logical_identity #>> '{subject,identity,identity}' AS task_key
        FROM public.tasks t
        WHERE t.status IN ('succeeded','failed','partially_succeeded','cancelled')
        AND t.finished_at IS NOT NULL
        AND t.logical_identity #>> '{subject,identity,state}'='known'
        AND ((scope='task_details' AND t.detail_expires_at<=cutoff AT TIME ZONE 'UTC')
          OR (scope='expired_outputs' AND (
             EXISTS (SELECT 1 FROM public.export_task_outputs WHERE task_id=t.id AND output_expires_at<=cutoff AT TIME ZONE 'UTC')
             OR EXISTS (SELECT 1 FROM public.backup_task_outputs WHERE task_id=t.id AND output_expires_at<=cutoff AT TIME ZONE 'UTC')
             OR EXISTS (SELECT 1 FROM public.schema_profile_outputs WHERE task_id=t.id AND output_expires_at<=cutoff AT TIME ZONE 'UTC')
             OR EXISTS (SELECT 1 FROM public.artifact_task_owners o JOIN public.artifact_attempts a USING(artifact_id)
                 WHERE o.task_identity=(t.logical_identity #>> '{subject,identity,identity}')::uuid
                 AND (a.state<>'published' OR o.output_expires_at<=cutoff)))))
        ORDER BY t.id
    LOOP
        EXIT WHEN pinned >= max_tasks;
        identity:=probe.task_key::uuid;
        IF EXISTS (SELECT 1 FROM hubuum_control.task_purge_targets p
            WHERE p.task_identity=identity AND p.scope=$2) THEN CONTINUE; END IF;
        IF public.hubuum_task_purge_block(identity,scope,cutoff) IS NOT NULL THEN CONTINUE; END IF;
        -- Use ctid only within this transaction to pin the version that
        -- matched the cutoff. Leave a replaced row for the next pass.
        -- Only the stable identity goes in the manifest.
        SELECT t.id, t.retention_policy_revision INTO candidate FROM public.tasks t
            WHERE t.id=probe.id AND t.ctid=probe.row_version
              AND t.logical_identity #>> '{subject,identity,identity}'=probe.task_key
            FOR UPDATE OF t;
        IF NOT FOUND THEN CONTINUE; END IF;
        -- As with LIMIT ... FOR UPDATE, count even a successful pin that
        -- later fails the child or policy recheck.
        pinned:=pinned+1;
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
