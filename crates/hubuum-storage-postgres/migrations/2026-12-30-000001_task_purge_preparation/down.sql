SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE OR REPLACE FUNCTION public.hubuum_task_purge_prepare(batch UUID, scope TEXT, max_tasks INTEGER)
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
