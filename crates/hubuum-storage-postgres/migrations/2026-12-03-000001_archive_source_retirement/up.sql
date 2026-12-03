SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';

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
