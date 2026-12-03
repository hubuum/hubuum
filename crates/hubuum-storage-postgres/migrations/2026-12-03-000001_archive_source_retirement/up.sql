SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';

-- The staged projection supplies the cutoff checked again by the native DELETE.
-- Bind it to the original worker's evidence even for an older runtime.
CREATE FUNCTION hubuum_control.guard_archive_retirement_window()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $function$
DECLARE
    handoff jsonb;
    task_deadline timestamptz;
    cutoff timestamptz;
    reviewed timestamptz := (NEW.material->>'selected_at')::timestamptz;
    recheck timestamptz := (NEW.material->>'recheck_at')::timestamptz;
BEGIN
    SELECT h.record INTO STRICT handoff
        FROM hubuum_control.history_archive_reconciled_handoffs h
        WHERE h.publication_id = NEW.publication_id;
    IF handoff #>> '{manifest,movement}' IS NULL THEN RETURN NEW; END IF;

    task_deadline := (handoff #>> '{manifest,movement,task_deadline}')::timestamptz;
    cutoff := least(task_deadline, (handoff #>> '{manifest,execution,deadline}')::timestamptz,
                    (handoff #>> '{manifest,available_until}')::timestamptz);
    IF task_deadline IS NULL
        OR (reviewed >= (handoff->>'reconciled_at')::timestamptz
            AND reviewed < recheck AND recheck <= cutoff AND clock_timestamp() < recheck) IS NOT TRUE THEN
        RAISE EXCEPTION 'Archive retirement requires a current review within the original movement window'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;
REVOKE ALL ON FUNCTION hubuum_control.guard_archive_retirement_window() FROM PUBLIC;
CREATE TRIGGER guard_archive_retirement_window BEFORE INSERT ON hubuum_control.history_archive_retired_sources
    FOR EACH ROW EXECUTE FUNCTION hubuum_control.guard_archive_retirement_window();
