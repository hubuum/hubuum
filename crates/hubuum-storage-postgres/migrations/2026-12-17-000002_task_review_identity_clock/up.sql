SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The task review trigger on main and the project's identity backfill both
-- preserve historical timestamps. Restrict restore mode to the table owner.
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
