SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

DO $check$
BEGIN
    IF EXISTS (SELECT 1 FROM hubuum_control.archive_retrieval_capacity WHERE released_attempts<>0 OR released_bytes<>0) THEN
        RAISE EXCEPTION 'Downgrade would discard cumulative physical retrieval accounting';
    END IF;
END $check$;
DROP FUNCTION public.hubuum_history_archive_reconcile_destination_poll(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid);
DROP FUNCTION hubuum_control.release_confirmed_retrievals(uuid,bigint,uuid,timestamptz);
DROP TRIGGER record_archive_retrieval_settlement ON hubuum_control.archive_retrieval_attempts;
DROP FUNCTION hubuum_control.record_archive_retrieval_settlement();
DROP FUNCTION public.hubuum_history_archive_confirm_dispatch(uuid,uuid,uuid,uuid,uuid,uuid,uuid,bigint,bigint,bigint,timestamptz,uuid,bytea,jsonb,integer,integer,bytea,text,timestamptz);
DROP FUNCTION public.hubuum_history_archive_reserve_dispatch(uuid,uuid,jsonb,integer,bytea,integer,bytea,uuid,uuid,uuid,uuid,uuid,uuid);
ALTER TABLE hubuum_control.archive_retrieval_capacity DROP COLUMN released_bytes, DROP COLUMN released_attempts;
ALTER TABLE hubuum_control.archive_retrieval_attempts DROP COLUMN release_ready, DROP COLUMN latest_copy_until,
    DROP COLUMN dispatch_confirmed, DROP COLUMN dispatch_owner;

DROP FUNCTION public.hubuum_aggregate_source_work(integer[]);
DROP TRIGGER record_object_aggregate_size ON public.hubuumobject;
DROP FUNCTION hubuum_control.record_object_aggregate_size();
DROP FUNCTION hubuum_control.object_aggregate_size(text,text,jsonb);
DROP TABLE hubuum_control.object_aggregate_sizes;

DROP FUNCTION public.hubuum_audit_event_source_bytes(bigint,boolean);
DROP TRIGGER capture_audit_event_sizes ON public.events;
DROP FUNCTION hubuum_control.capture_audit_event_sizes();
DROP FUNCTION hubuum_control.audit_event_sizes(public.events);
DROP TABLE hubuum_control.audit_event_sizes;

DROP FUNCTION public.hubuum_lifecycle_member_events(UUID,UUID,INTEGER[],BOOLEAN);
DROP FUNCTION hubuum_control.history_audit_identity(UUID,TEXT);
DROP INDEX hubuum_control.movement_member_audit_version;
DROP INDEX hubuum_control.movement_member_audit_resource;
DROP INDEX hubuum_control.erasure_member_audit_version;
DROP INDEX hubuum_control.expiry_member_audit_version;
DROP INDEX hubuum_control.expiry_member_audit_resource;
