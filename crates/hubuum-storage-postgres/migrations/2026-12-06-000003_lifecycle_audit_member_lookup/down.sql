SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

DROP FUNCTION public.hubuum_lifecycle_member_events(UUID,UUID,INTEGER[],BOOLEAN);
DROP FUNCTION hubuum_control.history_audit_identity(UUID,TEXT);
DROP INDEX hubuum_control.movement_member_audit_version;
DROP INDEX hubuum_control.movement_member_audit_resource;
DROP INDEX hubuum_control.erasure_member_audit_version;
DROP INDEX hubuum_control.expiry_member_audit_version;
DROP INDEX hubuum_control.expiry_member_audit_resource;
