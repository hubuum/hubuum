-- These indexes can be rebuilt from the surviving protected authority.
DROP FUNCTION public.hubuum_read_erasure_audit_member(UUID);
DROP TRIGGER sync_erasure_audit_members ON hubuum_control.deletion_authority;
DROP FUNCTION hubuum_control.sync_erasure_audit_members();
DROP FUNCTION hubuum_control.erasure_audit_members_for(JSONB);
DROP TABLE hubuum_control.erasure_audit_members;
