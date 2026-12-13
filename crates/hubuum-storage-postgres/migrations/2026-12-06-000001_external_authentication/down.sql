SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- Retained approval evidence intentionally prevents downgrade after first use.
ALTER TABLE credential_approvals DROP CONSTRAINT credential_approvals_operation_check;
ALTER TABLE credential_approvals ADD CONSTRAINT credential_approvals_operation_check
    CHECK (operation IN ('create_token', 'renew_token', 'create_user', 'update_user',
                         'import_credentials', 'confirm_restore'));
ALTER TABLE credential_approvals DROP COLUMN security_candidate_id;

ALTER TABLE tokens DROP CONSTRAINT tokens_revocation_after_issuance;

DROP TABLE ldap_refresh_claims;

DROP TRIGGER auth_upstream_configuration_changed ON runtime_settings;
DROP FUNCTION hubuum_destroy_changed_upstream_credentials();
DROP TRIGGER auth_upstream_session_revoked ON auth_sessions;
DROP FUNCTION hubuum_destroy_upstream_session_credentials();
DROP TABLE auth_upstream_credentials;

DROP FUNCTION hubuum_clear_provider_memberships(TEXT[]);

DROP TABLE auth_interactions;
DROP FUNCTION hubuum_preserve_terminal_auth_interaction();

DROP FUNCTION hubuum_index_auth_interaction_deadline();
DROP FUNCTION hubuum_count_auth_interactions();
DROP TABLE auth_interaction_capacity;

DROP TABLE security_candidates;
DROP TABLE authentication_provider_bindings;
DROP FUNCTION hubuum_preserve_provider_identity_binding();
