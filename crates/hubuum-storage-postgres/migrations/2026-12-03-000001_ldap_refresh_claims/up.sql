SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE TABLE ldap_refresh_claims (
    principal_id INTEGER PRIMARY KEY REFERENCES principals(id) ON DELETE CASCADE,
    owner UUID NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);
