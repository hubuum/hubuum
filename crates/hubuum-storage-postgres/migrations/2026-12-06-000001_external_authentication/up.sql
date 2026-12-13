SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE credential_approvals DROP CONSTRAINT credential_approvals_operation_check; -- hubuum-compat: reviewed-offline-drop
ALTER TABLE credential_approvals ADD CONSTRAINT credential_approvals_operation_check
    CHECK (operation IN ('create_token', 'renew_token', 'create_user', 'update_user',
                         'import_credentials', 'confirm_restore', 'activate_security_candidate')) NOT VALID;
ALTER TABLE credential_approvals VALIDATE CONSTRAINT credential_approvals_operation_check;

ALTER TABLE credential_approvals ADD COLUMN security_candidate_id UUID;
ALTER TABLE credential_approvals ADD CONSTRAINT credential_approvals_security_candidate_check
    CHECK ((operation = 'activate_security_candidate') = (security_candidate_id IS NOT NULL)
           AND security_candidate_id IS DISTINCT FROM '00000000-0000-0000-0000-000000000000'::uuid) NOT VALID;
ALTER TABLE credential_approvals VALIDATE CONSTRAINT credential_approvals_security_candidate_check;

-- Ephemeral, installation-local authority. Never include it in logical backups.
CREATE TABLE security_candidates (
    id UUID PRIMARY KEY,
    actor_id INTEGER NOT NULL CHECK (actor_id > 0),
    token_id INTEGER NOT NULL CHECK (token_id > 0),
    expires_at TIMESTAMPTZ NOT NULL,
    document JSONB NOT NULL CHECK (jsonb_typeof(document) = 'object'),
    CHECK (document->>'id' = id::text),
    CHECK ((document->'owner'->>'actor_id')::integer = actor_id),
    CHECK ((document->'owner'->>'token_id')::integer = token_id),
    CHECK (document->>'group' IN ('authentication', 'authorization')),
    CHECK (jsonb_typeof(document->'checks') = 'array'),
    CHECK (jsonb_array_length(document->'checks') BETWEEN 1 AND 128)
);
-- Both indexes are built on the new, empty installation-local table.
CREATE INDEX security_candidates_expiry ON security_candidates (expires_at); -- hubuum-compat: bounded-transactional-index
CREATE INDEX security_candidates_actor ON security_candidates (actor_id); -- hubuum-compat: bounded-transactional-index

-- These bindings belong to the installation, like runtime configuration, and
-- survive removal of a provider and logical restoration of application data.
CREATE TABLE authentication_provider_bindings (
    name TEXT PRIMARY KEY CHECK (length(name) BETWEEN 1 AND 255 AND name <> 'local'),
    provider_id UUID NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK (kind IN ('ldap', 'oidc', 'oauth')),
    namespace TEXT NOT NULL CHECK (length(namespace) BETWEEN 1 AND 8192)
);

CREATE FUNCTION hubuum_preserve_provider_identity_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' OR OLD.name IS DISTINCT FROM NEW.name
       OR OLD.provider_id IS DISTINCT FROM NEW.provider_id
       OR OLD.kind IS DISTINCT FROM NEW.kind
       OR OLD.namespace IS DISTINCT FROM NEW.namespace THEN
        RAISE EXCEPTION 'Authentication provider identity bindings are immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER authentication_provider_binding_immutable
    BEFORE UPDATE OR DELETE ON authentication_provider_bindings
    FOR EACH ROW EXECUTE FUNCTION hubuum_preserve_provider_identity_binding();

-- Short-lived installation-local authority, excluded from logical backups.
CREATE TABLE auth_interactions (
    id UUID PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    client_id TEXT NOT NULL CHECK (client_id ~ '^[A-Za-z0-9._:-]{1,128}$'),
    actor_id INTEGER CHECK (actor_id > 0),
    user_code_digest TEXT UNIQUE CHECK (user_code_digest ~ '^[a-f0-9]{64}$'),
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    retain_until TIMESTAMPTZ NOT NULL,
    document JSONB NOT NULL CHECK (jsonb_typeof(document) = 'object'),
    active_until TIMESTAMPTZ,
    CONSTRAINT auth_interactions_document_check1 CHECK (pg_column_size(document) <= 524288 OR (
        (document#>>'{lifecycle,binding,authority,purpose}' = 'provider_verification') IS TRUE
        AND (jsonb_typeof(document#>'{lifecycle,phase,verification,groups}') = 'array') IS TRUE
        AND pg_column_size(document #- '{lifecycle,phase,verification,groups}') <= 524288
        AND pg_column_size(document) <= 1048576
    )),
    CHECK (expires_at > created_at AND expires_at <= created_at + interval '600 seconds'),
    CHECK (retain_until >= expires_at AND retain_until <= expires_at + interval '3600 seconds'),
    CHECK ((document#>>'{lifecycle,binding,id}' = id::text) IS TRUE),
    CHECK ((document#>>'{lifecycle,binding,client}' = client_id) IS TRUE),
    CHECK (((document#>>'{lifecycle,created_at}')::timestamptz = created_at) IS TRUE),
    CHECK (((document#>>'{lifecycle,expires_at}')::timestamptz = expires_at) IS TRUE),
    CHECK ((document#>>'{lifecycle,binding,authority,actor,principal_id}')::integer IS NOT DISTINCT FROM actor_id),
    CHECK (document->>'user_code' IS NOT DISTINCT FROM user_code_digest),
    CHECK ((document->>'redemption' ~ '^[a-f0-9]{64}$') IS TRUE),
    CHECK ((document#>>'{lifecycle,phase,state}' IN (
        'pending','authenticating','awaiting_approval','ready','denied',
        'expired','cancelled','session_consumed','approval_consumed',
        'verification_consumed','failed'
    )) IS TRUE)
);
CREATE INDEX auth_interactions_expiry ON auth_interactions (retain_until,id); -- hubuum-compat: bounded-transactional-index
CREATE INDEX auth_interactions_client ON auth_interactions (client_id,expires_at); -- hubuum-compat: bounded-transactional-index
CREATE INDEX auth_interactions_actor ON auth_interactions (actor_id,expires_at); -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION hubuum_preserve_terminal_auth_interaction() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.document#>>'{lifecycle,phase,state}' IN (
        'denied','expired','cancelled','session_consumed',
        'approval_consumed','verification_consumed','failed'
    ) AND NEW.document IS DISTINCT FROM OLD.document THEN
        RAISE EXCEPTION 'Terminal authentication interactions cannot be reopened';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER auth_interaction_terminal
    BEFORE UPDATE ON auth_interactions
    FOR EACH ROW EXECUTE FUNCTION hubuum_preserve_terminal_auth_interaction();

-- Admission and cleanup run concurrently. Count retained rows, including
-- terminal interactions, in the same transaction as every insertion/deletion.
CREATE TABLE auth_interaction_capacity (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    retained BIGINT NOT NULL CHECK (retained BETWEEN 0 AND 65536)
);
INSERT INTO auth_interaction_capacity (singleton, retained) VALUES (true, 0);

CREATE FUNCTION hubuum_count_auth_interactions() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    delta BIGINT;
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        UPDATE auth_interaction_capacity SET retained = 0;
        RETURN NULL;
    ELSIF TG_OP = 'INSERT' THEN
        SELECT count(*) INTO delta FROM inserted;
    ELSE
        SELECT -count(*) INTO delta FROM deleted;
    END IF;
    IF delta <> 0 THEN
        UPDATE auth_interaction_capacity SET retained = retained + delta;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER auth_interactions_count_insert AFTER INSERT ON auth_interactions
    REFERENCING NEW TABLE AS inserted FOR EACH STATEMENT EXECUTE FUNCTION hubuum_count_auth_interactions();
CREATE TRIGGER auth_interactions_count_delete AFTER DELETE ON auth_interactions
    REFERENCING OLD TABLE AS deleted FOR EACH STATEMENT EXECUTE FUNCTION hubuum_count_auth_interactions();
CREATE TRIGGER auth_interactions_count_truncate AFTER TRUNCATE ON auth_interactions
    FOR EACH STATEMENT EXECUTE FUNCTION hubuum_count_auth_interactions();

CREATE FUNCTION hubuum_index_auth_interaction_deadline() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.active_until := CASE
        WHEN NEW.document#>>'{lifecycle,phase,state}' IN ('pending','ready','awaiting_approval') THEN NEW.expires_at
        WHEN NEW.document#>>'{lifecycle,phase,state}' = 'authenticating' THEN
            LEAST(NEW.expires_at, (NEW.document#>>'{lifecycle,phase,deadline}')::timestamptz)
        END;
    RETURN NEW;
END;
$$;
CREATE TRIGGER auth_interactions_index_deadline BEFORE INSERT OR UPDATE ON auth_interactions
    FOR EACH ROW EXECUTE FUNCTION hubuum_index_auth_interaction_deadline();
CREATE INDEX auth_interactions_active_until ON auth_interactions(active_until) INCLUDE (created_at, client_id, actor_id)
    WHERE active_until IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- Installation-local credentials never enter portable backup documents.
CREATE TABLE auth_upstream_credentials (
    session_id UUID PRIMARY KEY,
    principal_id INTEGER NOT NULL REFERENCES principals(id) ON DELETE CASCADE,
    provider_id UUID NOT NULL REFERENCES authentication_provider_bindings(provider_id),
    revision BIGINT NOT NULL CHECK (revision > 0),
    document JSONB NOT NULL CHECK (jsonb_typeof(document) = 'object'),
    FOREIGN KEY (session_id, principal_id) REFERENCES auth_sessions(id, principal_id) ON DELETE CASCADE,
    CHECK (pg_column_size(document) <= 262144),
    CHECK ((document->>'session' = session_id::text) IS TRUE),
    CHECK (((document->>'principal')::integer = principal_id) IS TRUE),
    CHECK ((document#>>'{binding,provider}' = provider_id::text) IS TRUE),
    CHECK (((document#>>'{binding,revision}')::bigint = revision) IS TRUE)
);
CREATE INDEX auth_upstream_principal ON auth_upstream_credentials(principal_id, session_id); -- hubuum-compat: bounded-transactional-index

CREATE FUNCTION hubuum_destroy_upstream_session_credentials() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.revoked_at IS NOT NULL THEN
        DELETE FROM auth_upstream_credentials WHERE session_id = NEW.id;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER auth_upstream_session_revoked AFTER UPDATE OF revoked_at ON auth_sessions
    FOR EACH ROW EXECUTE FUNCTION hubuum_destroy_upstream_session_credentials();

CREATE FUNCTION hubuum_destroy_changed_upstream_credentials() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.setting_group = 'authentication' AND NEW.revision IS DISTINCT FROM OLD.revision THEN
        -- Activation advances only credentials whose complete provider definition is unchanged.
        DELETE FROM auth_upstream_credentials
        WHERE (document->>'current_revision')::bigint IS DISTINCT FROM NEW.revision;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER auth_upstream_configuration_changed AFTER UPDATE ON runtime_settings
    FOR EACH ROW EXECUTE FUNCTION hubuum_destroy_changed_upstream_credentials();

CREATE FUNCTION hubuum_clear_provider_memberships(scopes TEXT[]) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    -- Match manual assignment's lock order before deciding which memberships
    -- lose their final source. The FK cascades deletes to the removed sources.
    PERFORM m.principal_id FROM group_memberships m
    WHERE EXISTS (SELECT FROM group_membership_sources s JOIN identity_scopes i ON i.id=s.source_scope_id
        WHERE (s.principal_id,s.group_id)=(m.principal_id,m.group_id) AND s.source='external' AND i.name=ANY(scopes))
    ORDER BY m.principal_id,m.group_id FOR UPDATE;
    DELETE FROM group_memberships m USING group_membership_sources s, identity_scopes i
    WHERE (s.principal_id,s.group_id)=(m.principal_id,m.group_id) AND i.id=s.source_scope_id
        AND s.source='external' AND i.name=ANY(scopes)
        AND NOT EXISTS (SELECT FROM group_membership_sources other JOIN identity_scopes oi ON oi.id=other.source_scope_id
            WHERE (other.principal_id,other.group_id)=(m.principal_id,m.group_id)
                AND (other.source<>'external' OR oi.name<>ALL(scopes)));
    DELETE FROM group_membership_sources s USING identity_scopes i
    WHERE i.id=s.source_scope_id AND s.source='external' AND i.name=ANY(scopes);
END;
$$;

CREATE TABLE ldap_refresh_claims (
    principal_id INTEGER PRIMARY KEY REFERENCES principals(id) ON DELETE CASCADE,
    owner UUID NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);

SET LOCAL statement_timeout = '120s';

-- Older writers used the revoking transaction's start time. For a retained
-- token with an inverted timestamp, issuance is the earliest valid revocation.
UPDATE tokens SET revoked_at = issued WHERE revoked_at < issued;

ALTER TABLE tokens ADD CONSTRAINT tokens_revocation_after_issuance
    CHECK (revoked_at >= issued) NOT VALID;
ALTER TABLE tokens VALIDATE CONSTRAINT tokens_revocation_after_issuance;
