# Authentication upgrade and security

Stop all API and worker replicas and back up the database and deployment
configuration before applying the external authentication migration. Plan for
provider verification and check the settings below before reopening sign-in.

## Upgrade an existing installation

The upgrade from v0.0.24 requires the offline migration
`2026-12-06-000001_external_authentication`. If a development database ran a
preliminary external authentication migration, rebuild it or restore a snapshot
taken before the first preliminary migration. Follow the
[database upgrade and recovery steps](../security_candidates.md#upgrade-and-recovery).

1. Configure the same `HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF` and
   resolvable 32-byte key on every API and worker, including installations
   that use only local login. Retain keys still used by stored credentials.
   [Key provisioning and rotation](../secret_sources.md).
2. Set the effective access-token lifespan to **15 minutes or less** for each
   Keycloak client using delegated access. Check that replicas have the same
   LDAP directory definitions and access to the same secret aliases.
3. Start matching API and worker binaries after applying the migration and
   reconciling role grants.
4. Verify and activate an existing LDAP selection to record its directory
   fingerprint. For an existing active name-only binding, Hubuum uses its current
   runtime definition or deployment TOML as the baseline. A removed legacy
   provider without a known baseline requires a new scope. Review provisioning
   and grants explicitly when moving users to a new scope.
5. Update administrator tools that explicitly assign LDAP, OIDC or OAuth secret
   aliases to send the acting local administrator's write-only `admin_password`
   in the authentication candidate request over TLS. Omit secret inputs for
   ordinary LDAP edits or use `keep` for unchanged browser client credentials.
   Activation still requires its own operation-bound approval.
6. Tell device-code users to enter only a code displayed by an application they
   personally opened. If deployment policy rules out that interaction, leave
   hosted browser interactions disabled. This also disables hosted BFF and
   browser-based provider sign-in.

See the [candidate workflow](../security_candidates.md),
[Keycloak settings](keycloak.md) and
[storage adapter upgrade contract](../storage_adapter_sdk.md#upgrading-from-07-to-011).

If audit or provider records show unexpected candidate activity before the
upgrade, rotate the affected bind password or client secret at its provider
and update the credential in Hubuum.

## Transport and trust

OIDC discovery and interactive signing keys are cached for five seconds.
When a token received from the configured token endpoint uses a new signing
key, interactive verification refreshes the keys once and verifies the same
response. Further misses share the five-second cooldown.
Delegated verification reuses a matching signing key for up to 60 seconds.
An unknown key can trigger one refresh after a five-second cooldown. Failed
fetches share the cooldown. Each process bounds both stored documents and
waiters per document. Publish new signing keys before issuing tokens with them.
Allow for these windows when removing an old key.

Runtime Treetop offers three trust profiles. `system` trusts the default roots.
With a deployment CA bundle configured, `deployment` adds that bundle to the
default roots and `deployment_only` trusts only certificates chaining to that
bundle. Use the latter when policy requires a private CA as the sole trust
anchor. Default outbound address screening also covers local-use NAT64
(`64:ff9b:1::/48`) and deprecated IPv6 site-local addresses (`fec0::/10`).

## Findings and solutions

| Finding | What changed |
| --- | --- |
| 1. High · LDAP candidate checks could reuse a saved bind password at a new destination. | The server checks deployment locks before preparing credentials or probing providers. Implicit reuse requires the original LDAP URL and bind DN. Changing the service account requires an explicit replacement or clear. Assigning a deployment secret alias requires the acting local administrator's current password. |
| 2. High · OAuth candidate sign-in could reuse a client secret after its token endpoint changed. | The server compares the credential's client ID, authentication method, provider profile or issuer, and configured authorization and token endpoints before accepting `keep`. A change requires an explicit credential decision. The separate immutable user identity namespace still protects the profile endpoint and subject mapping. |
| 3. Medium · Delegated bearer verification fetched issuer keys on every request and competed with interactive authentication. | Each process coalesces document loads, caches keys and limits refresh attempts per issuer document. Delegated key requests have four dedicated transport permits. Interactive authentication has its own 32. Signature and claim checks still run on every request. |
| 4. Medium · A public client could supply the application name shown at approval. | Hosted pages omit the caller's label. They identify a polling client as an unverified application and show the deployment-registered return origin for BFF delivery. Entry and approval explicitly warn about codes supplied by someone else. Public device-code login still relies on the user initiating the request on their device. |
| 5. Low · Delegated access-token lifetimes had no upper bound. | The server requires a current token whose expiration is at most 15 minutes after issuance. Set the effective Keycloak access-token lifespan for calling clients to 15 minutes or less. |
| 6. Low · Decoding cookie names could make a different name match a host-only browser cookie. | Browser session lookup compares literal cookie names and preserves duplicate-name rejection. |
| 7. Low · An invalid refresh token could trigger upstream identity renewal. | Storage checks the client, credential expiry, family expiry and revocation before permitting renewal. Consumed credentials take the replay path directly. Rotation still rechecks eligibility under the session lock. |
| 8. Low · An LDAP scope could keep its identity when pointed at a different directory. | Activation persists a directory fingerprint covering the normalized URL, user search base, search scope and stable subject attribute. Subsequent activation and application of the selected configuration check it. Use a new scope for a new directory. The bind account can rotate within the same directory. |
| 9. Low · Restoring a pending external login did not compare the verified upstream subject with the login evidence. | Storage persists the upstream subject alongside the login evidence and checks it against the lifecycle proof on restore. Provider kind and identity scope must also match. An older in-flight external login without this evidence must start again. |
