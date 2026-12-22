# Keycloak OIDC authentication

Hubuum uses a confidential OIDC client with authorization code, S256 PKCE and
query callbacks. Browser login, local CLI polling and remote-browser CLI polling
share the server-owned interaction protocol. Upstream tokens never reach a CLI,
BFF, JavaScript, URL or portable backup. Use these settings for a Keycloak realm.
Direct Google and Apple sign-in remain [experimental and unqualified for production](direct-oidc.md).

## Realm and client setup

Use a dedicated Keycloak realm and an exact public HTTPS realm issuer, such as
`https://identity.example/realms/company`. Configure a confidential client with
client authentication enabled, standard authorization-code flow enabled, and
S256 required. Disable implicit flow and direct-access grants. Hubuum
supports `client_secret_basic`; accept RS256 or ES256 explicitly in its provider
definition and configure a corresponding realm signing key.

Register exactly one callback for the server-issued provider UUID:
`https://hubuum.example/api/v1/auth/callbacks/PROVIDER_UUID`. Do not use wildcard
redirects. Set `HUBUUM_AUTH_BROWSER` with the matching public HTTPS origin and
any exact BFF return registrations. Those BFF callbacks are separate from the
OIDC provider callback. Register the Keycloak callback after creating the
candidate and before its test sign-in.

Supply the client secret at runtime with
`"credential": {"action": "replace", "value": "CLIENT_SECRET"}` in the candidate's
provider configuration. It is encrypted before persistence; no provider-specific
environment variable or restart is needed. A credential `reference` resolving
`HUBUUM_OIDC_SECRET_COMPANY` or the `oidc/` mounted-secret namespace remains an
optional deployment-managed alternative. Retained protocol state and runtime
replacement credentials require the deployment-owned
`HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF` and its versioned secret source.
Never place secrets in provider URLs or commit real values to examples.

For a private identity service, explicitly enable
`HUBUUM_AUTH_RUNTIME_ALLOW_PRIVATE_TARGETS=true`. This permits private addresses;
TLS certificates and hostnames are still verified. Discovery, JWKS, token,
UserInfo and revocation requests use the hardened transport without redirects,
proxy environment variables or automatic retries. Discovery validates every
advertised destination. Each response is limited to 128 KiB, JWKS to 32 keys,
requests to five seconds, discovery to fifteen seconds and an exchange to
25 seconds. Interactive operations share 32 outbound permits per process.
Discovery and interactive signing keys are cached for five seconds. A new key
on a token-endpoint response triggers one coalesced key refresh during that
window. Hubuum verifies the original response after refreshing. Delegated
key fetches have four separate permits. Publish new keys before issuing tokens
with them.

## Signing algorithms and transport

The tested Keycloak 26.8.2 configuration uses RS256. Before switching
algorithms, confirm that the deployed realm can issue ID tokens with the new
algorithm and publish a matching public signing key.

Other OIDC issuers may use ML-DSA-44, ML-DSA-65 or ML-DSA-87 with public AKP
keys following [RFC 9964](https://www.rfc-editor.org/rfc/rfc9964.html).
Hubuum also checks the algorithm on every login and refresh against the
issuer's `id_token_signing_alg_values_supported` discovery field. In a
separate qualification, oidc-provider 9.16.0 issued an ML-DSA-65 ID token
for a browser login and signed the retained session's refresh with a new key.
Upgrade every API and worker replica and regenerate administrator clients
before adding a value to `signing_algorithms`. Discovery requires at least one
uniquely selectable public key for an algorithm both sides allow. Give each
new signing key a new `kid`. If you reuse the same ID and algorithm, Hubuum
can select the cached key and reject the new signature. A signature failure
does not trigger a key fetch. This can affect interactive requests for up to
five seconds and delegated requests for up to 60 seconds. A rejected refresh
can require a new sign-in even after the cache expires. RS256 requires an RSA
modulus of at least 2048 bits. If the issuer loses its last eligible key,
renewal reports the provider unavailable before sending the retained credential.
Upstream logout uses the issuer’s revocation endpoint even when signing keys
are unavailable. Publish the new verification key first, allow both algorithms
during the rollover, and verify a fresh candidate login and a retained-session
refresh. Remove the old algorithm from the allowlist and retire its key once
outstanding tokens have expired.
Verification keeps the existing issuer, audience, nonce and response limits.
For issuers supplying `at_hash`, Hubuum uses the left 32 bytes of a 64-byte
SHAKE256 digest for all three ML-DSA algorithms.

Identify each TLS termination point between the browser or CLI and Hubuum,
including the frontend backend and reverse proxy. From the network namespace
of each client, check the next TLS peer. Include the provider's discovery,
token, user profile and key hosts, GitHub's token and API hosts, and any
external LDAP, PostgreSQL or Treetop service used in that deployment.
The single-host installer's default Caddy upstreams use HTTP on the Docker
network. Record that segment as plaintext. Deployments requiring encryption
there must enable backend TLS, configure trust, and verify the upstream
hostname in the proxy. With OpenSSL 3.5 or later:

```bash
python3 -I -S tests/python/run.py integration auth-transport api.github.com
python3 -I -S tests/python/run.py integration auth-transport id.example --cafile realm-ca.pem
python3 -I -S tests/python/run.py integration auth-transport db.example --port 5432 --starttls postgres --cafile db-ca.pem
python3 -I -S tests/python/run.py integration auth-transport ldap.example --port 636 --cafile ldap-ca.pem
```

The probe verifies the chain and hostname and reports its negotiated protocol,
group and leaf certificate signature. For LDAP StartTLS use `--starttls ldap`
and the directory's StartTLS port. Also confirm the actual application's
negotiated group in the TLS terminator's telemetry. A peer can negotiate
different groups with OpenSSL, a browser and the deployed application.
A hybrid TLS group protects key establishment. Certificate and OIDC signatures
have their own algorithms and rollout requirements.

## Identity and groups

The immutable identity is the provider instance, scope and signed `sub` under
the exact realm issuer. Changing a username or email never changes that identity;
a matching local username or email never links accounts or grants administrator
status. Keep the client audience exclusive to this client. Hubuum validates the
signature, configured algorithm, exact issuer/audience, optional `azp`, expiry,
issue time, nonce and access-token hash when supplied.

Configure a **Group Membership** protocol mapper with token claim name `groups`,
**Full group path** enabled, and **Add to ID token** enabled. Request `openid`
and optionally `profile` and `email`. Realm roles and client roles are separate
claims and do not substitute for group paths. Example non-secret definition:

```json
{
  "issuer": "https://identity.example/realms/company",
  "client_id": "hubuum",
  "client_authentication": "client_secret_basic",
  "scopes": ["openid", "profile", "email"],
  "signing_algorithms": ["RS256"],
  "retain_refresh_tokens": true,
  "membership": {
    "mode": "provider_groups",
    "refresh_interval_seconds": 300,
    "max_stale_seconds": 900,
    "claim_source": "id_token",
    "claim_pointer": "/groups",
    "key_mode": "full_path"
  },
  "admission": {"mode": "provision_without_grants"}
}
```

For `claim_source: "userinfo"`, enable the mapper's UserInfo output as well.
Discovery requires a `userinfo_endpoint` for this mapping.
Hubuum requests UserInfo only for that profile and requires its `sub` to match
the validated ID token. UserInfo must return one `application/json` Content-Type
header. A missing, repeated or incorrect media type blocks sign-in. During renewal
it leaves previously verified memberships usable only until their existing stale
deadline. Hubuum rejects duplicate fields in discovery documents and signing-key
sets before using the endpoints or keys. Missing, malformed, partial or
distributed group claims fail closed. An explicit empty group array removes provider-owned memberships;
manual local assignments remain. Choose an admission policy deliberately;
`provision_without_grants` creates the identity without granting local access.

Keycloak 26.8.2's stock mapper omits `groups` when the user has no groups; it does
not emit an empty array. Hubuum rejects that missing claim. For users who should
remain eligible after their last access group is removed, assign a baseline
realm group such as `/authenticated` with **no Hubuum permissions**, or deploy a
reviewed mapper that emits an explicit empty array. The qualification fixture
checks both access-group removal while the baseline remains and rejection after
the final group disappears. See Keycloak's
[claim mapping implementation](https://github.com/keycloak/keycloak/blob/26.8.2/services/src/main/java/org/keycloak/protocol/oidc/mappers/OIDCAttributeMapperHelper.java).

## Delegated access for a webapp

An independent webapp can call catalog routes as its signed-in user. Enable
`delegated_bearer` in an existing Keycloak provider's runtime configuration.
Use a dedicated API audience and explicitly list the webapp clients authorized
to call it. The following fragment enables the qualification fixture client.

```json
{
  "delegated_bearer": {
    "audience": "catalog-api",
    "allowed_client_ids": ["catalog-webapp"]
  }
}
```

Register each calling client for user sign-in, require authorization code with
S256 PKCE, disable service accounts and register its exact callback. Add a
Keycloak audience mapper that includes the API audience in its access tokens.
The client sends its access token in the HTTP `Authorization: Bearer` header.
The API verifies an RS256 signature with a public key from the configured
realm's `protocol/openid-connect/certs` endpoint. Each request checks the signature,
issuer, subject, access-token type, audience, calling client and token times.
Use ordinary bearer tokens. The endpoint rejects tokens bound to a client
certificate or proof-of-possession key.
Set the effective access-token lifespan to **15 minutes or less** for each
calling client. The API rejects a longer interval between issue and expiration.
A matching key is cached for up to 60 seconds. A key miss or upstream failure
has a five-second refresh cooldown. The API returns 503 when it cannot load
required keys. An already issued token can remain usable until it expires
after upstream logout.

The user must have signed into Hubuum through that same provider. Hubuum
resolves the immutable realm subject, rechecks its configured admission and
membership freshness, evaluates local grants, and attributes changes to the
human principal. Keep a renewal mechanism available for active users, or have
them sign into Hubuum again when their memberships come due. Delegated access
does not issue a Hubuum session or import groups from the presented token.

The `delegated_keycloak` security scheme in OpenAPI identifies supported
collection, class, object and relation operations. Credential lifecycle,
administrator operations and token-bound history cursors require a Hubuum
credential. Removing the policy or disabling the provider stops new delegated
requests. The webapp owns upstream logout and token renewal.

## Configure, test and activate

Use the [security candidate workflow](../security_candidates.md). Candidate
creation checks discovery and destinations. Start a `provider_verification`
interaction with the candidate ID and selected provider ID, complete its real
Keycloak sign-in and confirm the identity shown in the hosted browser. Complete
the interaction in the initiating client to review the admission decision and
mapped groups. Verification creates no principal, membership or session.
Activation still requires the existing local
recovery administrator and a fresh operation-bound approval.

Live sign-in is selected through method discovery and the
[interaction API](../authentication_interactions.md). The initiating client keeps
its redemption secret, and the browser attaches using the displayed user code.
An independent cookie and CSRF token bind the hosted page. The callback claims
its encrypted state once before code exchange; wrong state, issuer, provider,
cookie, configuration revision or a replay cannot complete it. Successful IdP
sign-in still requires explicit Hubuum approval of the requesting client.

## Freshness, refresh and logout

`retain_refresh_tokens` is opt-in. Without it, interactive authentication is
required when the external authority snapshot becomes due. With it, a due API
request can renew the same immutable subject and synchronize complete current
memberships. This also applies to external-human PATs; rotating a Hubuum token
alone never extends upstream authority. Default refresh and maximum-stale
intervals are 300 and 900 seconds. For example, membership verified at 12:00
is due at 12:05. During a temporary outage, its write or administrator grants
can remain usable only until 12:15. Failed checks and Hubuum token rotations
cannot extend that deadline.

Before enabling retention, verify that the provider returns a signed
`id_token` on every refresh. [OIDC Core §12.2](https://openid.net/specs/openid-connect-core-1_0.html#RefreshTokenResponse)
allows providers to omit it. Hubuum requires it to verify the original
subject and renew authority, including when UserInfo supplies the groups.
If the provider cannot issue it, leave retention disabled.

For both login and renewal, return nonblank printable ASCII tokens. Bearer
access tokens must follow [RFC 6750 §2.1](https://www.rfc-editor.org/rfc/rfc6750.html#section-2.1).
Enable debug logging for `hubuum_auth_oidc` to see the failing discovery
field or validation reason. These diagnostics omit credentials, claim
values and provider responses.

Refresh tokens and callback secrets are encrypted at rest with the versioned
runtime secret key and associated provider, revision, originating interaction
and immutable subject. Each authenticated interaction issues at most one
session, and the retained record is attached atomically to that principal and
session. Concurrent callers claim one token; the old encrypted credential is
removed before exchange and a validated replacement commits with membership
updates. If the verified refresh response omits a replacement, Hubuum retains
the original refresh token for the next renewal. To indicate no rotation,
omit `refresh_token` entirely. An explicit `null` or empty token invalidates
the grant. Ambiguous failures never retry
the old token. Temporary failures may
use the last successful snapshot only within its configured maximum-stale
bound. Invalid grants, subject changes and definitive rejection invalidate
provider-derived authority. Disabled providers and changed configuration fence
in-flight work immediately.

Local logout commits first and destroys the retained credential. Supported
OIDC revocation is attempted afterward with a bounded deadline and cannot delay
or undo local revocation. Local logout does not promise global Keycloak SSO
logout. RP-initiated browser logout is not exposed by this profile. The current
logout API performs local logout and best-effort token revocation.

An unsuccessful or superseded renewal discards any returned grant locally.
Keycloak can share one upstream client session across Hubuum logins, including
logins under different provider scopes. Revoking a discarded refresh token
could end that session after a new login has completed. Only an explicit
revocation operation sends credentials it captured to the provider. An invalid
ID token or a contradictory grant response denies renewal and invalidates cached
authority. A valid grant requires a single `application/json` Content-Type.
Missing, ambiguous, or incorrect media types follow the temporary outage policy.
Hubuum counts time spent acknowledging the database claim against the renewal
deadline. It checks the deadline and task cancellation again after DNS
screening, immediately before sending the grant. An exchange that already
submitted its grant finishes under its existing timeout. Restore maintenance waits for active renewal workers even
if their callers disconnect.

Credential approval uses `max_age=0` and a signed `auth_time` at or after the
interaction start, with one second of clock skew. Existing SSO, a new token
`iat`, consent and Hubuum refresh do not establish freshness. When retention is
enabled, a successful fresh authentication replaces the credential on an
existing eligible session of the same immutable provider identity. This happens
before the separate approval decision: denying the operation does not discard
the new grant and strand the ordinary session on an older authentication time.
The replacement fences an in-flight renewal of the old grant, creates no new
Hubuum session, and preserves strict issuer, subject, nonce and authentication
time checks on subsequent refreshes. Configure MFA in
Keycloak's browser authentication flow. This initial profile does not infer
assurance from unspecified `acr` or `amr` values.

## Upgrade and recovery

Stop all API and worker replicas and take a verified backup of the database and
private configuration. Apply all migrations bundled with the new server,
including `2026-12-06-000001_external_authentication`, even on Keycloak-only
deployments. Reconcile database role grants, start matching binaries on every
replica and begin new interactions. Upgrade
external storage adapters and all ten SDK dependencies to `0.11.0`. Regenerate
OpenAPI clients for the new browser routes and OIDC option. Older binaries and
recovery tools cannot enforce this credential lifecycle; restore the pre-upgrade
database snapshot and matching configuration before downgrading.

Logical exports omit upstream credentials and protocol state. Logical restore
and security recovery destroy them. Retain access to versioned encryption keys
for active sessions, using a new immutable alias when rotating the wrapping key;
unavailable keys require fresh authentication after the bounded existing snapshot
expires. Removing a provider, deleting its user or
revoking its session makes retained credentials unusable.

## Reproducing provider qualification

The standard-library driver `tests/python/integration/keycloak.py` uses Keycloak
26.8.2 pinned to image digest
`sha256:c68e286cacd87b942ac1939a0a1481461109d6acd3a57dc496969a319a76bbf0`.
It provisions a disposable realm, confidential S256 client, full-path group mapper,
password and TOTP users, verified TLS and isolated PostgreSQL. Published fixture
ports bind only host loopback. It cleans up its containers, volumes, network and
temporary secrets when finished; it requires Docker, OpenSSL and Python 3.11+.

Build the production image with both TLS implementations, then run both claim
source profiles from the repository root:

```sh
docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' --tag hubuum-server:verify .
python3 -I -S tests/python/integration/keycloak.py --image hubuum-server:verify --group-source id_token --evidence target/keycloak-evidence/id-token
python3 -I -S tests/python/integration/keycloak.py --image hubuum-server:verify --group-source userinfo --evidence target/keycloak-evidence/userinfo
```

The report records the exact server image ID, pinned provider/database images,
source commit and dirty state, fixture SHA-256, claim source and individual
assertions. CI retains these files as the `keycloak-qualification` artifact.
Only a successful report for the exact tested server/source establishes
qualification; fixture availability alone does not. Passwords, cookies, tokens,
callback URLs and provider response bodies never enter these evidence files.

The fixture records the realm's advertised ID-token algorithms and active public
signing key algorithms in `cryptography.json`.
