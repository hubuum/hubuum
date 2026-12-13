# Qualify direct Google and Apple sign-in

**Direct Google OIDC and Sign in with Apple are experimental and unqualified
for production.** Use a disposable installation of the project build for each
provider. The browser tests use simulated sign-ins. Real consent, token exchange,
renewal and revocation still need authorized testing and review under
[Google #579](https://github.com/hubuum/hubuum/issues/579) and
[Apple #580](https://github.com/hubuum/hubuum/issues/580). Apple's enforcement
of PKCE also remains unverified.

## Capabilities to verify

| Behavior | Google | Sign in with Apple |
| --- | --- | --- |
| Exact issuer | `https://accounts.google.com` | `https://appleid.apple.com` |
| Client | Confidential web client, `client_secret_basic` | Services ID, `client_secret_post` with a five-minute ES256 assertion |
| Authorization | Code, query, S256, state, nonce, advertised response issuer | Code, form POST, S256, state and signed nonce. PKCE enforcement still needs live evidence. |
| Scopes | `openid email profile` | `openid email name` |
| Identity | RS256, exact issuer, client audience and stable subject | RS256, exact issuer, Services ID audience and pairwise subject |
| Groups | Manual local grants only | Manual local grants only |
| Privileged operations | Fresh credential approvals and delegated access disabled | Fresh credential approvals and delegated access disabled |
| Renewal | Opt-in offline access and consent. Check actual refresh issuance. | Opt-in. Check ID-token renewal, expiry and revocation with a dedicated test account. |

The exact issuer selects the profile. Use the spelling above without a trailing
slash. Direct providers require `local_only` and RS256. The provider UUID, identity
scope, issuer and signed subject identify the person. Neither email nor display
name links accounts. The principal name uses the subject. A name is optional
display data. A new subject after a transfer or a Services ID change requires
explicit review and migration of local grants. Keep the previous provider
disabled until you can verify ownership. Never match by relay address.

## Run the browser checks without provider accounts

On macOS, run the following from the repository root as an unprivileged user.
Use Xcode Command Line Tools, Rust and Cargo, Node.js 24 or newer with npm,
Python 3.11 or newer, and OpenSSL with `req -addext` support. Allow about 15 GB
of temporary disk space plus the Cargo and npm caches.

```sh
bash tests/browser/direct-oidc/run.sh
```

The runner prints the server commit and builds it from `git archive HEAD`.
Uncommitted server edits are excluded. It downloads checksum-pinned sources
for PostgreSQL, Valkey, CLI v0.0.24 and frontend v0.0.26, then installs the
frontend's locked Playwright browsers. Network access is also needed for
dependencies, DNS, public provider discovery and signing keys. Supply no
credentials. The runner creates temporary databases, browser profiles, TLS
certificates and keys. All test services listen on loopback.

- The unmodified server exercises the hosted login pages in Chromium, Firefox
  and WebKit. Local provider pages return cancellations. The checks cover
  Google redirects, Apple's cross-site form POST, cookie selection, origin
  rejection and replay.
- A separate debug build in the temporary directory uses `simulation.patch`
  to send protocol requests to a local socket. The fixture serves recorded
  discovery documents, generated keys and signed test tokens. This exercises
  candidate verification and activation, denial, nonce and PKCE checks,
  signing-key rollover, repeat sign-in and retention of Apple's initial profile.
  Only the simulated databases activate providers. Never deploy this build.
- The tagged clients exercise the frontend, local CLI and `--no-browser`
  flows in Chromium. Both CLI modes run on the same machine. The runner checks
  the principal and signs out after each login.

Each browser case emits a redacted JSON line. A complete run covers six
cancellations, eighteen simulated browser cases and eight client cases
including two setup previews. A failed group makes the command exit nonzero.
These checks are opt-in. Keep live qualification open for registration,
consent, actual provider exchanges, Apple PKCE enforcement, relay behavior,
renewal, revocation and a separate browser device.

## Prepare the test installation

1. Record the server commit and image digest, CLI version and frontend image
   digest. Start with CLI v0.0.24 and frontend v0.0.26. Keep a working local
   administrator. Use a fresh database at authentication revision 1 with local
   login only. The fixture submits a complete provider list and provisions test
   subjects without grants. Never run it against a shared installation.
2. [Configure hosted login](index.md#configure-the-deployment) on all replicas,
   including the runtime encryption key, HTTPS API origin and frontend return
   registration. For example, set this in the service environment.

   ```sh
   HUBUUM_AUTH_BROWSER='{"origin":"https://auth.example.com","return_targets":[{"id":"frontend","client_id":"hubuum-frontend","uri":"https://console.example.com/_hubuum-bff/auth/interactions/return"}]}'
   ```

3. Set the frontend's `AUTH_BROWSER_ORIGIN` to the public API origin. Preserve
   Host, Origin, cookies and form bodies through the reverse proxy. Disable
   logging of query strings, form bodies, credentials and cookies. The provider
   callback is `https://auth.example.com/api/v1/auth/callbacks/PROVIDER_UUID`.
   The browser returns to Hubuum before the separate frontend handoff.
4. Check discovery and key selection without an account. Print the candidate
   shapes without reading any secrets. Run these from the repository root with
   Python 3.11 or newer.

   ```sh
   cargo test --locked -p hubuum-auth-oidc public_discovery_preflight -- --ignored
   python3 -I -S tests/python/run.py integration direct-oidc google --client-id example --plan
   python3 -I -S tests/python/run.py integration direct-oidc apple --client-id com.example.qa --plan
   ```

## Google

Create a [Google web application client](https://developers.google.com/identity/openid-connect/openid-connect)
and authorize test users in its consent settings. Store just the secret value
in an owner-readable file. Restrict sign-in to the authorized test population.
The Google `hd` claim, email suffix and profile fields confer no group membership.
This profile does not enforce a hosted-domain allowlist. For restricted admission
use the [candidate API](../security_candidates.md) with approved stable subjects
or existing identities. Workspace directory access is outside this profile.

```sh
python3 -I -S tests/python/run.py integration direct-oidc google \
  --origin https://auth.example.com --client-id "$GOOGLE_CLIENT_ID" \
  --credential-file /run/secrets/google-client --activate
```

## Apple

Use an [Apple Services ID](https://developer.apple.com/help/account/capabilities/configure-sign-in-with-apple-for-the-web/)
associated with a Sign in with Apple primary App ID. Register the HTTPS domain
and exact return URL. Use a dedicated Sign in with Apple key, its Key ID and the
Team ID. Keep the PKCS#8 private key outside the checkout in an owner-readable
file. The driver sends a single encrypted-at-rest replacement credential
containing `team_id`, `key_id` and `private_key`. The adapter creates short-lived
client assertions on demand. Rotate through a new candidate, verify it, activate
it and retire the previous test key only after confirming all replicas work.

```sh
python3 -I -S tests/python/run.py integration direct-oidc apple \
  --origin https://auth.example.com --client-id "$APPLE_SERVICES_ID" \
  --team-id "$APPLE_TEAM_ID" --key-id "$APPLE_KEY_ID" \
  --credential-file /run/secrets/apple.p8 --activate
```

Apple's [form callback](https://developer.apple.com/documentation/signinwithapplerestapi/request-an-authorization-to-the-sign-in-with-apple-server.)
uses a separate Secure, HttpOnly, host-only SameSite=None cookie for the
interaction. Ordinary browser cookies stay SameSite=Lax. The form requires the
Apple origin, the original browser binding and one-use state. A claimed code
must yield a signed token with the original nonce. Apple omits PKCE methods
from discovery. The adapter still sends S256 and its verifier. Treat provider
enforcement as unknown until verified with an authorized test client. A
successful exchange alone cannot establish enforcement.

Use different test accounts for the candidate preview and the first active
login. Apple can return the name only on first authorization. The preview
creates no user and intentionally cannot retain that name. At an active login
Hubuum stores the bounded display name and uses only the signed email, including
private relay addresses. Repeat login preserves the saved name.

## Run and record live checks

The driver prompts for the local test administrator password and prints the
exact callback after creating the candidate. Register it before pressing Enter.
Open the verification URL, enter the displayed code, verify the requesting
client and approve the preview. Without `--activate` the driver stops after
verification. With it, explicitly type `ACTIVATE` to enable the provider on this
test server. Use a fresh instance for a separate retention run with
`--retain-refresh-tokens`. No sign-in evidence is recorded automatically.

1. Confirm local recovery still works. Discover methods and copy the provider
   UUID. Use a clean CLI session for each flow, once locally and once from a
   remote terminal with a separate browser.

   ```sh
   hubuum-cli --hostname auth.example.com auth methods --output json
   hubuum-cli --hostname auth.example.com --auth-provider PROVIDER_UUID whoami
   hubuum-cli --hostname auth.example.com --auth-provider PROVIDER_UUID --no-browser whoami
   ```

2. Test the web login, cancellation and a second login. Confirm that the frontend
   returns to its original session, a denied request issues no session and a
   completed request cannot be reused. Confirm the same subject keeps its local
   grants and no group derives from a domain, email or provider profile.
3. Check missing optional claims. For Apple include the first name, later
   name omission, relay email and key rotation. For Google test authorized and
   excluded subjects. Verify a fresh credential operation fails with
   `capability_unsupported`. Verify issuer key rollover with a controlled fixture.
4. With retention off, reauthenticate when the snapshot becomes due. With it
   on, check eligibility after 300 seconds, an expired or revoked grant,
   upstream outage beyond 900 seconds, and logout. Verify upstream revocation
   separately from local session invalidation. Do not relax nonce, subject,
   signature or expiry checks to accommodate a provider.
5. Record UTC time, exact revisions, digests, flow, account category, observed
   result and unsupported capabilities on the relevant issue. Keep secrets,
   personal data, codes, tokens, callback URLs and browser captures out of the
   evidence. Revoke grants and remove disposable credentials and test data.
   Leave the issue open until live evidence is reviewed.
