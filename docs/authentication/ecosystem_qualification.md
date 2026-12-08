# Authentication client compatibility tests

Run the client tests to check sign-in, session renewal, approvals and provider
administration against a known server build. The Rust SDK, Python SDK, CLI and
frontend each exercise their own client. For provider setup on a running
deployment, use the [authentication setup guide](index.md).

## Run a client test

Use clean checkouts at the revisions in the [source manifest](ecosystem-source.json).
It lists the server image, client sources, executable or script, and wire
fixtures for each run. Keep the tested standalone production build in the
frontend checkout. Build the Rust consumer with Rust 1.100.0.

```sh
cargo +1.100.0 build --locked -p e2e_client --bin authentication-project \
  --features project-authentication-tests
```

Run a native profile from the server checkout, for example:

```sh
python3 -B tests/python/integration/ecosystem.py \
  --client rust --profile id_token \
  --client-source /path/to/accepted-rust-sdk \
  --server-source /path/to/accepted-server-source \
  --image sha256:qualified-server-image \
  --consumer /path/to/authentication-project \
  --evidence /path/to/private-evidence/rust-id-token
```

The example image and paths are placeholders; use the exact manifest identities.
A new build can produce a different executable digest. Record its clean source,
locked command/toolchain and new digest, then qualify that explicit build; do not
silently reuse a shared cache executable or label it as an older binary.

| Client | Profiles | Consumer input |
| --- | --- | --- |
| Rust | `id_token`, `userinfo`, `oauth` | Pinned `authentication-project` executable; async and blocking run together |
| Python | `id_token`, `userinfo`, `oauth` | Pinned `authentication_consumer.py`; sync and async run together |
| CLI | `ldap`, `id_token`, `userinfo`, `oauth` | Pinned release CLI executable |
| Frontend | `local`, `ldap`, `id_token`, `userinfo`, `oauth` | Pinned Node.js runtime; actual administration and login/approval UI |
| Frontend authorization | `treetop` | Same Node.js runtime plus the separately pinned `permissions-treetop` server image |

For Python SDK qualification, invoke the coordinator with the already-qualified
SDK consumer's Python runtime so its child can import that SDK. The coordinator
itself imports only the standard library; no server-tool dependency installation
or new virtual environment is required. Other clients use the ordinary supported
`python3`. Fixture ports are fixed, so run profiles serially.

The coordinator writes `ecosystem-qualification.json` beside the owning consumer
report. It records actual source/image/consumer/controller/manifest identities,
the original fixture source, unchanged wire hashes, Python runtime and successful
check count. A consumer failure records only its exception type in this summary;
credential-bearing exception text is not propagated. Never retain private fixture
inputs, callback query strings, browser profiles or secret-bearing traces.

## Tested clients and providers

The [automated results](ecosystem-qualification.json) record 255 passing checks
across 16 client and provider combinations. Each record includes the exact
source, server image and client used for that run.

| Native product | Passing checks | Modes/profiles |
| --- | --- | --- |
| Rust SDK | 60 | Async/blocking; both Keycloak profiles and synthetic OAuth |
| Python SDK | 66 | Sync/async; both Keycloak profiles and synthetic OAuth |
| Release CLI | 54 | LDAPS, both Keycloak profiles, synthetic OAuth; local/remote terminal behavior |
| Frontend | 75 | Actual local/LDAPS/OAuth/Keycloak administration and login UI; real Treetop operations |

## Live GitHub sign-in

Synthetic OAuth and real disposable Keycloak are automated fixtures. Their
results cover the automated profiles above. The live GitHub run used a disposable
OAuth App with public-data-only consent. Candidate preview issued no session.
A fresh local administrator approval activated that candidate. The CLI completed
the remote-browser handoff and reused its saved session for a second `whoami`.
The frontend returned to the authenticated workspace and retained its session
after reload. The server recorded both sessions for the same external principal.
The disposable app and test credentials were removed after the run.

The [live evidence manifest](native-github-evidence.json) pins the CLI executable,
the server and frontend images, the PostgreSQL and Valkey fixtures, the workflow
runs and artifact digests. Its source and image pins apply to these two sign-ins.
The automated matrix retains the inputs used for its own runs.

The manifest abbreviates the Valkey repository as `valkey`. To reproduce the
live run, pull the same digest from the `valkey/valkey` repository used by the
frontend fixture.

```sh
docker pull docker.io/valkey/valkey:9.1.2-alpine3.24@sha256:48332870af354a799964c0012ae1194a0bf2bf894eb508f945810596dc2d8d11
```

The [security candidate guide](../security_candidates.md) defines deployment
locks, private credentials, exact revision/receipt fences and offline recovery.
Local accounts stay configured. A remote Treetop outage fails privileged access
closed and can also block new-login audit snapshots; use the documented offline
recovery procedure or reconnect the policy service. The existing group read API
does not enumerate independent per-membership source history. Upstream GitHub
token invalidation must be independently probed before such a guarantee is made.

## Historical evidence

The [qualification review](https://github.com/hubuum/hubuum/issues/581#issuecomment-7063706082)
records the automated matrix and the separate live CLI and frontend sign-ins.
