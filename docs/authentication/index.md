# Authentication setup

Choose how users or workloads will sign in, then configure the settings owned by
your deployment. Keep a working local administrator for provider changes and recovery.

## Choose a login method

| Who is connecting? | How they authenticate | Where to configure it |
| --- | --- | --- |
| A person with a local Hubuum account | Username and password. Direct login and hosted sign-in support fresh approval. | Local login is always enabled. Manage users through IAM. [Local login and first requests](../getting-started/first-requests.md) |
| A person in an LDAP directory | Password verified by the selected directory. Direct login works with a TOML definition. Hosted interactions require an activated provider UUID. | Deployment TOML, a runtime reference to that TOML, or a complete runtime LDAP definition. [LDAP settings and group mapping](../external_auth.md) |
| A person signing in with Keycloak OIDC | Browser sign-in with a confidential client. Keycloak can also prove fresh authentication for privileged operations. | Register the client in Keycloak, then verify and activate a runtime provider in Hubuum. [Keycloak setup](keycloak.md) |
| A person signing in with GitHub or another OAuth service | Browser sign-in. OAuth providers cannot issue fresh credential approvals. | Register a GitHub.com OAuth App or configure the generic JSON user profile, then verify and activate a runtime provider. [OAuth setup and limitations](oauth.md) |
| A webapp acting for a Keycloak user | The app presents a Keycloak access token to supported catalog endpoints. The user must already have signed in through that Hubuum provider. | Enable delegated bearer access on the OIDC provider and configure the audience and calling clients. The webapp manages its upstream tokens. [Delegated access](keycloak.md#delegated-access-for-a-webapp) |
| A script acting for a person | Hubuum personal access token with the required scope and lifetime. | The human obtains fresh approval and mints the token through IAM. [Tokens](../auth_model.md#tokens) and [credential approvals](../credential_approvals.md) |
| A workload with its own identity | Hubuum-issued service-account bearer token. | Create the service account and have an authorized human approve and mint its credentials. [Service accounts](../auth_model.md#service-accounts) |

Clients can read `GET /api/v1/auth/methods` to discover the active interaction
providers, their UUIDs, browser availability and fresh-authentication capability.
Local and LDAP clients can also use `POST /api/v1/auth/login`. A deployment-only
LDAP scope becomes discoverable for interactions after candidate activation
persists its UUID. Browser clients use a BFF return target or CLI polling.
[Authentication interactions](../authentication_interactions.md) describes both.

**Direct Google OIDC and Sign in with Apple are experimental and unqualified
for production.** Use them only on disposable installations for
[live qualification](direct-oidc.md). Use the table above for released login methods.

## Decide who owns the configuration

| Setting | Owner and when changes take effect |
| --- | --- |
| LDAP defined in `HUBUUM_AUTH_CONFIG_PATH` | Deployment. Distribute the same TOML and secret references to each replica and restart the processes. |
| LDAP with `source: "deployment"` in a runtime candidate | The deployment owns the connection definition. The candidate owns the enabled selection across replicas. |
| LDAP, OIDC or OAuth with `source: "runtime"` | A local administrator verifies and activates the complete provider selection. Replicas apply the committed revision without a restart. Supply a write-only replacement secret or a reference resolved on every replica. |
| Hosted browser origin and return targets, provider locks, permission to contact private targets, encryption key references and key material | Deployment. Set these on every API and worker and roll the processes. Preserve encryption keys across restarts and rotations. [Secret sources and rotation](../secret_sources.md) |
| Permission decisions after sign-in | Choose local permissions or an external Treetop authorization policy. Authorization has its own deployment defaults and verified runtime candidate. [Security candidates](../security_candidates.md) and [Treetop](../treetop/README.md) |

To transfer a TOML definition to runtime control for the first time, set
`adopt_deployment: true`.
Omitting a runtime definition removes it. To restore the whole deployment
selection, verify and activate a `release_ownership` candidate. Review the
[change and revocation rules](../security_candidates.md#changes-release-and-replicas)
before applying either operation.

## Configure the deployment

**Native binaries and distributed deployments.** Set `HUBUUM_AUTH_BROWSER` in
the server and worker service environments. Use the same public origin, return
targets, runtime encryption keys and stable token hash key across replicas.
Preserve the public Host at the reverse proxy and route the native browser and
provider callback paths to Hubuum. [Distributed deployment](../distributed_deployment.md)

**Local Compose.** Put the following single-line assignment in the repository's
`.env` and run `docker compose up -d hubuum` after database setup. This enables
CLI browser polling on the published loopback port. Leaving the setting unset
keeps hosted interactions disabled. [Compose database setup](../quick_start.md)

```dotenv
HUBUUM_AUTH_BROWSER='{"origin":"http://127.0.0.1:9999","allow_loopback_http":true,"return_targets":[]}'
```

**Single-host installer with the Hubuum frontend.** On a deployment with
separate API and web hostnames, set these single-line assignments in the
installation's `.env` (normally `/opt/hubuum/.env`). Substitute the public
hostnames, then run the installed `update-single-host.sh` to regenerate the
Compose file and roll the services. The frontend uses `AUTH_BROWSER_ORIGIN`
for the browser and its internal `BACKEND_BASE_URL` for server-to-server calls.
The default frontend return target ID is `frontend`. If you change it, set
`AUTH_BFF_RETURN_TARGET_ID` to the same value in the frontend environment.

```dotenv
HUBUUM_AUTH_BROWSER='{"origin":"https://api.example.com","return_targets":[{"id":"frontend","client_id":"hubuum-frontend","uri":"https://console.example.com/_hubuum-bff/auth/interactions/return"}]}'
AUTH_BROWSER_ORIGIN=https://api.example.com
```

The **provider callback** is on the API origin at
`/api/v1/auth/callbacks/PROVIDER_UUID`. Register it at the identity provider.
The **BFF return URI** in the example is on the web origin. Hubuum redirects the
browser there so the initiating frontend session can complete sign-in.
For CLI-only use, omit the frontend setting and use an empty `return_targets` list.

The backend-only, separate-host and shared-host `direct` installer routes serve
the native API paths. In `direct` mode use the shared hostname for both origins.
Shared-host `bff` and `prefixed` routing do not publish the native browser and
callback paths at the root. To enable hosted login there, provide a public route
for `/api/v1/auth/interactions/browser` and its subpaths and
`/api/v1/auth/callbacks/*` to the API, or choose a topology that serves them.
The browser origin cannot contain a path prefix. [Shared-host routing](../deployment.md#shared-host-routing)

## Enable and test an external provider

1. Set up [LDAP](../external_auth.md), [Keycloak](keycloak.md) or
   [OAuth](oauth.md). For OIDC and OAuth, choose [who can sign in and how groups
   are managed](contract.md). Keep a working local administrator session open.
2. [Create a candidate](../security_candidates.md#create-verify-and-activate)
   using the current revision and include every external provider you want to
   keep. For OIDC or OAuth, register the callback URL using the provider UUID
   returned by Hubuum.
3. Test each changed, enabled provider with a representative account. Check the
   stable subject and expected groups in the preview. Use the local administrator
   account to approve and activate that exact candidate.
4. Read `GET /api/v1/auth/methods` from the target deployment and confirm the
   enabled method appears. Sign in through the intended client and verify the
   account has the expected access.

For an existing installation, follow the
[authentication upgrade steps](security_review.md#upgrade-an-existing-installation)
before enabling providers.
