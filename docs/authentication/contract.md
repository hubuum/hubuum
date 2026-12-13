# External identities and access

When you configure an OIDC or OAuth provider, choose who can sign in and where
their group memberships come from. For client registration, credentials and
callback URLs, follow the [Keycloak](keycloak.md)
or [OAuth](oauth.md) setup guide. For directory accounts, use the
[LDAP guide](../external_auth.md).

## Identify the account

Hubuum identifies each person by a stable subject within a provider scope.
Keycloak supplies the signed `sub` from the configured realm issuer. GitHub.com
supplies the numeric `id` from its authenticated user endpoint. With a generic
OAuth provider, choose a profile field whose value survives username and email
changes. Keep its JSON Pointer and its string or integer type stable.

A matching email or username does not link a person to a local account or an
account in another provider. Use a new scope when switching to a different
issuer, directory or OAuth identity namespace. Review the new identity's group
memberships and permissions before switching users over.

## Choose who can sign in

Set `admission.mode` in the OIDC or OAuth provider configuration.

| Mode | Who can sign in |
| --- | --- |
| `existing_only` | People who already have a matching external identity in Hubuum for this provider. |
| `subject_allowlist` | People whose stable subject is listed in `subjects`. Hubuum can provision a listed person on first login. |
| `provision_without_grants` | Anyone the provider authenticates. Hubuum can provision their identity on first login. Admission itself grants no permissions. |

For example, to admit two GitHub users, enter their numeric account IDs as
decimal strings in the candidate's `admission` field.

```json
{
  "mode": "subject_allowlist",
  "subjects": ["1234567", "7654321"]
}
```

## Choose who manages groups

Use `membership.mode: "local_only"` to manage memberships in Hubuum. GitHub.com
uses this mode. For Keycloak or a generic OAuth JSON profile, `provider_groups`
lets Hubuum reconcile the provider's groups from a configured claim. Select the
claim source, JSON Pointer and group key in the provider definition.
[Keycloak group mapper](keycloak.md#identity-and-groups) ·
[OAuth profile fields](oauth.md#bounded-json-user-profiles)

A complete empty array removes this provider's memberships for the person.
A missing or malformed required claim fails verification. Manual memberships
survive either outcome. Assign permissions to the intended groups in Hubuum.
[Group permissions](../auth_model.md#authorization-is-group-based)

## Verify before activation

Sign in with a representative account during candidate verification and inspect
the subject, admission decision and groups. The preview does not provision the
account or issue a session. A local administrator activates the candidate with
its verification receipt and a fresh approval. Confirm the enabled method
appears in `GET /api/v1/auth/methods`, then test a normal sign-in.
[Create, verify and activate a candidate](../security_candidates.md#create-verify-and-activate)

Changing or disabling a provider can revoke existing credentials. Review the
effect on sessions before applying a change to an active provider.
[Changes and revocation](../security_candidates.md#changes-release-and-replicas)
