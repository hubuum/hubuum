# Releases and compatibility

The documentation site opens the **latest published stable release**. Every
edition has its own search index and stable path:

| URL below `https://hubuum.github.io/hubuum/` | Content |
| --- | --- |
| `/` | Redirects to the latest published release's documentation |
| `/vX.Y.Z/` | An immutable snapshot of the documentation from that release tag |
| `/main/` | Development documentation; select it explicitly for unreleased changes |

Use the **Version** menu to switch editions. Switching opens the selected
edition's home page, since an older release may not have the page you are on.
Older snapshots remain available when a new release is published. A missing
version can be [published on demand](contributing/documentation.md#publish-an-older-release).

## Find documentation for your version

1. Identify the server version with `hubuum-server --version` or the running
   instance's OpenAPI `info.version`.
2. Choose the matching version in the menu or open its `/vX.Y.Z/` path directly.
3. Read the [changelog](../CHANGELOG.md) for that edition and the
   [release notes and downloads](https://github.com/hubuum/hubuum/releases).
4. Check the [CLI and client compatibility records](integrations/clients.md#choose-compatible-versions)
   before upgrading a companion application.

Releases that predate this website can still be published: their original
`docs/` content is rendered with the current website tooling and a generated
entry page. New tutorials and API behavior are not copied into older editions.
The source commit is recorded in each edition's `build.json` and the site's
`versions.json`. Published release snapshots are retained without rebuilding
them in place; corrections belong in the next release or development edition.

## Upgrade deliberately

Hubuum is under active development before `1.0`. Pin server and frontend images
or native archives to explicit releases, and install matching server,
administrator, and template-worker binaries.

Review breaking API, storage SDK, configuration, and backup-format changes in
the target release. Follow [deployment sequencing](distributed_deployment.md)
and [backup and restore](backup-restore.md) guidance. A client using only normal
object reads can have different upgrade needs from an administrator automating
credential management or restores.

For v0.0.27, stop all writers and back up the database and configuration.
Use the [v0.0.27 embedded migrator](deployment.md#independent-object-collections)
to restore independent class and object ownership. From v0.0.25, go directly
to v0.0.27 to preserve existing cross-collection objects. Review the
[other v0.0.26 requirements](https://github.com/hubuum/hubuum/releases/tag/v0.0.26)
and use the [v0.0.27 updater](deployment.md#updates) for a single host.
Returning to v0.0.26 requires restoring the pre-upgrade snapshot.

For v0.0.25 to v0.0.26, plan downtime, stop writers and
[check class ownership](deployment.md#check-class-ownership-before-upgrading).
Review [remote PostgreSQL verification](deployment.md#existing-postgres) and
use the [v0.0.26 updater](https://hubuum.github.io/hubuum/v0.0.26/deployment/#updates) on a single host.

- If the database has Project 3 migrations, **keep v0.0.25 offline**.
  Follow the [project recovery instructions](deployment.md#independent-object-collections)
  to select a build that matches the schema.
- To return from the published v0.0.26 release to v0.0.25, stop all writers
  and [reverse the ownership migration](https://hubuum.github.io/hubuum/v0.0.26/deployment/#revert-class-ownership-for-v0025)
  with the v0.0.26 administrator before restarting v0.0.25.

When upgrading from v0.0.24 to v0.0.25, schedule downtime for the authentication
migration and update administrator clients before changing providers. External
storage adapters need the complete SDK 0.11 contract.
[Operator upgrade steps](authentication/security_review.md#upgrade-an-existing-installation) ·
[Adapter upgrade steps](storage_adapter_sdk.md#upgrading-from-07-to-011)

Maintainers can find the publishing and compatibility gates in
[releasing Hubuum](releasing.md), [operational contracts](operational_contracts.md),
and the [Rust API boundary](rust_api_boundary.md).
