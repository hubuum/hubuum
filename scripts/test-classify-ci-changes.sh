#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
classifier="$repo_root/scripts/classify-ci-changes.sh"

assert_flag() {
  local output="$1"
  local flag="$2"
  local expected="$3"

  if ! grep --fixed-strings --line-regexp --quiet "$flag=$expected" <<< "$output"; then
    echo "Expected $flag=$expected, got:" >&2
    echo "$output" >&2
    exit 1
  fi
}

assert_literal_include_is_code() {
  local source_path="$1"
  local invocation="$2"
  local relative_path="${invocation#*\"}"
  relative_path="${relative_path%%\"*}"

  local source_dir
  source_dir="$repo_root/$(dirname "$source_path")"
  local include_dir
  include_dir="$(cd "$source_dir/$(dirname "$relative_path")" && pwd -P)"
  local include_path
  include_path="$include_dir/$(basename "$relative_path")"

  case "$include_path" in
    "$repo_root"/*)
      include_path="${include_path#"$repo_root"/}"
      ;;
    *)
      return
      ;;
  esac

  local output
  output="$(bash "$classifier" "$include_path")"
  assert_flag "$output" code true
  assert_flag "$output" rust true
}

# Filesystem adapter implementation and native fault tests remain production
# inputs even though selecting it for task outputs is a separate activation.
for expiry_input in .github/workflows/history-expiry-qualification.yml \
  .github/workflows/history-census-qualification.yml tests/python/integration/history_census.py \
  tests/python/integration/history_expiry.py tests/restore_contract/history_expiry_qualification.rs \
  tests/restore_contract/history_expiry_qualification/replica.rs \
  tests/restore_contract/history_expiry_qualification/metadata.rs \
  tests/restore_contract/history_expiry_qualification/authority.rs; do
  expiry_output="$(bash "$classifier" "$expiry_input")"
  assert_flag "$expiry_output" code true
  assert_flag "$expiry_output" rust true
  assert_flag "$expiry_output" container true
done

for filesystem_path in crates/hubuum-artifacts/src/filesystem.rs \
  crates/hubuum-artifacts/src/filesystem/tests.rs crates/hubuum-artifacts/Cargo.toml; do
  filesystem_output="$(bash "$classifier" "$filesystem_path")"
  assert_flag "$filesystem_output" code true
  assert_flag "$filesystem_output" rust true
  assert_flag "$filesystem_output" container true
  assert_flag "$filesystem_output" artifacts true
done

filesystem_benchmark="$(bash "$classifier" crates/hubuum-artifacts/benches/filesystem_artifact_storage_criterion.rs)"
assert_flag "$filesystem_benchmark" code true
assert_flag "$filesystem_benchmark" rust true
assert_flag "$filesystem_benchmark" benchmarks true

for auth_contract_input in docs/authentication/openapi.proposed.json docs/authentication/fixtures.json; do
  auth_contract_output="$(bash "$classifier" "$auth_contract_input")"
  assert_flag "$auth_contract_output" code true
  assert_flag "$auth_contract_output" documentation true
  assert_flag "$auth_contract_output" rust false
  assert_flag "$auth_contract_output" container false
  assert_flag "$auth_contract_output" openapi false
done

for oidc_input in tests/python/integration/auth_transport.py tests/python/integration/keycloak.py tests/python/unit/tooling/test_keycloak_fixture.py \
  tests/python/integration/oauth.py tests/python/unit/tooling/test_oauth_fixture.py \
  crates/hubuum-auth-oauth/src/lib.rs crates/hubuum-auth-core/src/protocol/transport.rs \
  crates/hubuum-auth-oidc/tests/fixtures/signing.pem; do
  oidc_output="$(bash "$classifier" "$oidc_input")"
  assert_flag "$oidc_output" code true
  assert_flag "$oidc_output" container true
done

for operator_path in observability/prometheus/alerts.json observability/prometheus/tests.json \
  observability/dashboards/overview.json scripts/observability.py; do
  operator_output="$(bash "$classifier" "$operator_path")"
  assert_flag "$operator_output" code true
  assert_flag "$operator_output" container true
done

for transport_path in tests/python/integration/event_transports.py tests/python/support/event_services.py \
  tests/python/unit/tooling/test_event_transport_runner.py tests/event_transport_contract.rs tests/integration_services/mod.rs; do
  transport_output="$(bash "$classifier" "$transport_path")"
  assert_flag "$transport_output" code true
done

for authorization_path in src/tasks/import_authorization.rs src/tests/permissions/candidate_paging.rs \
  src/tests/storage_contract/history_access.rs src/services/remote_targets/invocation.rs \
  src/services/history/computed.rs src/tests/storage_contract/history_computed.rs src/api/v1/handlers/classes/history_computed.rs \
  src/api/v1/handlers/classes/history_relations.rs src/tests/storage_contract/history_relations.rs \
  src/api/v1/handlers/classes/history_population.rs src/api/v1/handlers/classes/history_name.rs src/services/history/name.rs \
  src/tests/storage_contract/history_population.rs src/tests/storage_contract/history_fixtures.rs src/tests/storage_contract/history_name.rs \
  src/api/v1/handlers/tasks.rs src/api/v1/handlers/tasks/discovery.rs tests/api_jobs_suite/tasks.rs; do
  authorization_output="$(bash "$classifier" "$authorization_path")"
  assert_flag "$authorization_output" code true
  assert_flag "$authorization_output" treetop_conformance true
done

for archive_input in src/api/v1/handlers/archive_queries.rs src/models/lifecycle_capabilities.rs \
  src/services/history/archive/output.rs src/services/history/archive/submission.rs \
  crates/hubuum-storage-core/src/history_archive.rs crates/hubuum-storage-core/src/history_archive/task.rs crates/hubuum-storage-core/src/history_archive/migration_preview.rs \
  crates/hubuum-storage-core/src/backup_snapshot.rs crates/hubuum-domain/src/logical_identity.rs; do
  archive_output="$(bash "$classifier" "$archive_input")"
  assert_flag "$archive_output" openapi true
  assert_flag "$archive_output" rust true
done
assert_flag "$(bash "$classifier" src/api/v1/handlers/archive_queries.rs)" treetop_conformance true

for policy_input in src/models/history_lifecycle.rs src/api/v1/handlers/history_lifecycle.rs \
  crates/hubuum-storage-core/src/history_lifecycle.rs crates/hubuum-storage-core/src/history_lifecycle/policy.rs \
  crates/hubuum-storage-core/src/history_lifecycle/authorization.rs \
  crates/hubuum-storage-core/src/history_lifecycle/authorization/tests.rs \
  crates/hubuum-storage-core/src/history_lifecycle/online/scan.rs \
  crates/hubuum-storage-core/src/history_lifecycle/task.rs \
  crates/hubuum-storage-core/src/history_lifecycle/task/tests.rs \
  crates/hubuum-domain/src/task_kind.rs \
  crates/hubuum-storage-core/src/record_identity.rs crates/hubuum-storage-core/src/logical_identity.rs; do
  policy_output="$(bash "$classifier" "$policy_input")"
  assert_flag "$policy_output" code true
  assert_flag "$policy_output" rust true
  assert_flag "$policy_output" openapi true
  assert_flag "$policy_output" operational_contract true
  assert_flag "$policy_output" container true
done

for policy_storage_input in crates/hubuum-storage-postgres/tests/history_lifecycle.rs \
  crates/hubuum-storage-postgres/tests/history_expiry/mod.rs \
  crates/hubuum-storage-postgres/tests/history_expiry/bounded_scan.rs \
  crates/hubuum-storage-postgres/tests/history_expiry/task.rs \
  crates/hubuum-storage-postgres/tests/history_expiry/task/removal_race.rs \
  crates/hubuum-storage-postgres/src/operations/history_expiry_task.rs \
  crates/hubuum-storage-memory/src/history_lifecycle/expiry/task_tests.rs \
  src/services/deletion_recovery/history_expiry.rs \
  crates/hubuum-storage-memory/src/history_lifecycle/expiry/progress_tests.rs \
  crates/hubuum-storage-postgres/src/runtime/history_publication.rs \
  crates/hubuum-storage-postgres/migrations/2026-11-19-000002_history_lifecycle/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-19-000002_history_lifecycle/down.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-27-000002_history_expiry_projection/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-27-000002_history_expiry_projection/down.sql; do
  policy_storage_output="$(bash "$classifier" "$policy_storage_input")"
  assert_flag "$policy_storage_output" code true
  assert_flag "$policy_storage_output" rust true
done

for checkpoint_input in \
  crates/hubuum-storage-postgres/migrations/2026-12-01-000001_archive_history_and_erasure/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-12-01-000001_archive_history_and_erasure/down.sql \
  crates/hubuum-storage-postgres/migrations/2026-12-02-000001_archive_retrieval/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-12-02-000001_archive_retrieval/down.sql; do
  checkpoint_output="$(bash "$classifier" "$checkpoint_input")"
  assert_flag "$checkpoint_output" rust true
  assert_flag "$checkpoint_output" container true
done

history_projection_output="$(bash "$classifier" src/models/history_lifecycle/operation_response_tests.rs)"
assert_flag "$history_projection_output" code true
assert_flag "$history_projection_output" rust true
assert_flag "$history_projection_output" container true

# The history capability is embedded in the finite operational metrics catalog.
history_catalog_output="$(bash "$classifier" src/storage/context/history_lifecycle.rs)"
assert_flag "$history_catalog_output" code true
assert_flag "$history_catalog_output" rust true
assert_flag "$history_catalog_output" operational_contract true

for planner_test in src/tasks/tests/import_execution.rs src/tasks/tests/import_planning.rs; do
  planner_output="$(bash "$classifier" "$planner_test")"
  assert_flag "$planner_output" rust true
done

for history_handler in src/models/history/computed.rs src/api/v1/handlers/classes/history_computed.rs src/api/v1/handlers/classes/history_population.rs src/api/v1/handlers/classes/history_relations.rs crates/hubuum-storage-core/src/api_request_admission.rs src/middlewares/api_request_admission.rs src/models/runtime_settings/discovery.rs; do
  history_output="$(bash "$classifier" "$history_handler")"
  assert_flag "$history_output" openapi true
done

for cursor_input in crates/hubuum-storage-postgres/src/cursor/query_plan_tests.rs \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000005_managed_deletion_cleanup/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000005_managed_deletion_cleanup/down.sql \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000004_deletion_execution_fence/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000004_deletion_execution_fence/down.sql \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000003_deletion_recovery_gate/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000003_deletion_recovery_gate/down.sql \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000002_deletion_authority/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000002_deletion_authority/down.sql \
  crates/hubuum-storage-postgres/migrations/2026-09-13-000001_byte_ordered_cursor_indexes/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-09-13-000001_byte_ordered_cursor_indexes/down.sql; do
  cursor_output="$(bash "$classifier" "$cursor_input")"
  assert_flag "$cursor_output" code true
  assert_flag "$cursor_output" container true
  assert_flag "$cursor_output" artifacts true
done

for artifact_input in crates/hubuum-artifacts/Cargo.toml \
  crates/hubuum-storage-core/src/artifacts/error_tests.rs \
  crates/hubuum-artifacts/src/owned.rs crates/hubuum-artifacts/src/owned/tests.rs \
  crates/hubuum-artifacts/tests/owned_external_provider.rs \
  crates/hubuum-artifacts/src/s3.rs crates/hubuum-artifacts/src/s3/config.rs \
  crates/hubuum-artifacts/src/s3/tests.rs \
  src/benchmark_support/history_segments.rs src/benchmark_support/history_segments/tests.rs \
  src/services/history/segments.rs src/services/history/segments/timeline.rs src/services/history/segments/tests.rs \
  src/services/history/segments/rewrite.rs src/services/history/segments/rewrite/observed.rs \
  src/services/history/segments/tests/rewrite.rs \
  src/services/history/segments/tests/rewrite/admission.rs src/services/history/segments/tests/rewrite/owned.rs \
  src/services/history/segments/tests/rewrite/whole.rs \
  src/services/history/segments/index.rs src/services/history/archive.rs \
  crates/hubuum-storage-core/src/history_archive.rs \
  crates/hubuum-storage-core/src/history_archive/migration_sources.rs \
  crates/hubuum-storage-core/src/history_archive/migration_task.rs \
  crates/hubuum-storage-core/src/history_archive/tests/migration.rs \
  crates/hubuum-storage-memory/src/history_archive/migration.rs \
  src/services/history/archive/migration.rs \
  crates/hubuum-storage-postgres/src/operations/history_expiry_task/admission/migration.rs \
  crates/hubuum-storage-core/src/history_archive/primary_observation.rs \
  crates/hubuum-storage-core/src/history_archive/primary_observation/tests.rs \
  crates/hubuum-storage-core/src/history_archive/tests.rs \
  crates/hubuum-storage-postgres/src/backend/history_archive.rs \
  crates/hubuum-storage-postgres/src/backend/history_archive/hot.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-03-000004_history_archive_reads/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-03-000004_history_archive_reads/down.sql \
  examples/history_segments.rs \
  crates/hubuum-storage-core/src/artifacts/manifest.rs crates/hubuum-artifacts/tests/protocol.rs \
  crates/hubuum-artifacts/src/producer.rs src/backups/producer.rs \
  src/backups/producer/tests.rs \
  crates/hubuum-storage-core/src/artifacts/backup.rs crates/hubuum-storage-memory/src/artifacts.rs \
  crates/hubuum-storage-postgres/src/operations/backup_artifacts.rs \
  crates/hubuum-templates/src/spool.rs crates/hubuum-templates/src/spool/file.rs \
  src/config/artifacts.rs src/services/artifacts.rs \
  src/storage/context/artifacts.rs src/tasks/tests/artifact_pipeline.rs \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000001_artifact_outputs/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-10-29-000001_artifact_outputs/down.sql \
  crates/hubuum-storage-postgres/src/artifacts.rs crates/hubuum-storage-postgres/tests/artifacts.rs \
  crates/hubuum-storage-postgres/migrations/2026-10-27-000002_artifact_staging/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-10-27-000002_artifact_staging/down.sql; do
  artifact_output="$(bash "$classifier" "$artifact_input")"
  assert_flag "$artifact_output" code true
  assert_flag "$artifact_output" rust true
  assert_flag "$artifact_output" container true
  assert_flag "$artifact_output" artifacts true
done

s3_benchmark_output="$(bash "$classifier" crates/hubuum-artifacts/benches/s3_artifact_storage_criterion.rs)"
assert_flag "$s3_benchmark_output" benchmarks true
for s3_fixture in tests/python/integration/s3_artifacts.py tests/python/support/s3_retrieval.py; do
  s3_fixture_output="$(bash "$classifier" "$s3_fixture")"
  assert_flag "$s3_fixture_output" code true
  assert_flag "$s3_fixture_output" rust true
  assert_flag "$s3_fixture_output" container true
done

artifact_restore_output="$(bash "$classifier" src/tests/storage_contract/artifacts.rs tests/restore_contract/artifacts.rs)"
assert_flag "$artifact_restore_output" code true
assert_flag "$artifact_restore_output" rust true
artifact_driver_output="$(bash "$classifier" tests/python/integration/artifact_pipeline.py)"
assert_flag "$artifact_driver_output" code true
assert_flag "$artifact_driver_output" container true
artifact_driver_unit_output="$(bash "$classifier" tests/python/unit/tooling/test_artifact_pipeline.py)"
assert_flag "$artifact_driver_unit_output" code true
assert_flag "$artifact_driver_unit_output" rust false
for deletion_input in crates/hubuum-storage-core/src/deletion_control.rs \
  crates/hubuum-storage-core/src/deletion_control/cleanup.rs \
  crates/hubuum-storage-memory/src/deletion_control.rs \
  crates/hubuum-storage-memory/src/deletion_control/tests.rs \
  crates/hubuum-storage-postgres/tests/deletion_control.rs \
  src/application/runtime_shutdown_tests.rs \
  src/middlewares/maintenance/tests.rs \
  src/services/deletion_recovery/cleanup.rs \
  src/services/deletion_recovery/cleanup/tests.rs \
  src/services/deletion_recovery/repository.rs \
  src/services/deletion_recovery/tests.rs src/config/control_recovery.rs; do
  deletion_output="$(bash "$classifier" "$deletion_input")"
  assert_flag "$deletion_output" code true
  assert_flag "$deletion_output" rust true
done

for regex_input in crates/hubuum-storage-postgres/tests/regex_pattern.rs \
  src/tests/storage_contract/regex.rs \
  crates/hubuum-regex/src/lib.rs crates/hubuum-regex/src/conformance.rs \
  crates/hubuum-regex/Cargo.toml \
  crates/hubuum-storage-memory/src/regex_compiler.rs \
  crates/hubuum-storage-postgres/src/regex_compiler.rs; do
  regex_output="$(bash "$classifier" "$regex_input")"
  assert_flag "$regex_output" code true
  assert_flag "$regex_output" rust true
done

for fuzz_input in fuzz/Cargo.toml fuzz/Cargo.lock fuzz/fuzz_targets/regex_pattern.rs \
  fuzz/fuzz_targets/regex_backends.rs fuzz/examples/seed.rs fuzz/tests/limits.rs \
  fuzz/src/lib.rs fuzz/src/tests.rs \
  fuzz/regex.dict fuzz/regressions/regex_pattern/example \
  .github/workflows/regex-fuzz.yml; do
  fuzz_output="$(bash "$classifier" "$fuzz_input")"
  assert_flag "$fuzz_output" code true
  assert_flag "$fuzz_output" regex_fuzz true
  assert_flag "$fuzz_output" container false
done

for fuzz_dependency in crates/hubuum-regex/src/lib.rs \
  crates/hubuum-storage-postgres/src/regex_compiler.rs \
  crates/hubuum-storage-memory/src/regex_compiler.rs \
  crates/hubuum-domain/Cargo.toml crates/hubuum-storage-core/build.rs \
  .cargo/config.toml rust-toolchain.toml Cargo.toml Cargo.lock \
  scripts/classify-ci-changes.sh scripts/ci-changed-paths.sh deny.toml \
  scripts/run-cargo-deny.sh scripts/check-supply-chain-policy.py \
  .github/supply-chain-tools.env .github/supply-chain-exceptions.json; do
  fuzz_output="$(bash "$classifier" "$fuzz_dependency")"
  assert_flag "$fuzz_output" regex_fuzz true
done

# Both runners supply the isolated databases used by Rust restore/archive contracts.
for restore_fixture in run_tests.sh tests/python/integration/rust_tests.py; do
  restore_fixture_output="$(bash "$classifier" "$restore_fixture")"
  assert_flag "$restore_fixture_output" code true
  assert_flag "$restore_fixture_output" rust true
done

assert_flag "$(bash "$classifier" docs/testing.md)" regex_fuzz false
for unrelated_crate in crates/hubuum-domain/src/lib.rs \
  crates/hubuum-storage-postgres/src/operations/tasks.rs crates/hubuum-query/src/parse.rs; do
  assert_flag "$(bash "$classifier" "$unrelated_crate")" regex_fuzz false
done
assert_flag "$(bash "$classifier" new-build-input.bin)" regex_fuzz true

for corpus_path in .gitattributes test-corpora/comprehensive.json test-corpora/comprehensive.manifest.json \
  tests/python/integration/api_admission.py \
  test-corpora/recipe.json test-corpora/README.md tests/python/integration/corpus.py tests/python/unit/tooling/test_corpus.py \
  docs/assets/atlas/atlas.import.json docs/assets/atlas/atlas.backup.json \
  docs/assets/atlas/atlas.manifest.json docs/getting-started/example-dataset.md \
  tests/python/integration/atlas.py tests/python/unit/tooling/test_atlas.py \
  tests/python/integration/task_reconnect.py; do
  corpus_output="$(bash "$classifier" "$corpus_path")"
  assert_flag "$corpus_output" code true
  assert_flag "$corpus_output" container true
  assert_flag "$corpus_output" scale_benchmark false
done

# This fixture is also read directly by the Rust backup verifier regression.
assert_flag "$(bash "$classifier" test-corpora/comprehensive.json)" rust true
assert_flag "$(bash "$classifier" .gitattributes)" rust true
assert_flag "$(bash "$classifier" tests/python/unit/tooling/test_lifecycle_fixture_checkout.py)" code true

docs_output="$(bash "$classifier" README.md AGENTS.md docs/development.md)"
assert_flag "$docs_output" markdown true
assert_flag "$docs_output" documentation true
assert_flag "$docs_output" code false
assert_flag "$docs_output" rust_api_policy false
assert_flag "$docs_output" artifacts false
assert_flag "$docs_output" treetop_conformance false

for site_input in zensical.toml docs/assets/stylesheets/extra.css \
  .github/docs-tools.env .github/workflows/docs.yml scripts/docs.sh; do
  site_output="$(bash "$classifier" "$site_input")"
  assert_flag "$site_output" documentation true
  assert_flag "$site_output" code false
  assert_flag "$site_output" container false
  assert_flag "$site_output" artifacts false
done

for shared_input in .python-version scripts/check-python-version.py \
  scripts/classify-ci-changes.sh scripts/test-classify-ci-changes.sh; do
  shared_output="$(bash "$classifier" "$shared_input")"
  assert_flag "$shared_output" documentation true
done

for document_input in docs/new-page.md docs/deleted-page.md docs/openapi.json \
  observability/README.md observability/runbooks/task-queue.md \
  observability/runbooks/new-runbook.md \
  docs/storage_boundary/contract.md docs/generated/project_inventory.json; do
  document_output="$(bash "$classifier" "$document_input")"
  assert_flag "$document_output" documentation true
done

# Python tooling also runs for Markdown changes so newly marked Atlas data
# snippets are checked without maintaining a second list of documentation paths.
atlas_example_output="$(bash "$classifier" docs/getting-started/first-requests.md)"
assert_flag "$atlas_example_output" markdown true
assert_flag "$atlas_example_output" documentation true

unrelated_output="$(bash "$classifier" src/main.rs README.md)"
assert_flag "$unrelated_output" documentation false

unknown_site_input="$(bash "$classifier" new-site-input.txt)"
assert_flag "$unknown_site_input" documentation true

python_version_output="$(bash "$classifier" .python-version)"
for flag in code openapi operational_contract container artifacts benchmarks runtime_benchmark treetop_conformance; do
  assert_flag "$python_version_output" "$flag" true
done

for python_tool in scripts/check-python-version.py tests/python/unit/tooling/test_python_version.py; do
  python_tool_output="$(bash "$classifier" "$python_tool")"
  assert_flag "$python_tool_output" code true
done

for probe_path in scripts/single-host-rollout.sh scripts/test-single-host-rollout.sh \
  scripts/test-single-host-zero-downtime.sh scripts/test-adjacent-release-upgrade.sh \
  crates/hubuum-storage-postgres/src/migrations.rs scripts/single-host-health-probe.py tests/python/unit/deployment/test_health_probe.py \
  scripts/install-single-host.sh scripts/update-single-host.sh tests/python/unit/deployment/test_image_tags.py \
  tests/python/unit/deployment/test_rollout.py \
  scripts/single-host-monitoring.sh scripts/observability.py \
  tests/python/integration/monitoring.py tests/python/integration/monitoring_events.py \
  tests/python/unit/monitoring/test_package.py tests/python/unit/monitoring/test_events.py \
  scripts/monitoring/generate.py scripts/monitoring/validate.py \
  scripts/monitoring/jobs.py tests/python/integration/monitoring_fixture.py \
  tests/python/unit/deployment/test_monitoring.py scripts/monitoring/__init__.py \
  observability/manifest.txt observability/dashboards/events.json \
  observability/prometheus/operator-rule.json observability/runbooks/availability.md; do
  probe_output="$(bash "$classifier" "$probe_path")"
  assert_flag "$probe_output" code true
  assert_flag "$probe_output" container true
done

for migration_policy_path in scripts/check-migration-check-replacements.py \
  tests/python/unit/policies/test_migration_replacements.py; do
  migration_policy_output="$(bash "$classifier" "$migration_policy_path")"
  assert_flag "$migration_policy_output" code true
done

policy_fixture_root="$(mktemp -d)"
trap 'rm -rf "$policy_fixture_root"' EXIT
mkdir -p "$policy_fixture_root/src"
cat > "$policy_fixture_root/Cargo.toml" <<'EOF'
[package]
name = "policy-fixture"
version = "0.0.1"
edition = "2024"
publish = true

[package.metadata.hubuum]
rust-api = "experimental-public"
policy-document = "docs/public-api.md"

[workspace]
EOF
: > "$policy_fixture_root/src/lib.rs"

deleted_policy_document_output="$(
  RUST_API_POLICY_ROOT="$policy_fixture_root" \
    bash "$classifier" docs/public-api.md
)"
assert_flag "$deleted_policy_document_output" markdown true
assert_flag "$deleted_policy_document_output" code false
assert_flag "$deleted_policy_document_output" rust_api_policy true

moved_policy_document_output="$(
  RUST_API_POLICY_ROOT="$policy_fixture_root" \
    bash "$classifier" docs/public-api.md docs/moved-public-api.md
)"
assert_flag "$moved_policy_document_output" markdown true
assert_flag "$moved_policy_document_output" code false
assert_flag "$moved_policy_document_output" rust_api_policy true

python3 - "$repo_root/.github/workflows/ci.yml" <<'PY'
import sys
from pathlib import Path

workflow = Path(sys.argv[1]).read_text(encoding="utf-8")
start = workflow.index("\n  rust-api-policy:\n")
end = workflow.index("\n  lint:\n", start)
job = workflow[start:end]
condition = "needs.changes.outputs.rust_api_policy == 'true'"
if job.count(condition) != 1:
    raise SystemExit("Rust API policy job must consume rust_api_policy exactly once")
PY

querying_docs_output="$(bash "$classifier" docs/querying.md)"
assert_flag "$querying_docs_output" markdown true
assert_flag "$querying_docs_output" code true
assert_flag "$querying_docs_output" artifacts false

storage_contract_docs_output="$(bash "$classifier" \
  docs/storage_boundary.md \
  docs/storage_boundary/contract.md \
  docs/storage_boundary/semantic-coverage.toml)"
assert_flag "$storage_contract_docs_output" markdown true
assert_flag "$storage_contract_docs_output" code true
assert_flag "$storage_contract_docs_output" container false
assert_flag "$storage_contract_docs_output" artifacts false
assert_flag "$storage_contract_docs_output" benchmarks false

# Moving a storage scenario into a child module must retain its validation tier.
for suite in storage_contract application_boundary storage_performance; do
  while IFS= read -r scenario; do
    scenario_flags="$(bash "$classifier" "$scenario")"
    assert_flag "$scenario_flags" rust true
  done < <(find "src/tests/$suite" -type f -name '*.rs')
done

markdown_config_output="$(bash "$classifier" .markdownlint.json)"
assert_flag "$markdown_config_output" markdown true
assert_flag "$markdown_config_output" code false

supply_chain_output="$(bash "$classifier" \
  deny.toml \
  .trivyignore \
  .github/supply-chain-tools.env \
  scripts/generate-container-evidence.sh \
  scripts/install-cargo-semver-checks.sh \
  scripts/test-generate-container-evidence.sh \
  tests/python/unit/policies/test_supply_chain.py)"
assert_flag "$supply_chain_output" code true
assert_flag "$supply_chain_output" container true
assert_flag "$supply_chain_output" artifacts true
assert_flag "$supply_chain_output" benchmarks false

supply_chain_docs_output="$(bash "$classifier" SECURITY.md docs/supply-chain-security.md)"
assert_flag "$supply_chain_docs_output" markdown true
assert_flag "$supply_chain_docs_output" code true
assert_flag "$supply_chain_docs_output" container true
assert_flag "$supply_chain_docs_output" artifacts true

rust_api_policy_output="$(bash "$classifier" \
  scripts/check-rust-api-policy.py \
  tests/python/unit/policies/test_rust_api.py \
  scripts/check-crates-io-baseline.py \
  tests/python/unit/policies/test_crates_io_baseline.py)"
assert_flag "$rust_api_policy_output" code true
assert_flag "$rust_api_policy_output" container false
assert_flag "$rust_api_policy_output" artifacts false
assert_flag "$rust_api_policy_output" benchmarks false

openapi_output="$(bash "$classifier" docs/openapi.json)"
assert_flag "$openapi_output" openapi true
assert_flag "$openapi_output" operational_contract false
assert_flag "$openapi_output" code true

openapi_policy_output="$(bash "$classifier" \
  .github/openapi-breaking-exceptions.json \
  .github/oasdiff-severity-levels.txt \
  scripts/check-openapi-compatibility.sh \
  scripts/install-oasdiff.sh \
  scripts/resolve-openapi-baseline.sh \
  scripts/test-openapi-compatibility.sh)"
assert_flag "$openapi_policy_output" openapi true
assert_flag "$openapi_policy_output" code true
assert_flag "$openapi_policy_output" container false
assert_flag "$openapi_policy_output" artifacts false

operational_contract_output="$(bash "$classifier" \
  CHANGELOG.md \
  docs/operational-contract.json \
  docs/metrics-reference.md \
  .github/operational-contract-breaking-exceptions.json \
  scripts/check-operational-contract-compatibility.py \
  scripts/resolve-operational-contract-baseline.sh \
  scripts/test-operational-contract-github-api.sh \
  tests/python/unit/policies/test_operational_contract.py \
  scripts/test-operational-contract-compatibility.sh)"
assert_flag "$operational_contract_output" operational_contract true
assert_flag "$operational_contract_output" code true
assert_flag "$operational_contract_output" container false
assert_flag "$operational_contract_output" artifacts false

changelog_output="$(bash "$classifier" CHANGELOG.md)"
assert_flag "$changelog_output" markdown true
assert_flag "$changelog_output" documentation true
assert_flag "$changelog_output" code false
assert_flag "$changelog_output" openapi true
assert_flag "$changelog_output" operational_contract true

ci_workflow_output="$(bash "$classifier" .github/workflows/ci.yml)"
assert_flag "$ci_workflow_output" code true
assert_flag "$ci_workflow_output" openapi true
assert_flag "$ci_workflow_output" operational_contract true
assert_flag "$ci_workflow_output" container true
assert_flag "$ci_workflow_output" artifacts true

embedded_doc_output="$(bash "$classifier" docs/export_template_guide.md)"
assert_flag "$embedded_doc_output" markdown true
assert_flag "$embedded_doc_output" code true
assert_flag "$embedded_doc_output" container true
assert_flag "$embedded_doc_output" artifacts true

test_output="$(bash "$classifier" tests/api_core_data_suite/querying.rs)"
assert_flag "$test_output" code true
assert_flag "$test_output" container false
assert_flag "$test_output" artifacts false
assert_flag "$test_output" benchmarks false

source_output="$(bash "$classifier" src/api/v1/mod.rs)"
assert_flag "$source_output" code true
assert_flag "$source_output" container true
assert_flag "$source_output" artifacts true
assert_flag "$source_output" benchmarks true
assert_flag "$source_output" runtime_benchmark true
assert_flag "$source_output" operational_contract true
assert_flag "$source_output" treetop_conformance false

for limiter_input in src/middlewares/rate_limit/reservation.rs \
  src/middlewares/rate_limit/tests.rs \
  src/middlewares/rate_limit/tests/cancellation.rs \
  src/middlewares/rate_limit/tests/valkey_cancellation.rs; do
  limiter_output="$(bash "$classifier" "$limiter_input")"
  assert_flag "$limiter_output" code true
  assert_flag "$limiter_output" container true
  assert_flag "$limiter_output" operational_contract true
done

treetop_output="$(bash "$classifier" \
  .github/treetop-conformance.env \
  docs/treetop/schema.json \
  src/config/environment.rs \
  src/permissions/treetop/mod.rs \
  src/models/token_scope.rs \
  scripts/run-treetop-conformance.sh \
  tests/python/support/treetop_server.py \
  tests/python/unit/tooling/test_treetop_fixture.py)"
assert_flag "$treetop_output" code true
assert_flag "$treetop_output" markdown false
assert_flag "$treetop_output" treetop_conformance true

for probe_path in src/extractors/mod.rs src/api/v1/handlers/principals.rs \
  src/api/v1/handlers/service_accounts.rs \
  tests/api_identity_suite/administrative_authorization.rs; do
  probe_output="$(bash "$classifier" "$probe_path")"
  assert_flag "$probe_output" code true
  assert_flag "$probe_output" treetop_conformance true
done

for traversal_path in src/services/authorized_traversal.rs src/services/authorization_resources.rs src/models/traits/user.rs src/tests/search/related_objects.rs; do
  traversal_output="$(bash "$classifier" "$traversal_path")"
  assert_flag "$traversal_output" code true
  assert_flag "$traversal_output" treetop_conformance true
done

treetop_fixture_output="$(bash "$classifier" \
  docs/treetop/schema.cedarschema \
  docs/treetop/schema.json \
  docs/treetop/test-fixture.cedar)"
assert_flag "$treetop_fixture_output" code true
assert_flag "$treetop_fixture_output" treetop_conformance true

treetop_docs_output="$(bash "$classifier" docs/treetop/README.md)"
assert_flag "$treetop_docs_output" code false
assert_flag "$treetop_docs_output" markdown true
assert_flag "$treetop_docs_output" treetop_conformance true

migration_output="$(bash "$classifier" \
  crates/hubuum-storage-postgres/migrations/2026-08-03-000001_resource_revisions/up.sql)"
assert_flag "$migration_output" code true
assert_flag "$migration_output" container true
assert_flag "$migration_output" artifacts true
assert_flag "$migration_output" benchmarks true
assert_flag "$migration_output" runtime_benchmark true

benchmark_output="$(bash "$classifier" .github/workflows/benchmarks.yml)"
assert_flag "$benchmark_output" benchmarks true
assert_flag "$benchmark_output" runtime_benchmark true
assert_flag "$benchmark_output" artifacts false
assert_flag "$benchmark_output" scale_benchmark false

for benchmark_input in .github/benchmark-policy.json .github/workflows/benchmark-report.yml \
  .github/workflows/benchmark-cache.yml scripts/benchmark-policy.py scripts/benchmark-report.py \
  scripts/benchmark-cache.py scripts/benchmark_github.py \
  tests/python/unit/tooling/test_benchmark_policy.py tests/python/unit/tooling/test_benchmark_report.py \
  tests/python/unit/tooling/test_benchmark_cache.py; do
  benchmark_input_output="$(bash "$classifier" "$benchmark_input")"
  assert_flag "$benchmark_input_output" code true
  assert_flag "$benchmark_input_output" benchmarks true
  assert_flag "$benchmark_input_output" runtime_benchmark true
  assert_flag "$benchmark_input_output" container false
done

# Release-profile measurement tools and workloads are build inputs.
for profile_input in scripts/compare-release-profiles.py tests/python/unit/tooling/test_release_profiles.py; do
  profile_output="$(bash "$classifier" "$profile_input")"
  assert_flag "$profile_output" rust true
  assert_flag "$profile_output" benchmarks true
  assert_flag "$profile_output" container true
  assert_flag "$profile_output" artifacts true
done
for profile_benchmark in serialization schema search template; do
  profile_output="$(bash "$classifier" "benches/release_${profile_benchmark}_criterion.rs")"
  assert_flag "$profile_output" rust true
  assert_flag "$profile_output" benchmarks true
done

python3 - "$repo_root/.github/workflows/benchmarks.yml" <<'PY'
import re
import sys
from pathlib import Path

workflow = Path(sys.argv[1]).read_text(encoding="utf-8")


def job(name):
    start = workflow.index(f"\n  {name}:\n")
    return re.split(r"\n  [\w-]+:\n", workflow[start + 1:], maxsplit=1)[0]


def build_inputs(name):
    block = job(name)
    implementation = re.search(r"^    uses: (\S+)", block, re.MULTILINE).group(1)
    block = block.split("\n    with:\n", 1)[1]
    inputs = {
        key: value.strip()
        for key, value in re.findall(
            r"^      (\w+):([\s\S]*?)(?=^      \w+:|\Z)", block, re.MULTILINE
        )
    }
    # Measurement/reporting controls can differ; all build inputs must match,
    # including future toolchain, feature, and external-input declarations.
    for key in tuple(inputs):
        if key.startswith(("criterion_", "regression_")) or key in {
            "fail_on_regression", "compile_only", "comment_mode", "cache_save",
            "cache_save_build", "cache_save_executables", "profile",
            "benchmark_config_json", "select_tags_json", "select_targets_json", "base_sha"
        }:
            del inputs[key]
    return implementation, inputs


if build_inputs("benchmarks") != build_inputs("warm-cache"):
    raise SystemExit("PR benchmark and main cache-warming build inputs must match")
if "inputs.warm_only" not in job("changes"):
    raise SystemExit("PR change classification must not run during cache warming")
for required in (
    "github.ref == 'refs/heads/main'",
    "github.event_name == 'push'",
    "github.event_name == 'workflow_dispatch'",
    "needs.warm-cache-changes.outputs.benchmarks == 'true'",
    "compile_only: true",
    "comment_mode: never",
):
    if required not in job("warm-cache"):
        raise SystemExit(f"Benchmark cache warming is missing: {required}")
PY

scale_benchmark_output="$(bash "$classifier" \
  .github/workflows/scale-benchmarks.yml \
  .github/workflows/scheduler-benchmarks.yml \
  scale-benchmarks/profiles/large.toml \
  scale-benchmarks/profiles/huge.toml \
  scale-benchmarks/sensitivity-v1.toml \
  scale-benchmarks/workloads/v1.toml \
  scale-benchmarks/lifecycle/dataset-v1.toml \
  scale-benchmarks/lifecycle/workload-v1.toml \
  crates/hubuum-scale-benchmark/src/runner.rs \
  crates/hubuum-scale-benchmark/src/lifecycle_process.rs \
  crates/hubuum-scale-core/src/lib.rs \
  crates/hubuum-scale-core/src/lifecycle.rs \
  crates/hubuum-storage-postgres/src/scale_benchmark.rs \
  crates/hubuum-storage-postgres/src/scale_benchmark/history_baselines.sql \
  crates/hubuum-storage-postgres/src/scale_benchmark/lifecycle.rs)"
assert_flag "$scale_benchmark_output" code true
assert_flag "$scale_benchmark_output" benchmarks true
assert_flag "$scale_benchmark_output" runtime_benchmark false
assert_flag "$scale_benchmark_output" scale_benchmark true
assert_flag "$scale_benchmark_output" container false
assert_flag "$scale_benchmark_output" artifacts false

for lifecycle_input in \
  scale-benchmarks/lifecycle/dataset-v1.toml \
  scale-benchmarks/lifecycle/workload-v1.toml \
  scale-benchmarks/lifecycle/task-retention-v1.json \
  crates/hubuum-scale-benchmark/src/task_retention.rs \
  crates/hubuum-scale-benchmark/src/task_retention_observe.rs \
  crates/hubuum-scale-benchmark/src/task_retention_observe/refill.rs \
  crates/hubuum-scale-benchmark/src/task_retention_probes.rs \
  crates/hubuum-scale-benchmark/src/task_retention_safety.rs \
  crates/hubuum-scale-core/src/lifecycle.rs \
  crates/hubuum-storage-postgres/src/scale_benchmark/lifecycle.rs \
  crates/hubuum-storage-postgres/src/scale_benchmark/task_retention.rs \
  crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql; do
  lifecycle_output="$(bash "$classifier" "$lifecycle_input")"
  assert_flag "$lifecycle_output" rust true
  assert_flag "$lifecycle_output" scale_benchmark true
  assert_flag "$lifecycle_output" container false
done

for retention_driver in .github/workflows/task-retention-qualification.yml tests/python/integration/task_retention.py \
  tests/python/integration/task_scaling.py tests/python/support/task_scaling.py tests/python/support/admission_stages.py \
  tests/python/support/admission_sessions.py tests/python/support/task_effects.py tests/python/support/task_retention_recovery.py \
  tests/python/support/task_retention_safety.py; do
  retention_driver_output="$(bash "$classifier" "$retention_driver")"
  assert_flag "$retention_driver_output" code true
  assert_flag "$retention_driver_output" rust true
  assert_flag "$retention_driver_output" container true
  assert_flag "$retention_driver_output" scale_benchmark true
done

affinity_image_output="$(bash "$classifier" scale-benchmarks/lifecycle/affinity.Dockerfile)"
assert_flag "$affinity_image_output" code true
assert_flag "$affinity_image_output" rust true
assert_flag "$affinity_image_output" container true
assert_flag "$affinity_image_output" scale_benchmark true

for scale_manifest in crates/hubuum-scale-benchmark/Cargo.toml crates/hubuum-scale-core/Cargo.toml; do
  scale_manifest_output="$(bash "$classifier" "$scale_manifest")"
  assert_flag "$scale_manifest_output" scale_benchmark true
  assert_flag "$scale_manifest_output" rust true
  assert_flag "$scale_manifest_output" container true
  assert_flag "$scale_manifest_output" artifacts true
done

python3 - "$repo_root/.github/workflows/scale-benchmarks.yml" <<'PY'
import sys
from pathlib import Path

workflow = Path(sys.argv[1]).read_text(encoding="utf-8")
required = [
    "ci:scale-large",
    "ci:scale-huge",
    "workflow_dispatch:",
    "schedule:",
    "17 3 * * 2",
    "43 3 1 * *",
    "sensitivity-plan",
    "summarize-sensitivity",
    "--add-classes",
    "--add-object-heavy-objects",
    "--add-concentrated-object-relations",
    "--add-dense-object-relations",
    "baseline.json",
    "Scale Growth Report",
    "rust-pr-bench",
    "hubuum-scale-pr-bench",
    "pull-requests: write",
    "cancel-in-progress: true",
]
missing = [token for token in required if token not in workflow]
if missing:
    raise SystemExit(f"scale workflow is missing required controls: {missing}")
for generic_label in ("ci:full", "ci:benchmarks"):
    if generic_label in workflow:
        raise SystemExit(f"{generic_label} must not enable the scale workflow")
for regression_control in ("BASE_SHA", "target/scale-base"):
    if regression_control in workflow:
        raise SystemExit(
            f"{regression_control} belongs to code-regression CI, not scale-growth CI"
        )
PY

storage_benchmark_output="$(
  bash "$classifier" benches/storage_postgres_criterion.rs
)"
assert_flag "$storage_benchmark_output" code true
assert_flag "$storage_benchmark_output" benchmarks true
assert_flag "$storage_benchmark_output" runtime_benchmark false
assert_flag "$storage_benchmark_output" artifacts false

runtime_check_output="$(
  bash "$classifier" src/bin/runtime_behavior_check.rs
)"
assert_flag "$runtime_check_output" code true
assert_flag "$runtime_check_output" benchmarks true
assert_flag "$runtime_check_output" runtime_benchmark true
assert_flag "$runtime_check_output" scale_benchmark false
assert_flag "$runtime_check_output" artifacts true

classifier_output="$(bash "$classifier" scripts/classify-ci-changes.sh)"
assert_flag "$classifier_output" code true
assert_flag "$classifier_output" benchmarks true
assert_flag "$classifier_output" runtime_benchmark true
assert_flag "$classifier_output" scale_benchmark true
assert_flag "$classifier_output" artifacts false

for windows_setup_path in scripts/install-windows-postgresql.py tests/python/unit/deployment/test_windows_postgresql.py; do
  windows_setup_output="$(bash "$classifier" "$windows_setup_path")"
  assert_flag "$windows_setup_output" code true
  assert_flag "$windows_setup_output" benchmarks false
done

docker_output="$(bash "$classifier" Dockerfile)"
assert_flag "$docker_output" code true
assert_flag "$docker_output" container true
assert_flag "$docker_output" artifacts true

for compatibility_path in scripts/test-adjacent-release-upgrade.sh \
  scripts/adjacent-release-api.sh tests/python/unit/deployment/test_adjacent_release_api.py \
  tests/python/unit/deployment/test_adjacent_release_backups.py; do
  compatibility_output="$(bash "$classifier" "$compatibility_path")"
  assert_flag "$compatibility_output" code true
  assert_flag "$compatibility_output" container true
  assert_flag "$compatibility_output" artifacts false
done

restore_drill_output="$(bash "$classifier" .github/workflows/restore-drill.yml)"
assert_flag "$restore_drill_output" code true
assert_flag "$restore_drill_output" container true
assert_flag "$restore_drill_output" artifacts false
assert_flag "$restore_drill_output" benchmarks false

unknown_output="$(bash "$classifier" future-build-input.conf)"
assert_flag "$unknown_output" code true
assert_flag "$unknown_output" container true
assert_flag "$unknown_output" artifacts true
assert_flag "$unknown_output" benchmarks true

literal_include_count=0
while IFS=: read -r source_path invocation; do
  assert_literal_include_is_code "$source_path" "$invocation"
  ((literal_include_count += 1))
done < <(
  cd "$repo_root"
  git grep --only-matching --extended-regexp \
    'include_(str|bytes)![[:space:]]*\([[:space:]]*"[^"]+"[[:space:]]*\)' \
    -- '*.rs'
)

if ((literal_include_count == 0)); then
  echo "Expected to find at least one direct include_str! or include_bytes! input." >&2
  exit 1
fi

# Project storage migrations require native adapter and production image validation.
for adapter_change_path in \
  crates/hubuum-storage-postgres/tests/archive_runtime_compatibility.rs \
  crates/hubuum-storage-postgres/migrations/2026-11-11-000001_archive_runtime_compatibility/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-11-000001_archive_runtime_compatibility/down.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-19-000001_idle_task_scheduling/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-19-000001_idle_task_scheduling/down.sql; do
  adapter_change_output="$(bash "$classifier" "$adapter_change_path")"
  assert_flag "$adapter_change_output" code true
  assert_flag "$adapter_change_output" rust true
  assert_flag "$adapter_change_output" container true
  case "$adapter_change_path" in
    */migrations/*) assert_flag "$adapter_change_output" operational_contract false ;;
    *) assert_flag "$adapter_change_output" operational_contract true ;;
  esac
done


for scheduler_report in scheduling_acceptance scheduling_integration task_scaling task_admission_batching task_checkpoint_sessions task_worker_sweeps task_cleanup_batches task_purge_preparation; do
  scheduler_report_output="$(bash "$classifier" "docs/performance/$scheduler_report.json")"
  assert_flag "$scheduler_report_output" documentation true
  for scheduler_report_flag in code rust container artifacts benchmarks; do
    assert_flag "$scheduler_report_output" "$scheduler_report_flag" false
  done
done

# Runtime hardening adds a compiled documentation input. Keep its validation.
hardening_docs="$(bash "$classifier" docs/runtime_hardening.md)"
assert_flag "$hardening_docs" code false
inventory_output="$(bash "$classifier" docs/generated/project_inventory.json)"
assert_flag "$inventory_output" code true
# The isolated worker, its tests, telemetry, and benchmark retain CI coverage.
worker_output="$(bash "$classifier" crates/hubuum-templates/src/bin/hubuum-template-worker.rs)"
assert_flag "$worker_output" container true
assert_flag "$worker_output" artifacts true
renderer_build="$(bash "$classifier" scripts/build-template-worker.sh)"
for flag in code rust benchmarks runtime_benchmark; do
  assert_flag "$renderer_build" "$flag" true
done
performance_output="$(bash "$classifier" benches/template_schema_concurrency/main.rs)"
assert_flag "$performance_output" code true
assert_flag "$performance_output" benchmarks true

async_worker_tests="$(bash "$classifier" crates/hubuum-templates/src/isolation/tests.rs)"
assert_flag "$async_worker_tests" code true
assert_flag "$async_worker_tests" container true
async_worker_metrics="$(bash "$classifier" src/observability/metrics/template.rs)"
assert_flag "$async_worker_metrics" code true
async_worker_telemetry="$(bash "$classifier" crates/hubuum-templates/tests/telemetry.rs)"
assert_flag "$async_worker_telemetry" code true

for budget_input in crates/hubuum-budget/Cargo.toml crates/hubuum-budget/src/lib.rs; do
  budget_output="$(bash "$classifier" "$budget_input")"
  assert_flag "$budget_output" rust true
  assert_flag "$budget_output" container true
  assert_flag "$budget_output" benchmarks true
done
# Shared PostgreSQL fixture modules are build inputs for both benchmark targets.
for computed_benchmark_path in benches/computed_enrichment_criterion.rs benches/support/mod.rs benches/support/postgres.rs; do
  computed_benchmark="$(bash "$classifier" "$computed_benchmark_path")"
  assert_flag "$computed_benchmark" code true
  assert_flag "$computed_benchmark" benchmarks true
done

budget_benchmark="$(bash "$classifier" benches/operation_budgets_criterion.rs)"
assert_flag "$budget_benchmark" rust true
assert_flag "$budget_benchmark" benchmarks true

# Batch protocol regressions and the shared-context benchmark must stay selected.
batch_tests="$(bash "$classifier" crates/hubuum-templates/tests/batching.rs)"
assert_flag "$batch_tests" code true
assert_flag "$batch_tests" container true
batch_benchmark="$(bash "$classifier" benches/template_schema_concurrency/main.rs)"
assert_flag "$batch_benchmark" code true
assert_flag "$batch_benchmark" benchmarks true

for schema_input in tests/python/integration/schema_budget.py \
  crates/hubuum-domain/src/json_schema.rs \
  crates/hubuum-schema-diagnostics/src/lib.rs \
  crates/hubuum-domain/src/json_schema/budget.rs \
  crates/hubuum-domain/src/json_schema/limits.rs \
  crates/hubuum-domain/src/json_schema/impact.rs \
  benches/template_schema_concurrency/main.rs; do
  schema_budget_output="$(bash "$classifier" "$schema_input")"
  assert_flag "$schema_budget_output" code true
  assert_flag "$schema_budget_output" benchmarks true
  assert_flag "$schema_budget_output" runtime_benchmark true
done
schema_inputs_output="$(bash "$classifier" \
  benches/schema_validation_criterion.rs \
  crates/hubuum-storage-postgres/migrations/2026-09-11-000001_schema_evolution/up.sql \
  src/tests/storage_contract/schema_evolution/native.rs)"
assert_flag "$schema_inputs_output" code true
assert_flag "$schema_inputs_output" benchmarks true

diagnostics_readme="$(bash "$classifier" crates/hubuum-schema-diagnostics/README.md)"
assert_flag "$diagnostics_readme" code true
assert_flag "$diagnostics_readme" container true
assert_flag "$diagnostics_readme" markdown true

repair_template_output="$(bash "$classifier" src/services/schema_evolution/repair_content.html)"
assert_flag "$repair_template_output" code true
assert_flag "$repair_template_output" container true

for impact_input in crates/hubuum-storage-core/src/schema_evolution/impact.rs \
  src/tests/storage_contract/schema_evolution/impact.rs; do
  impact_output="$(bash "$classifier" "$impact_input")"
  assert_flag "$impact_output" code true
done

report_budget_output="$(bash "$classifier" crates/hubuum-storage-core/src/schema_evolution/impact/budget.rs)"
assert_flag "$report_budget_output" code true
assert_flag "$report_budget_output" container true

schema_manifests_output="$(bash "$classifier" Cargo.toml Cargo.lock crates/hubuum-storage-core/Cargo.toml)"
assert_flag "$schema_manifests_output" code true
assert_flag "$schema_manifests_output" container true

for budget_input in src/config/schema_validation.rs src/tests/storage_contract/schema_evolution/budgets.rs; do
  budget_output="$(bash "$classifier" "$budget_input")"
  assert_flag "$budget_output" code true
done

label_output="$(bash "$classifier" crates/hubuum-domain/src/relation_label.rs)"
assert_flag "$label_output" code true
assert_flag "$label_output" rust true
assert_flag "$label_output" openapi true

budget_projection="$(bash "$classifier" src/config/running.rs)"
assert_flag "$budget_projection" openapi true

for observation_input in src/models/security_candidate.rs src/api/v1/handlers/security_candidates.rs \
  crates/hubuum-domain/src/authentication_configuration.rs src/api/v1/handlers/runtime_config.rs src/models/query_usage.rs \
  src/models/runtime_settings.rs src/api/v1/handlers/client_config.rs; do
  observation_output="$(bash "$classifier" "$observation_input")"
  assert_flag "$observation_output" rust true
  assert_flag "$observation_output" openapi true
done

for observation_test in src/storage/context/runtime_settings.rs \
  src/storage/runtime_settings.rs \
  src/middlewares/runtime_settings.rs \
  src/tests/storage_contract/runtime_settings.rs \
  crates/hubuum-storage-core/src/runtime_settings.rs \
  crates/hubuum-storage-core/src/query_observation_settings.rs \
  crates/hubuum-storage-postgres/tests/runtime_settings.rs \
  crates/hubuum-storage-postgres/migrations/2026-10-19-000001_query_observation_control/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-06-000001_runtime_settings/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-06-000001_runtime_settings/down.sql; do
  observation_output="$(bash "$classifier" "$observation_test")"
  assert_flag "$observation_output" rust true
done

for approval_path in src/api/v1/handlers/credential_approvals.rs src/models/credential_approval.rs; do
  approval_output="$(bash "$classifier" "$approval_path")"
  assert_flag "$approval_output" code true
  assert_flag "$approval_output" openapi true
  assert_flag "$approval_output" container true
done
for approval_path in src/api/v1/handlers/credential_approvals.rs src/services/credential_approvals.rs; do
  approval_output="$(bash "$classifier" "$approval_path")"
  assert_flag "$approval_output" treetop_conformance true
done

for ci_input in scripts/ci-changed-paths.sh tests/python/unit/tooling/test_ci_changed_paths.py; do
  output="$(bash "$classifier" "$ci_input")"
  assert_flag "$output" code true
  assert_flag "$output" documentation true
  assert_flag "$output" benchmarks true
done
unknown_document="$(bash "$classifier" docs/future-contract.json)"
assert_flag "$unknown_document" code true


# New tests are discovered automatically; their changed paths still need the right CI jobs.
for python_container_input in tests/python/run.py tests/python/support/__init__.py \
  tests/python/support/installer.py tests/python/integration/__init__.py \
  tests/python/integration/auth_browser_fixture.py tests/python/support/auth_browser/harness.html \
  tests/python/integration/monitoring.py tests/python/integration/monitoring_fixture.py \
  tests/python/integration/tls_listener.py \
  tests/python/unit/deployment/test_new_installer_case.py \
  tests/python/unit/monitoring/test_new_panel_case.py; do
  python_output="$(bash "$classifier" "$python_container_input")"
  assert_flag "$python_output" code true
  assert_flag "$python_output" container true
  case "$python_container_input" in
    tests/python/run.py | tests/python/support/__init__.py)
      assert_flag "$python_output" runtime_benchmark true
      assert_flag "$python_output" scale_benchmark true
      assert_flag "$python_output" treetop_conformance true
      ;;
  esac
done
python_unit_output="$(bash "$classifier" tests/python/unit/tooling/test_new_local_case.py)"
assert_flag "$python_unit_output" code true
assert_flag "$python_unit_output" container false

python3 - "$repo_root/.github/workflows/ci.yml" <<'PY'
import sys
from pathlib import Path

workflow = Path(sys.argv[1]).read_text()
unit_job = workflow.split("\n  python-tooling:\n", 1)[1].split("\n  monitoring-integration:\n", 1)[0]
assert "python3 -I -S tests/python/run.py unit" in unit_job
assert "integration monitoring" not in unit_job
assert "tests/python/run.py integration monitoring --image hubuum-server:ci" in workflow
assert workflow.count("      - monitoring-integration\n") == 2, "CI and release gates must require both monitoring engines"
assert "needs.monitoring-integration.result == 'success'" in workflow
PY

for notification_path in crates/hubuum-event-sink-webhook/Cargo.toml crates/hubuum-event-rendering/Cargo.toml crates/hubuum-event-sink-webhook/src/response.rs; do
  notification_output="$(bash "$classifier" "$notification_path")"
  assert_flag "$notification_output" code true
  assert_flag "$notification_output" container true
done

# Removed vendor paths still receive conservative validation in deletion diffs.
for vendor_input in vendor/utoipa-swagger-ui/Cargo.toml \
  vendor/utoipa-swagger-ui/build.rs vendor/utoipa-swagger-ui/src/lib.rs \
  vendor/utoipa-swagger-ui/README.upstream.txt; do
  vendor_output="$(bash "$classifier" "$vendor_input")"
  assert_flag "$vendor_output" rust true
  assert_flag "$vendor_output" container true
done
notification_output="$(bash "$classifier" src/tests/storage_contract/webhook_notifications.rs)"
assert_flag "$notification_output" code true

for login_event_input in crates/hubuum-events-core/src/subject.rs \
  src/auth/login_events.rs src/tests/storage_contract/login_events.rs \
  tests/api_identity_suite/login_events.rs; do
  login_event_output="$(bash "$classifier" "$login_event_input")"
  assert_flag "$login_event_output" rust true
done
login_event_output="$(bash "$classifier" crates/hubuum-events-core/src/subject.rs)"
assert_flag "$login_event_output" openapi true
assert_flag "$login_event_output" operational_contract true

notification_output="$(bash "$classifier" .github/migration-offline-reviews.json)"
assert_flag "$notification_output" code true

# The guide is embedded by API and verified-TLS transport example tests.
for webhook_input in docs/webhook_notifications.md src/tests/docs_examples.rs \
  tests/api_platform_suite/event_subscriptions.rs tests/event_transport_contract.rs \
  tests/python/integration/event_transports.py; do
  webhook_output="$(bash "$classifier" "$webhook_input")"
  assert_flag "$webhook_output" code true
done
webhook_output="$(bash "$classifier" docs/webhook_notifications.md)"
assert_flag "$webhook_output" markdown true
assert_flag "$webhook_output" documentation true

# Deployment/tool-only changes keep their validation without a Rust OS matrix.
for deployment_input in observability/prometheus/alerts.json scripts/observability.py \
  scripts/install-single-host.sh tests/python/integration/monitoring_events.py \
  tests/python/unit/monitoring/test_events.py tests/python/unit/tooling/test_benchmark_lanes.py; do
  output="$(bash "$classifier" "$deployment_input")"
  assert_flag "$output" code true
  if [[ "$deployment_input" != tests/python/unit/tooling/test_benchmark_lanes.py ]]; then
    assert_flag "$output" rust false
    assert_flag "$output" container true
  else
    assert_flag "$output" rust true
    assert_flag "$output" benchmarks true
  fi
done
for rust_input in Cargo.toml src/models/token.rs crates/hubuum-query/src/lib.rs \
  benches/storage_postgres_criterion.rs tests/api_identity_suite/service_accounts.rs \
  docs/storage_boundary/architecture.md scripts/benchmark-lanes.py .cargo/config.toml \
  unknown-build-input run_tests.sh tests/python/integration/event_transports.py \
  tests/python/support/event_services.py; do
  output="$(bash "$classifier" "$rust_input")"
  assert_flag "$output" rust true
done

for history_input in src/services/history/access.rs src/services/history/navigation.rs \
  src/models/history/navigation.rs src/api/v1/handlers/classes/history_navigation.rs \
  tests/api_core_data_suite/history_navigation.rs; do
  history_output="$(bash "$classifier" "$history_input")"
  assert_flag "$history_output" rust true
  assert_flag "$history_output" treetop_conformance true
done

for adapter_input in crates/hubuum-storage-postgres/src/operations/user_row.rs \
  crates/hubuum-storage-postgres/src/operations/import_execution/identity.rs \
  crates/hubuum-storage-postgres/src/operations/import_execution/integrations.rs \
  crates/hubuum-storage-postgres/src/operations/import_execution/relations.rs \
  crates/hubuum-storage-postgres/src/operations/relation_query/graph_walk.rs \
  crates/hubuum-storage-postgres/src/operations/token_scope.rs \
  crates/hubuum-storage-postgres/src/operations/object_aggregate/expressions.rs; do
  adapter_output="$(bash "$classifier" "$adapter_input")"
  assert_flag "$adapter_output" rust true
  assert_flag "$adapter_output" container true
done

for repair_path in tests/computed_read_repair.rs crates/hubuum-storage-postgres/src/operations/computed_fields/read_repair.rs crates/hubuum-storage-postgres/tests/computed_read_repair_migration.rs crates/hubuum-storage-postgres/migrations/2026-10-25-000001_computed_read_repairs/up.sql; do
  repair_output="$(bash "$classifier" "$repair_path")"
  assert_flag "$repair_output" rust true
done

# Interactive auth and activity schemas must regenerate the public contract.
for session_schema in src/api/openapi.rs src/api/response.rs src/api/v1/handlers/auth.rs src/models/auth_session.rs src/models/credential_activity.rs \
  src/api/v1/handlers/auth_interactions.rs src/models/auth_interaction.rs \
  src/api/v1/handlers/auth_interactions/browser/browser.html src/models/auth_interaction/browser.rs src/config/auth_browser.rs; do
  session_output="$(bash "$classifier" "$session_schema")"
  assert_flag "$session_output" rust true
  assert_flag "$session_output" openapi true
  assert_flag "$session_output" container true
done

# Durable-wait state and diagnostics are public response schemas. The storage
# implementations and migration retain full native/container verification.
for wait_schema in src/models/task.rs src/api/handlers/meta.rs; do
  wait_output="$(bash "$classifier" "$wait_schema")"
  assert_flag "$wait_output" rust true
  assert_flag "$wait_output" openapi true
done
for wait_input in crates/hubuum-storage-core/src/task_waiting.rs \
  crates/hubuum-storage-conformance/src/task_waiting.rs \
  crates/hubuum-storage-memory/src/task_waits.rs \
  crates/hubuum-storage-postgres/src/operations/task_control.rs \
  crates/hubuum-storage-postgres/migrations/2026-11-01-000001_task_waiting/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-01-000001_task_waiting/down.sql; do
  wait_output="$(bash "$classifier" "$wait_input")"
  assert_flag "$wait_output" rust true
  assert_flag "$wait_output" container true
done
wait_contract_output="$(bash "$classifier" src/tests/storage_contract/task_waiting.rs)"
assert_flag "$wait_contract_output" rust true
assert_flag "$wait_contract_output" container false

for request_input in crates/hubuum-storage-postgres/migrations/2026-11-03-000002_api_request_admission/up.sql \
  crates/hubuum-storage-postgres/migrations/2026-11-03-000002_api_request_admission/down.sql \
  crates/hubuum-storage-postgres/src/backend/api_request_admission/tests.rs; do
  request_output="$(bash "$classifier" "$request_input")"
  assert_flag "$request_output" rust true
  assert_flag "$request_output" container true
done
request_contract_output="$(bash "$classifier" src/tests/storage_contract/api_request_admission.rs)"
assert_flag "$request_contract_output" rust true
assert_flag "$request_contract_output" container false

for session_input in src/services/auth_sessions.rs src/services/credential_activity.rs \
  src/tests/storage_contract/auth_sessions.rs tests/api_identity_suite/sessions.rs \
  crates/hubuum-storage-core/src/auth_sessions.rs crates/hubuum-storage-core/src/credential_activity.rs \
  crates/hubuum-storage-memory/src/auth_sessions.rs crates/hubuum-storage-memory/src/credential_activity.rs \
  crates/hubuum-storage-postgres/src/operations/auth_sessions.rs crates/hubuum-storage-postgres/src/operations/credential_activity.rs \
  crates/hubuum-storage-postgres/migrations/2026-10-21-000002_interactive_sessions/up.sql; do
  session_output="$(bash "$classifier" "$session_input")"
  assert_flag "$session_output" rust true
done

# Extracted domain schemas and service modules retain their validation lanes.
for schema_input in crates/hubuum-domain/src/relation_limit.rs crates/hubuum-domain/src/template_alias.rs; do
  schema_output="$(bash "$classifier" "$schema_input")"
  assert_flag "$schema_output" rust true
  assert_flag "$schema_output" openapi true
done
for extracted_input in src/services/exports/execution.rs src/services/exports/hydration.rs \
  src/tasks/planning/import.rs crates/hubuum-storage-memory/src/imports/workflow.rs crates/hubuum-storage-memory/src/import_results.rs crates/hubuum-storage-memory/src/imports/relations.rs \
  crates/hubuum-storage-core/src/backup_snapshot/resources.rs \
  crates/hubuum-storage-core/src/backup_snapshot/normalization.rs \
  crates/hubuum-storage-memory/src/id_sequence.rs crates/hubuum-storage-memory/src/restore_coordinator.rs \
  crates/hubuum-storage-memory/src/history.rs crates/hubuum-storage-memory/src/identity/authorization.rs \
  crates/hubuum-storage-memory/src/identity/credentials.rs crates/hubuum-storage-memory/src/token_issuance.rs \
  crates/hubuum-auth-core/src/credential.rs \
  crates/hubuum-domain/src/external_authentication.rs crates/hubuum-domain/src/external_authentication/tests.rs \
  crates/hubuum-domain/src/external_freshness.rs crates/hubuum-domain/src/external_freshness/tests.rs \
  crates/hubuum-storage-core/src/auth_interactions/external.rs \
  crates/hubuum-storage-memory/src/runtime_settings/external_identity_tests.rs \
  crates/hubuum-storage-postgres/tests/auth_interactions/external.rs \
  src/services/auth_interactions/external.rs; do
  extracted_output="$(bash "$classifier" "$extracted_input")"
  assert_flag "$extracted_output" rust true
  assert_flag "$extracted_output" container true
done

for shared_record in crates/hubuum-storage-core/src/record.rs \
  crates/hubuum-storage-core/src/capabilities/identity.rs \
  crates/hubuum-storage-core/src/capabilities/workflows.rs \
  crates/hubuum-storage-core/src/backup_snapshot/task_control.rs \
  crates/hubuum-storage-core/src/restore_artifact.rs \
  crates/hubuum-storage-core/src/event_administration/sink.rs; do
  record_output="$(bash "$classifier" "$shared_record")"
  assert_flag "$record_output" rust true
  assert_flag "$record_output" container true
done

hash_benchmark_output="$(bash "$classifier" benches/computed_hash_criterion.rs)"
assert_flag "$hash_benchmark_output" code true
assert_flag "$hash_benchmark_output" benchmarks true

# Moving a contract into a Rust child module must preserve its CI selection.
for module_path in \
  crates/hubuum-query/src/cursor_codec.rs crates/hubuum-events-core/src/audit.rs \
  crates/hubuum-scale-core/src/sensitivity.rs crates/hubuum-storage-core/src/task_queue/tests.rs \
  src/auth/tests.rs src/config/test_environment.rs src/models/task/tests.rs \
  src/api/openapi/tests.rs src/operational_contracts/metrics.rs; do
  module_dir="${module_path%/*}"
  case "$module_dir" in
    */src) module_root="$module_dir/lib.rs" ;;
    *) module_root="$module_dir.rs" ;;
  esac
  [[ "$(bash "$classifier" "$module_root")" == "$(bash "$classifier" "$module_path")" ]] || {
    echo "CI classification of $module_path differs from $module_root" >&2
    exit 1
  }
done

for openapi_source in src/api/openapi.rs src/api/openapi/tests.rs; do
  assert_flag "$(bash "$classifier" "$openapi_source")" openapi true
done

for discovery_path in src/models/class_fields.rs src/models/class_fields/tests.rs src/api/v1/handlers/classes/field_discovery.rs; do
  discovery_output="$(bash "$classifier" "$discovery_path")"
  assert_flag "$discovery_output" rust true
  assert_flag "$discovery_output" openapi true
done
for discovery_path in src/services/class_fields.rs src/api/v1/handlers/classes/field_discovery.rs tests/api_core_data_suite/computed_fields/tests/field_discovery.rs; do
  discovery_output="$(bash "$classifier" "$discovery_path")"
  assert_flag "$discovery_output" rust true
  assert_flag "$discovery_output" treetop_conformance true
done

# The live discovery driver and its regression tests are repository tooling inputs.
for discovery_path in tests/python/integration/class_field_discovery.py tests/python/unit/tooling/test_class_field_discovery.py tests/python/run.py; do
  discovery_output="$(bash "$classifier" "$discovery_path")"
  assert_flag "$discovery_output" code true
done

# Fair scheduling touches runtime claims, restore contracts, measurement inputs,
# and the production adapter's embedded migration.
for scheduler_path in crates/hubuum-storage-core/src/task_scheduling.rs \
  crates/hubuum-storage-memory/src/task_scheduling.rs \
  crates/hubuum-storage-postgres/src/scale_benchmark/scheduling.rs \
  crates/hubuum-storage-postgres/migrations/2026-10-31-000001_task_scheduling/up.sql \
  tests/restore_contract/task_scheduling.rs; do
  scheduler_output="$(bash "$classifier" "$scheduler_path")"
  assert_flag "$scheduler_output" code true
  assert_flag "$scheduler_output" rust true
done
scheduler_manifest="$(bash "$classifier" crates/hubuum-storage-postgres/Cargo.toml)"
assert_flag "$scheduler_manifest" container true
assert_flag "$scheduler_manifest" scale_benchmark true

for scheduler_driver in tests/python/integration/scheduling_benchmark.py \
  tests/python/unit/tooling/test_scheduling_benchmark.py; do
  scheduler_driver_output="$(bash "$classifier" "$scheduler_driver")"
  assert_flag "$scheduler_driver_output" code true
  assert_flag "$scheduler_driver_output" rust true
  assert_flag "$scheduler_driver_output" scale_benchmark true
done

for archive_test in src/tests/storage_contract/history_archive.rs \
  src/tests/storage_contract/history_archive/filesystem/timeline.rs \
  src/tests/storage_contract/history_archive/filesystem/warm_migration.rs \
  src/tests/storage_contract/history_archive/claim_crash/movement/migration.rs; do
  archive_test_output="$(bash "$classifier" "$archive_test")"
  assert_flag "$archive_test_output" code true
  assert_flag "$archive_test_output" rust true
done

echo "CI change classifier tests passed."
restore_fixture_output="$(bash "$classifier" tests/python/integration/rust_tests.py)"
assert_flag "$restore_fixture_output" code true
assert_flag "$restore_fixture_output" rust true

# Explicit native consumers use accepted external artifacts; Python owns their
# source/image/contract guards. Their manifest is a dynamic test input.
for ecosystem_input in tests/python/integration/ecosystem.py \
  docs/authentication/ecosystem-source.json \
  tests/python/unit/tooling/test_authentication_ecosystem.py; do
  ecosystem_output="$(bash "$classifier" "$ecosystem_input")"
  assert_flag "$ecosystem_output" code true
  assert_flag "$ecosystem_output" rust false
  assert_flag "$ecosystem_output" container false
  assert_flag "$ecosystem_output" benchmarks false
done
