#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
policy_root="${RUST_API_POLICY_ROOT:-$repo_root}"
declared_policy_documents="$(
  python3 "$repo_root/scripts/check-rust-api-policy.py" \
    --root "$policy_root" \
    --declared-policy-documents
)"

any=false
markdown=false
documentation=false
code=false
# The application matrix is narrower than code/tooling validation. Container
# inputs still run focused Rust deployment contracts when this flag is false.
rust=false
rust_api_policy=false
openapi=false
operational_contract=false
container=false
artifacts=false
benchmarks=false
runtime_benchmark=false
scale_benchmark=false
treetop_conformance=false
regex_fuzz=false

for path in "$@"; do
  any=true

  if [[ "$path" == *.md ]]; then
    markdown=true
  fi

  case "$path" in
    fuzz/* | crates/hubuum-regex/* | \
      crates/hubuum-storage-memory/src/regex_compiler.rs | crates/hubuum-storage-memory/src/regex_compiler/* | \
      crates/hubuum-storage-postgres/src/regex_compiler.rs | crates/hubuum-storage-postgres/src/regex_compiler/* | \
      crates/*/Cargo.toml | crates/*/Cargo.lock | crates/*/build.rs | \
      Cargo.toml | Cargo.lock | .cargo/* | rust-toolchain* | .python-version | deny.toml | \
      .github/supply-chain-tools.env | .github/supply-chain-exceptions.json | \
      scripts/run-cargo-deny.sh | scripts/check-supply-chain-policy.py | \
      .github/workflows/regex-fuzz.yml | scripts/classify-ci-changes.sh | \
      scripts/test-classify-ci-changes.sh | scripts/ci-changed-paths.sh)
      regex_fuzz=true
      ;;
  esac

  case "$path" in
    tests/python/integration/atlas.py | tests/python/unit/tooling/test_atlas.py | \
      CHANGELOG.md | docs/* | observability/README.md | observability/runbooks/*.md | \
      zensical.toml | .github/docs-tools.env | \
      .github/workflows/docs.yml | scripts/docs.sh | scripts/classify-ci-changes.sh | \
      scripts/test-classify-ci-changes.sh | scripts/ci-changed-paths.sh | \
      tests/python/unit/tooling/test_ci_changed_paths.py | scripts/check-python-version.py | \
      .python-version)
      documentation=true
      ;;
  esac

  while IFS= read -r policy_document; do
    if [[ -n "$policy_document" && "$path" == "$policy_document" ]]; then
      rust_api_policy=true
      break
    fi
  done <<< "$declared_policy_documents"

  case "$path" in
    src/api/openapi.rs | src/api/openapi/* | src/api/response.rs | \
      src/models/task.rs | src/models/task/* | src/api/handlers/meta.rs | \
      src/models/history_lifecycle.rs | src/api/v1/handlers/history_lifecycle.rs | \
      src/api/v1/handlers/archive_queries.rs | src/models/lifecycle_capabilities.rs | \
      src/services/history/archive/output.rs | src/services/history/archive/submission.rs | \
      crates/hubuum-storage-core/src/history_archive.rs | crates/hubuum-storage-core/src/history_archive/task.rs | crates/hubuum-storage-core/src/history_archive/migration_preview.rs | \
      crates/hubuum-storage-core/src/backup_snapshot.rs | crates/hubuum-domain/src/logical_identity.rs | \
      crates/hubuum-storage-core/src/history_lifecycle.rs | crates/hubuum-storage-core/src/history_lifecycle/* | \
      crates/hubuum-storage-core/src/record_identity.rs | crates/hubuum-storage-core/src/logical_identity.rs | \
      crates/hubuum-storage-core/src/api_request_admission.rs | src/middlewares/api_request_admission.rs | \
      src/models/security_candidate.rs | src/api/v1/handlers/security_candidates.rs | \
      crates/hubuum-domain/src/authentication_configuration.rs | \
      src/models/class_fields.rs | src/models/class_fields/* | src/api/v1/handlers/classes/field_discovery.rs | \
      src/api/v1/handlers/auth.rs | src/models/auth_session.rs | src/models/credential_activity.rs | \
      src/api/v1/handlers/auth_interactions.rs | src/api/v1/handlers/auth_interactions/* | src/models/auth_interaction.rs | src/models/auth_interaction/* | src/config/auth_browser.rs | \
      src/models/history/computed.rs | src/api/v1/handlers/classes/history_computed.rs | src/api/v1/handlers/classes/history_population.rs | src/api/v1/handlers/classes/history_relations.rs | \
      src/config/running.rs | src/api/v1/handlers/runtime_config.rs | src/models/query_usage.rs | src/models/credential_approval.rs | \
      src/models/runtime_settings.rs | src/models/runtime_settings/* | src/api/v1/handlers/client_config.rs | \
      src/api/v1/handlers/credential_approvals.rs | crates/hubuum-events-core/src/* | \
      crates/hubuum-domain/src/task_kind.rs | \
      crates/hubuum-domain/src/relation_label.rs | crates/hubuum-domain/src/relation_limit.rs | \
      crates/hubuum-domain/src/template_alias.rs)
      openapi=true
      ;;
    crates/hubuum-domain/src/json_schema.rs | crates/hubuum-domain/src/json_schema/* | \
      crates/hubuum-schema-diagnostics/src/* | \
      benches/template_schema_concurrency/*)
      runtime_benchmark=true
      ;;
  esac

  case "$path" in
    .github/treetop-conformance.env | .github/workflows/ci.yml | .python-version | \
      Cargo.toml | Cargo.lock | docs/treetop/* | \
      scripts/run-treetop-conformance.sh | tests/python/run.py | tests/python/support/__init__.py | tests/python/support/treetop_server.py | \
      tests/python/unit/tooling/test_treetop_fixture.py | \
      src/config.rs | src/config/* | src/db/traits/authz.rs | src/permissions/* | \
      src/models/permissions.rs | src/models/token.rs | \
      src/models/token_scope.rs | src/models/unified_search.rs | \
      src/api/v1/handlers/search.rs | src/api/v1/handlers/tasks.rs | src/api/v1/handlers/tasks/* | \
      src/api/v1/handlers/archive_queries.rs | \
      src/api/v1/handlers/classes/history_population.rs | src/api/v1/handlers/classes/history_name.rs | src/services/history/name.rs | \
      src/tests/storage_contract/history_computed.rs | src/api/v1/handlers/classes/history_computed.rs | \
      src/tests/storage_contract/history_relations.rs | src/api/v1/handlers/classes/history_relations.rs | \
      src/tests/storage_contract/history_population.rs | src/tests/storage_contract/history_fixtures.rs | src/tests/storage_contract/history_name.rs | \
      tests/api_jobs_suite/tasks.rs | src/tests/permissions/* | \
      src/extractors/mod.rs | src/api/v1/handlers/principals.rs | \
      src/api/v1/handlers/service_accounts.rs | \
      src/api/v1/handlers/credential_approvals.rs | src/services/credential_approvals.rs | \
      tests/api_identity_suite/administrative_authorization.rs | \
      src/services/class_fields.rs | src/api/v1/handlers/classes/field_discovery.rs | \
      tests/api_core_data_suite/computed_fields/tests/field_discovery.rs | \
      src/tasks/import_authorization.rs | src/services/authorized_traversal.rs | src/services/authorization_resources.rs | \
      src/services/history/* | src/models/history/* | \
      src/tests/storage_contract/history_access.rs | src/services/remote_targets/invocation.rs | \
      src/api/v1/handlers/classes/history_navigation.rs | \
      tests/api_core_data_suite/history_navigation.rs | \
      src/models/traits/user.rs | src/tests/search/related_objects.rs | \
      tests/api_core_data_suite/object_aggregates/external_authorization.rs)
      treetop_conformance=true
      ;;
  esac

  case "$path" in
    tests/python/integration/auth_transport.py | tests/python/integration/keycloak.py | tests/python/unit/tooling/test_keycloak_fixture.py | \
      tests/python/integration/oauth.py | tests/python/unit/tooling/test_oauth_fixture.py)
      code=true
      container=true
      artifacts=true
      ;;
    fuzz/* | .github/workflows/regex-fuzz.yml)
      # The standalone fuzz workflow owns these tests and lint checks.
      code=true
      ;;
    test-corpora/comprehensive.json | .gitattributes)
      # Rust embeds byte-sensitive fixtures; attributes control checkout bytes.
      code=true
      rust=true
      container=true
      ;;
    test-corpora/* | tests/python/integration/corpus.py | tests/python/unit/tooling/test_corpus.py | \
      tests/python/integration/api_admission.py | \
      docs/assets/atlas/* | docs/getting-started/example-dataset.md | \
      tests/python/integration/atlas.py | tests/python/unit/tooling/test_atlas.py)
      code=true
      container=true
      if [[ "$path" == test-corpora/comprehensive.json ]]; then
        # The production-reader Rust regression opens this unchanged fixture.
        rust=true
      fi
      ;;
    CHANGELOG.md)
      # Release notes participate in both compatibility exception contracts.
      openapi=true
      operational_contract=true
      ;;
    docs/operational-contract.json | docs/metrics-reference.md)
      code=true
      rust=true
      operational_contract=true
      ;;
    .github/operational-contract-breaking-exceptions.json | \
      scripts/check-operational-contract-compatibility.py | \
      scripts/resolve-operational-contract-baseline.sh | \
      scripts/test-operational-contract-github-api.sh | \
      tests/python/unit/policies/test_operational_contract.py | \
      scripts/test-operational-contract-compatibility.sh)
      code=true
      operational_contract=true
      ;;
    docs/openapi.json)
      code=true
      openapi=true
      ;;
    docs/authentication/openapi.proposed.json | docs/authentication/fixtures.json | \
      docs/authentication/ecosystem-source.json | tests/python/integration/ecosystem.py)
      # Dynamic Python wire/consumer inputs, separate from production OpenAPI.
      code=true
      ;;
    docs/export_template_guide.md | crates/hubuum-schema-diagnostics/README.md)
      code=true
      rust=true
      container=true
      artifacts=true
      ;;
    docs/treetop/schema.cedarschema | docs/treetop/schema.json | \
      docs/treetop/test-fixture.cedar)
      code=true
      rust=true
      ;;
    docs/performance/scheduling_acceptance.json | docs/performance/scheduling_integration.json | \
      docs/performance/task_scaling.json | docs/performance/task_admission_batching.json | \
      docs/performance/task_checkpoint_sessions.json | docs/performance/task_worker_sweeps.json | \
      docs/performance/task_cleanup_batches.json | docs/performance/task_purge_preparation.json | \
      docs/performance/task_admission_phases.json | docs/performance/task_retention_locks.json | \
      docs/performance/task_queue_selection.json | docs/performance/task_admission_insert.json | \
      docs/performance/task_worker_processes.json | docs/performance/task_claim_overlap.json | \
      docs/performance/task_import_completion.json | docs/performance/task_receipt_writers.json | \
      docs/performance/task_admission_contention.json | docs/performance/task_checkpoint_decode.json | \
      docs/performance/task_sweep_coordination.json | \
      docs/performance/task_poll_wakeups.json | docs/performance/task_claim_capacity.json | \
      docs/performance/task_scheduler_refill.json)
      # Retained measurement evidence; no build or test consumes this report.
      ;;
    docs/generated/project_inventory.json | docs/querying.md | docs/webhook_notifications.md)
      code=true
      rust=true
      ;;
    docs/storage_boundary.md | docs/storage_boundary/*)
      # These files are dynamic inputs to the storage architecture and
      # semantic-documentation tests in src/tests/application_boundary.rs.
      code=true
      rust=true
      ;;
    zensical.toml | .github/docs-tools.env | .github/workflows/docs.yml | \
      scripts/docs.sh)
      # Documentation has its own containerized build and validation workflow.
      ;;
    .markdownlint.json)
      markdown=true
      ;;
    SECURITY.md | docs/supply-chain-security.md)
      code=true
      container=true
      artifacts=true
      ;;
    .github/workflows/supply-chain.yml | .github/supply-chain-* | \
      deny.toml | .trivyignore | scripts/check-supply-chain-policy.py | \
      scripts/generate-container-evidence.sh | scripts/generate-release-sbom.py | \
      scripts/install-cargo-semver-checks.sh | scripts/run-cargo-deny.sh | \
      scripts/test-generate-release-sbom.sh | \
      scripts/test-generate-container-evidence.sh | tests/python/unit/policies/test_supply_chain.py)
      code=true
      container=true
      artifacts=true
      ;;
    observability/*)
      code=true
      container=true
      ;;
    *.md | docs/assets/* | LICENSE | .gitattributes | .gitignore | \
      .env.example | .env.*.example | .agents/* | .codex/* | \
      .github/ISSUE_TEMPLATE/* | .github/PULL_REQUEST_TEMPLATE*)
      ;;
    scripts/compare-release-profiles.py | tests/python/unit/tooling/test_release_profiles.py)
      code=true
      rust=true
      benchmarks=true
      container=true
      artifacts=true
      ;;
    scripts/build-template-worker.sh | .github/workflows/benchmarks.yml | .github/workflows/benchmark-report.yml | \
      .github/workflows/benchmark-cache.yml | .github/benchmark-policy.json | \
      scripts/benchmark-*.py | scripts/benchmark_github.py | \
      tests/python/unit/tooling/test_benchmark*.py)
      code=true
      rust=true
      benchmarks=true
      runtime_benchmark=true
      ;;
    crates/hubuum-scale-benchmark/Cargo.toml | crates/hubuum-scale-core/Cargo.toml | \
      crates/hubuum-storage-postgres/Cargo.toml)
      code=true
      rust=true
      benchmarks=true
      scale_benchmark=true
      container=true
      artifacts=true
      ;;
    scale-benchmarks/lifecycle/affinity.Dockerfile)
      code=true
      rust=true
      benchmarks=true
      scale_benchmark=true
      container=true
      ;;
    .github/workflows/scale-benchmarks.yml | .github/workflows/scheduler-benchmarks.yml | scale-benchmarks/* | \
      crates/hubuum-scale-benchmark/* | crates/hubuum-scale-core/* | \
      crates/hubuum-storage-postgres/src/scale_benchmark.rs | \
      crates/hubuum-storage-postgres/src/scale_benchmark/*)
      code=true
      rust=true
      benchmarks=true
      scale_benchmark=true
      ;;
    .github/workflows/restore-drill.yml)
      code=true
      container=true
      ;;
    .python-version)
      code=true
      rust=true
      openapi=true
      operational_contract=true
      container=true
      artifacts=true
      benchmarks=true
      runtime_benchmark=true
      ;;
    .github/workflows/ci.yml)
      code=true
      rust=true
      openapi=true
      operational_contract=true
      container=true
      artifacts=true
      ;;
    .github/oasdiff-severity-levels.txt | \
      .github/openapi-breaking-exceptions.json | \
      scripts/check-openapi-compatibility.sh | \
      scripts/install-oasdiff.sh | \
      scripts/resolve-openapi-baseline.sh | \
      scripts/test-openapi-compatibility.sh)
      code=true
      openapi=true
      ;;
    tests/python/integration/history_expiry.py | tests/python/integration/history_census.py | \
      .github/workflows/history-census-qualification.yml | \
      tests/restore_contract/history_expiry_qualification.rs | tests/restore_contract/history_expiry_qualification/*)
      code=true
      rust=true
      container=true
      ;;
    tests/python/integration/event_transports.py | tests/python/integration/rust_tests.py | src/tests/*)
      code=true
      rust=true
      ;;
    src/*)
      code=true
      rust=true
      operational_contract=true
      container=true
      artifacts=true
      benchmarks=true
      if [[ "$path" != src/tests/* ]]; then
        runtime_benchmark=true
      fi
      ;;
    crates/*/benches/*)
      code=true
      rust=true
      benchmarks=true
      ;;
    crates/hubuum-storage-postgres/migrations/*)
      code=true
      rust=true
      container=true
      artifacts=true
      benchmarks=true
      runtime_benchmark=true
      ;;
    crates/*)
      code=true
      rust=true
      operational_contract=true
      container=true
      artifacts=true
      benchmarks=true
      ;;
    benches/*)
      code=true
      rust=true
      benchmarks=true
      ;;
    Cargo.toml | Cargo.lock)
      code=true
      rust=true
      openapi=true
      operational_contract=true
      container=true
      artifacts=true
      benchmarks=true
      runtime_benchmark=true
      scale_benchmark=true
      ;;
    Cross.toml | diesel.toml | build.rs)
      code=true
      rust=true
      container=true
      artifacts=true
      ;;
    Dockerfile | entrypoint.sh | .dockerignore)
      code=true
      rust=true
      container=true
      artifacts=true
      ;;
    docker/* | docker-compose.yml | .env | .env.docker.local)
      code=true
      container=true
      ;;
    tests/python/integration/scheduling_benchmark.py | tests/python/unit/tooling/test_scheduling_benchmark.py | \
      tests/python/integration/schema_budget.py | scripts/classify-ci-changes.sh | scripts/test-classify-ci-changes.sh | \
      scripts/ci-changed-paths.sh | tests/python/unit/tooling/test_ci_changed_paths.py)
      code=true
      rust=true
      benchmarks=true
      runtime_benchmark=true
      scale_benchmark=true
      ;;
    scripts/install-single-host.sh | scripts/single-host-rollout.sh | \
      scripts/single-host-monitoring.sh | scripts/observability.py | scripts/monitoring/* | \
      tests/python/unit/deployment/* | tests/python/unit/monitoring/* | \
      scripts/check-migration-compatibility.sh | scripts/resolve-adjacent-release.sh | \
      scripts/adjacent-release-api.sh | tests/python/unit/deployment/test_adjacent_release_api.py | \
      scripts/test-adjacent-release-upgrade.sh | scripts/test-migration-compatibility.sh | \
      scripts/test-install-script-refresh.sh | tests/python/unit/deployment/test_image_tags.py | scripts/test-single-host-rollout.sh | \
      scripts/test-single-host-zero-downtime.sh | scripts/update-single-host.sh | \
      scripts/single-host-health-probe.py | tests/python/unit/deployment/test_health_probe.py | \
      scripts/uninstall-single-host.sh | scripts/stop-single-host.sh)
      code=true
      container=true
      ;;
    .github/workflows/task-retention-qualification.yml | tests/python/integration/task_retention.py | tests/python/support/task_effects.py | \
      tests/python/integration/task_scaling.py | tests/python/support/task_scaling.py | tests/python/support/admission_stages.py | \
      tests/python/support/admission_sessions.py | tests/python/support/task_retention_recovery.py | tests/python/support/task_retention_safety.py)
      code=true
      rust=true
      container=true
      benchmarks=true
      scale_benchmark=true
      ;;
    tests/python/run.py | tests/python/support/__init__.py)
      # The shared runner also launches the resource-budget benchmark probe.
      code=true
      rust=true
      container=true
      benchmarks=true
      runtime_benchmark=true
      scale_benchmark=true
      ;;
    tests/python/support/event_services.py | tests/python/support/treetop_server.py | \
      tests/python/integration/s3_artifacts.py | tests/python/support/s3_retrieval.py)
      code=true
      rust=true
      container=true
      ;;
    tests/python/unit/*)
      code=true
      ;;
    tests/python/support/* | tests/python/integration/*)
      # Shared fixture changes must exercise the packaged application as well.
      code=true
      container=true
      ;;
    tests/*)
      code=true
      rust=true
      ;;
    scripts/* | run_tests.sh | cleanup_test_databases.sh)
      code=true
      rust=true
      ;;
    *)
      # Unknown inputs are treated conservatively so new build inputs do not
      # silently bypass validation or main artifact publication.
      code=true
      rust=true
      documentation=true
      container=true
      artifacts=true
      benchmarks=true
      runtime_benchmark=true
      regex_fuzz=true
      ;;
  esac
done

outputs=(
  "any=$any"
  "markdown=$markdown"
  "documentation=$documentation"
  "code=$code"
  "rust=$rust"
  "rust_api_policy=$rust_api_policy"
  "openapi=$openapi"
  "operational_contract=$operational_contract"
  "container=$container"
  "artifacts=$artifacts"
  "benchmarks=$benchmarks"
  "runtime_benchmark=$runtime_benchmark"
  "scale_benchmark=$scale_benchmark"
  "treetop_conformance=$treetop_conformance"
  "regex_fuzz=$regex_fuzz"
)

printf '%s\n' "${outputs[@]}"

if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
  printf '%s\n' "${outputs[@]}" >> "$GITHUB_OUTPUT"
fi
