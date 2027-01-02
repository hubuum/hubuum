#!/bin/bash

set -euo pipefail

export HUBUUM_DATABASE_ROLE_TESTS="${HUBUUM_DATABASE_ROLE_TESTS-true}"
case "$HUBUUM_DATABASE_ROLE_TESTS" in
    true) ;;
    false)
        unset PGOPTIONS
        echo "Single-login tests: database role-fixture assertions are skipped; full split-role coverage remains required in CI."
        ;;
    *)
        echo "Error: HUBUUM_DATABASE_ROLE_TESTS must be true or false." >&2
        exit 1
        ;;
esac

python3 scripts/check-python-version.py

# Rendering tests use the same isolated executable shipped in production.
TEMPLATE_WORKER="$(scripts/build-template-worker.sh)"
CARGO_TEST_ENV=(env "CARGO_BIN_EXE_hubuum-template-worker=$TEMPLATE_WORKER")

# Fetching database details from environment variables with HUBUUM_TEST_ prefix
DB_USER="${HUBUUM_TEST_DB_USER:-postgres}"  # Default to 'postgres' if not set
DB_PASSWORD="${HUBUUM_TEST_DB_PASSWORD:-}"  # No default for password
DB_HOST="${HUBUUM_TEST_DB_HOST:-localhost}" # Default to 'localhost' if not set
DB_PORT="${HUBUUM_TEST_DB_PORT:-5432}"      # Default to '5432' if not set
TEST_THREADS="${HUBUUM_TEST_THREADS:-16}"
TEST_DB_PREFIX="hubuum_test_db_"
MIGRATIONS_DIR="./crates/hubuum-storage-postgres/migrations" # Adapter migrations
CA_CERT="aiven.pem"

# Check if HUBUUM_TEST_DB_PASSWORD is set
if [ -z "$DB_PASSWORD" ]; then
    echo "Error: HUBUUM_TEST_DB_PASSWORD is not set."
    exit 1
fi

# Determine if we are connecting to Aiven PostgreSQL and set SSL mode accordingly
SSL_MODE=""
ROOT_URL="postgres://$DB_USER:$DB_PASSWORD@$DB_HOST:$DB_PORT"
if [[ "$DB_HOST" == *aivencloud.com ]]; then
    SSL_MODE="?sslmode=require"
    ROOT_URL="postgres://$DB_USER:$DB_PASSWORD@$DB_HOST:$DB_PORT/defaultdb$SSL_MODE"
    export PGSSLMODE=require
    export PGSSLROOTCERT=$CA_CERT
fi

# Generate a collision-resistant database name. Keep it identifier-safe.
UNIQUE_SUFFIX="$(date +%s)_$$_${RANDOM}${RANDOM}"
TEST_DB_NAME="${TEST_DB_PREFIX}${UNIQUE_SUFFIX}"
SINGLE_TEST_DB_NAME="${TEST_DB_NAME}_single"
RESTORE_TEST_DB_NAME="${TEST_DB_NAME}_restore"
ARCHIVE_TEST_DB_NAME="${TEST_DB_NAME}_archive"
CRASH_TEST_DB_NAME="${TEST_DB_NAME}_crash"
CLAIM_TEST_DB_NAME="${TEST_DB_NAME}_claim"
ERASURE_TEST_DB_NAME="${TEST_DB_NAME}_erasure"
RETENTION_TEST_DB_NAME="${TEST_DB_NAME}_retention"
RECEIPT_TEST_DB_NAME="${TEST_DB_NAME}_receipt"
DRILL_TEST_DB_NAME="${TEST_DB_NAME}_drill"
OWNER_ROLE="hubuum_test_owner_${UNIQUE_SUFFIX}"
MIGRATOR_ROLE="hubuum_test_migrator_${UNIQUE_SUFFIX}"
RUNTIME_ROLE="hubuum_test_runtime_${UNIQUE_SUFFIX}"

cleanup() {
    local database
    for database in "$DRILL_TEST_DB_NAME" "$RECEIPT_TEST_DB_NAME" "$RETENTION_TEST_DB_NAME" "$ERASURE_TEST_DB_NAME" "$CLAIM_TEST_DB_NAME" "$CRASH_TEST_DB_NAME" "$ARCHIVE_TEST_DB_NAME" "$RESTORE_TEST_DB_NAME"; do
        PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" \
            -v ON_ERROR_STOP=1 \
            -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '$database' AND pid <> pg_backend_pid();" \
            > /dev/null 2>&1 || true
        PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" \
            -v ON_ERROR_STOP=1 \
            -c "DROP DATABASE IF EXISTS $database;" \
            > /dev/null 2>&1 || true
    done
    if [ -n "${SINGLE_TEST_DB_NAME:-}" ]; then
        PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" \
            -v ON_ERROR_STOP=1 \
            -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '$SINGLE_TEST_DB_NAME' AND pid <> pg_backend_pid();" \
            > /dev/null 2>&1 || true
        PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" \
            -v ON_ERROR_STOP=1 \
            -c "DROP DATABASE IF EXISTS $SINGLE_TEST_DB_NAME;" \
            > /dev/null 2>&1 || true
    fi
    if [ -n "${TEST_DB_NAME:-}" ]; then
        PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" \
            -v ON_ERROR_STOP=1 \
            -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '$TEST_DB_NAME' AND pid <> pg_backend_pid();" \
            > /dev/null 2>&1 || true
        PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" \
            -v ON_ERROR_STOP=1 \
            -c "DROP DATABASE IF EXISTS $TEST_DB_NAME;" \
            > /dev/null 2>&1 || true
        if [ "$HUBUUM_DATABASE_ROLE_TESTS" = true ]; then
            PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" \
                -v ON_ERROR_STOP=1 \
                -c "REVOKE $OWNER_ROLE FROM $MIGRATOR_ROLE; DROP ROLE IF EXISTS $RUNTIME_ROLE; DROP ROLE IF EXISTS $MIGRATOR_ROLE; DROP ROLE IF EXISTS $OWNER_ROLE;" \
                > /dev/null 2>&1 || true
        fi
    fi
}

trap cleanup EXIT

# Prove the default topology can migrate a database owned by the connected
# login without creating or reconciling any cluster roles.
PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
    -c "CREATE DATABASE $SINGLE_TEST_DB_NAME;" > /dev/null
SINGLE_TEST_URL="postgres://$DB_USER:$DB_PASSWORD@$DB_HOST:$DB_PORT/$SINGLE_TEST_DB_NAME$SSL_MODE"
env -u HUBUUM_MIGRATION_DATABASE_URL \
    -u HUBUUM_DATABASE_ROLE_MODE \
    -u HUBUUM_DATABASE_OWNER_ROLE \
    -u HUBUUM_DATABASE_MIGRATOR_ROLE \
    -u HUBUUM_DATABASE_RUNTIME_ROLE \
    cargo run --quiet --features embedded-migrations --bin hubuum-admin -- \
        --migrate \
        --database-url "$SINGLE_TEST_URL" > /dev/null
PGPASSWORD=$DB_PASSWORD psql "$SINGLE_TEST_URL" -v ON_ERROR_STOP=1 \
    -c "SELECT 1 FROM users LIMIT 1;" > /dev/null
PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
    -c "DROP DATABASE $SINGLE_TEST_DB_NAME;" > /dev/null
SINGLE_TEST_DB_NAME=""

MIGRATION_PGOPTIONS=""
if [ "$HUBUUM_DATABASE_ROLE_TESTS" = true ]; then
    # Password interpolation is handled by psql, not by SQL string assembly.
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -v owner_role="$OWNER_ROLE" \
        -v migrator_role="$MIGRATOR_ROLE" \
        -v runtime_role="$RUNTIME_ROLE" \
        -v role_password="$DB_PASSWORD" \
        -f scripts/create-test-database-roles.sql \
        > /dev/null
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $TEST_DB_NAME OWNER $OWNER_ROLE;" > /dev/null

    export HUBUUM_MIGRATION_DATABASE_URL="postgres://$MIGRATOR_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$TEST_DB_NAME$SSL_MODE"
    export HUBUUM_DATABASE_URL="postgres://$RUNTIME_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$TEST_DB_NAME$SSL_MODE"
    export HUBUUM_DATABASE_ROLE_MODE="split"
    export HUBUUM_DATABASE_OWNER_ROLE="$OWNER_ROLE"
    export HUBUUM_DATABASE_MIGRATOR_ROLE="$MIGRATOR_ROLE"
    export HUBUUM_DATABASE_RUNTIME_ROLE="$RUNTIME_ROLE"
    export HUBUUM_DATABASE_PRIVILEGE_MODE="strict"
    MIGRATION_PGOPTIONS="-c role=$OWNER_ROLE"
else
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $TEST_DB_NAME;" > /dev/null
    export HUBUUM_DATABASE_URL="postgres://$DB_USER:$DB_PASSWORD@$DB_HOST:$DB_PORT/$TEST_DB_NAME$SSL_MODE"
    export HUBUUM_MIGRATION_DATABASE_URL="$HUBUUM_DATABASE_URL"
    export HUBUUM_DATABASE_ROLE_MODE="single"
    export HUBUUM_DATABASE_PRIVILEGE_MODE="warn"
    unset HUBUUM_DATABASE_OWNER_ROLE HUBUUM_DATABASE_MIGRATOR_ROLE HUBUUM_DATABASE_RUNTIME_ROLE
fi

echo "Created test database: $TEST_DB_NAME"

# Every integration test owns a small connection pool. Bound parallelism so a
# high-core test host cannot exhaust PostgreSQL while retaining parallel tests.
export RUST_TEST_THREADS="$TEST_THREADS"


# Run migrations, lock the schema as we define views in the sql and those go bye-bye with print-schema.
# See https://github.com/diesel-rs/diesel/issues/1482.
PGOPTIONS="$MIGRATION_PGOPTIONS" diesel migration run \
    --migration-dir "$MIGRATIONS_DIR" \
    --database-url "$HUBUUM_MIGRATION_DATABASE_URL" \
    --locked-schema

# Run production role reconciliation and resumable post-migration backfills.
# Diesel above still verifies the committed schema under --locked-schema.
cargo run --quiet --features embedded-migrations --bin hubuum-admin -- \
    --migrate > /dev/null

# The CLI restore drill itself verifies emptiness and applies migrations.
PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
    -c "CREATE DATABASE $DRILL_TEST_DB_NAME;" > /dev/null
export HUBUUM_RESTORE_DRILL_DATABASE_URL="postgres://$DB_USER:$DB_PASSWORD@$DB_HOST:$DB_PORT/$DRILL_TEST_DB_NAME$SSL_MODE"

# Destructive recovery contracts own a separate database. Their backup size and
# execution time must not depend on retained history from unrelated test suites.
if [ "$HUBUUM_DATABASE_ROLE_TESTS" = true ]; then
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $RESTORE_TEST_DB_NAME OWNER $OWNER_ROLE;" > /dev/null
    export HUBUUM_RESTORE_TEST_MIGRATION_DATABASE_URL="postgres://$MIGRATOR_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$RESTORE_TEST_DB_NAME$SSL_MODE"
    export HUBUUM_RESTORE_TEST_DATABASE_URL="postgres://$RUNTIME_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$RESTORE_TEST_DB_NAME$SSL_MODE"
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $ARCHIVE_TEST_DB_NAME OWNER $OWNER_ROLE;" > /dev/null
    export HUBUUM_ARCHIVE_TEST_MIGRATION_DATABASE_URL="postgres://$MIGRATOR_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$ARCHIVE_TEST_DB_NAME$SSL_MODE"
    export HUBUUM_ARCHIVE_TEST_DATABASE_URL="postgres://$RUNTIME_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$ARCHIVE_TEST_DB_NAME$SSL_MODE"
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $CRASH_TEST_DB_NAME OWNER $OWNER_ROLE;" > /dev/null
    export HUBUUM_CRASH_TEST_MIGRATION_DATABASE_URL="postgres://$MIGRATOR_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$CRASH_TEST_DB_NAME$SSL_MODE"
    export HUBUUM_CRASH_TEST_DATABASE_URL="postgres://$RUNTIME_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$CRASH_TEST_DB_NAME$SSL_MODE"
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $CLAIM_TEST_DB_NAME OWNER $OWNER_ROLE;" > /dev/null
    export HUBUUM_CLAIM_TEST_MIGRATION_DATABASE_URL="postgres://$MIGRATOR_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$CLAIM_TEST_DB_NAME$SSL_MODE"
    export HUBUUM_CLAIM_TEST_DATABASE_URL="postgres://$RUNTIME_ROLE:$DB_PASSWORD@$DB_HOST:$DB_PORT/$CLAIM_TEST_DB_NAME$SSL_MODE"
else
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $RESTORE_TEST_DB_NAME;" > /dev/null
    export HUBUUM_RESTORE_TEST_DATABASE_URL="postgres://$DB_USER:$DB_PASSWORD@$DB_HOST:$DB_PORT/$RESTORE_TEST_DB_NAME$SSL_MODE"
    export HUBUUM_RESTORE_TEST_MIGRATION_DATABASE_URL="$HUBUUM_RESTORE_TEST_DATABASE_URL"
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $ARCHIVE_TEST_DB_NAME;" > /dev/null
    export HUBUUM_ARCHIVE_TEST_DATABASE_URL="postgres://$DB_USER:$DB_PASSWORD@$DB_HOST:$DB_PORT/$ARCHIVE_TEST_DB_NAME$SSL_MODE"
    export HUBUUM_ARCHIVE_TEST_MIGRATION_DATABASE_URL="$HUBUUM_ARCHIVE_TEST_DATABASE_URL"
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $CRASH_TEST_DB_NAME;" > /dev/null
    export HUBUUM_CRASH_TEST_DATABASE_URL="postgres://$DB_USER:$DB_PASSWORD@$DB_HOST:$DB_PORT/$CRASH_TEST_DB_NAME$SSL_MODE"
    export HUBUUM_CRASH_TEST_MIGRATION_DATABASE_URL="$HUBUUM_CRASH_TEST_DATABASE_URL"
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $CLAIM_TEST_DB_NAME;" > /dev/null
    export HUBUUM_CLAIM_TEST_DATABASE_URL="postgres://$DB_USER:$DB_PASSWORD@$DB_HOST:$DB_PORT/$CLAIM_TEST_DB_NAME$SSL_MODE"
    export HUBUUM_CLAIM_TEST_MIGRATION_DATABASE_URL="$HUBUUM_CLAIM_TEST_DATABASE_URL"
fi
HUBUUM_DATABASE_URL="$HUBUUM_RESTORE_TEST_DATABASE_URL" \
    HUBUUM_MIGRATION_DATABASE_URL="$HUBUUM_RESTORE_TEST_MIGRATION_DATABASE_URL" \
    cargo run --quiet --features embedded-migrations --bin hubuum-admin -- \
        --migrate > /dev/null

# Archive overflow/cancellation fixtures intentionally retain publication owners.
# Keep them outside both ordinary backup inputs and later restore certification.
HUBUUM_DATABASE_URL="$HUBUUM_ARCHIVE_TEST_DATABASE_URL" \
    HUBUUM_MIGRATION_DATABASE_URL="$HUBUUM_ARCHIVE_TEST_MIGRATION_DATABASE_URL" \
    cargo run --quiet --features embedded-migrations --bin hubuum-admin -- \
        --migrate > /dev/null

# Crash recovery advances the application generation independently of restores.
HUBUUM_DATABASE_URL="$HUBUUM_CRASH_TEST_DATABASE_URL" \
    HUBUUM_MIGRATION_DATABASE_URL="$HUBUUM_CRASH_TEST_MIGRATION_DATABASE_URL" \
    cargo run --quiet --features embedded-migrations --bin hubuum-admin -- \
        --migrate > /dev/null

# This recovery case intentionally leaves an unresolved external claim in quarantine.
HUBUUM_DATABASE_URL="$HUBUUM_CLAIM_TEST_DATABASE_URL" \
    HUBUUM_MIGRATION_DATABASE_URL="$HUBUUM_CLAIM_TEST_MIGRATION_DATABASE_URL" \
    cargo run --quiet --features embedded-migrations --bin hubuum-admin -- \
        --migrate > /dev/null

# These tests retain independent erasure or receipt authority. Give each its
# own copy of the migrated claim database so neither can affect another suite.
if [ "$HUBUUM_DATABASE_ROLE_TESTS" = true ]; then
    fixture_owner=" OWNER $OWNER_ROLE"
    fixture_reader="$RUNTIME_ROLE"
    fixture_migrator="$MIGRATOR_ROLE"
else
    fixture_owner=""
    fixture_reader="$DB_USER"
    fixture_migrator="$DB_USER"
fi
for database in "$ERASURE_TEST_DB_NAME" "$RETENTION_TEST_DB_NAME" "$RECEIPT_TEST_DB_NAME"; do
    PGPASSWORD=$DB_PASSWORD psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE $database TEMPLATE $CLAIM_TEST_DB_NAME$fixture_owner;" > /dev/null
done
export HUBUUM_ERASURE_TEST_DATABASE_URL="postgres://$fixture_reader:$DB_PASSWORD@$DB_HOST:$DB_PORT/$ERASURE_TEST_DB_NAME$SSL_MODE"
export HUBUUM_ERASURE_TEST_MIGRATION_DATABASE_URL="postgres://$fixture_migrator:$DB_PASSWORD@$DB_HOST:$DB_PORT/$ERASURE_TEST_DB_NAME$SSL_MODE"
export HUBUUM_RETENTION_TEST_DATABASE_URL="postgres://$fixture_reader:$DB_PASSWORD@$DB_HOST:$DB_PORT/$RETENTION_TEST_DB_NAME$SSL_MODE"
export HUBUUM_RETENTION_TEST_MIGRATION_DATABASE_URL="postgres://$fixture_migrator:$DB_PASSWORD@$DB_HOST:$DB_PORT/$RETENTION_TEST_DB_NAME$SSL_MODE"
export HUBUUM_RECEIPT_TEST_DATABASE_URL="postgres://$fixture_reader:$DB_PASSWORD@$DB_HOST:$DB_PORT/$RECEIPT_TEST_DB_NAME$SSL_MODE"
export HUBUUM_RECEIPT_TEST_MIGRATION_DATABASE_URL="postgres://$fixture_migrator:$DB_PASSWORD@$DB_HOST:$DB_PORT/$RECEIPT_TEST_DB_NAME$SSL_MODE"

if [ "${HUBUUM_TEST_PG_STAT_STATEMENTS:-false}" = true ]; then
    if [ "$HUBUUM_DATABASE_ROLE_TESTS" != true ]; then
        echo "The statement-work measurement requires a separate runtime and observer login." >&2
        exit 1
    fi
    PGPASSWORD="$DB_PASSWORD" psql "$ROOT_URL" -v ON_ERROR_STOP=1 \
        -c "\\connect $TEST_DB_NAME" -c 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public' > /dev/null
fi

# Run adapter-native tests before the application suite while the isolated,
# migrated database is available.
"${CARGO_TEST_ENV[@]}" cargo test --workspace --exclude hubuum --exclude hubuum-storage-postgres "$@"
if [ "$#" -eq 0 ]; then
    python3 tests/python/run.py integration schema-budget
fi
if [ "$#" -eq 0 ] && [ "$HUBUUM_DATABASE_ROLE_TESTS" = true ]; then
    "${CARGO_TEST_ENV[@]}" cargo test -p hubuum-storage-postgres \
        --features integration-test-support \
        --test database_privileges \
        split_role_reconciliation_adopts_existing_single_role_objects \
        -- --exact --ignored
fi
"${CARGO_TEST_ENV[@]}" cargo test -p hubuum-storage-postgres \
    --features integration-test-support,scale-benchmark-support,embedded-migrations "$@"

# Any worker sharing the application test database can claim a remote job.
if "${CARGO_TEST_ENV[@]}" \
    HUBUUM_REMOTE_SECRET_REMOTE_SHARED_TOKEN=shared-test-credential \
    HUBUUM_REMOTE_SECRET_REMOTE_SUCCESS_TOKEN=expected-token \
    cargo test --features integration-test-support,embedded-migrations "$@"; then
    echo "Test database dropped: $TEST_DB_NAME"
else
    exit 1
fi
