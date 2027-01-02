"""Run Rust tests with isolated split-role databases for stateful storage operations."""

import argparse
import os
from pathlib import Path
import secrets
import subprocess
from urllib.parse import urlsplit, urlunsplit
import uuid

from support import ROOT


def run_tests(command, admin, database_url, *, execute=None):
    suffix = uuid.uuid4().hex[:16]
    database = f"hubuum_restore_{suffix}"
    archive_database = f"hubuum_archive_{suffix}"
    crash_database = f"hubuum_crash_{suffix}"
    claim_database = f"hubuum_claim_{suffix}"
    erasure_database = f"hubuum_erasure_{suffix}"
    retention_database = f"hubuum_retention_{suffix}"
    receipt_database = f"hubuum_receipt_{suffix}"
    owner, migrator, runtime = (f"hubuum_{role}_{suffix}" for role in ("owner", "migrator", "runtime"))
    password = secrets.token_hex(24)
    source = urlsplit(database_url)
    if source.scheme not in ("postgres", "postgresql") or not source.hostname:
        raise ValueError("Rust test provisioning requires a PostgreSQL test database URL")
    host = f"[{source.hostname}]" if ":" in source.hostname else source.hostname
    authority = host + (f":{source.port}" if source.port else "")

    drill = f"{database}_drill"

    def url(role, target=database):
        return urlunsplit((source.scheme, f"{role}:{password}@{authority}", f"/{target}", source.query, ""))

    psql = str(Path(os.environ["PG_BIN"]) / "psql.exe") if os.name == "nt" else "psql"

    def sql(statement):
        return subprocess.run([psql, database_url, "-X", "-v", "ON_ERROR_STOP=1"],
                              input=statement, text=True, check=True, stdout=subprocess.DEVNULL)

    try:
        # All interpolated identifiers and the password are generated hex/ASCII;
        # caller-supplied URL components never enter SQL text.
        sql(f"CREATE ROLE {owner} NOLOGIN;\n"
            f"CREATE ROLE {migrator} LOGIN PASSWORD '{password}';\n"
            f"CREATE ROLE {runtime} LOGIN PASSWORD '{password}';\n"
            f"GRANT {owner} TO {migrator};\n"
            f"CREATE DATABASE {database} OWNER {owner};\n"
            f"CREATE DATABASE {archive_database} OWNER {owner};\n"
            f"CREATE DATABASE {crash_database} OWNER {owner};\n"
            f"CREATE DATABASE {claim_database} OWNER {owner};\n"
            f"CREATE DATABASE {drill} OWNER {migrator};\n")
        migration_env = {**os.environ,
                         "HUBUUM_DATABASE_ROLE_MODE": "split",
                         "HUBUUM_DATABASE_OWNER_ROLE": owner,
                         "HUBUUM_DATABASE_MIGRATOR_ROLE": migrator,
                         "HUBUUM_DATABASE_RUNTIME_ROLE": runtime}
        for target in (database, archive_database, crash_database, claim_database):
            env = {**migration_env,
                   "HUBUUM_DATABASE_URL": url(runtime, target),
                   "HUBUUM_MIGRATION_DATABASE_URL": url(migrator, target)}
            subprocess.run([str(admin), "--migrate"], env=env, cwd=ROOT, check=True)
        # Each test owns persistent control state. Clone the migrated template before opening test connections.
        for target in (erasure_database, retention_database, receipt_database):
            sql(f"CREATE DATABASE {target} TEMPLATE {claim_database} OWNER {owner};")
        test_env = {**os.environ,
                    "HUBUUM_REMOTE_SECRET_REMOTE_SHARED_TOKEN": "shared-test-credential",
                    "HUBUUM_REMOTE_SECRET_REMOTE_SUCCESS_TOKEN": "expected-token",
                    "HUBUUM_RESTORE_DRILL_DATABASE_URL": url(migrator, drill),
                    "HUBUUM_RESTORE_TEST_DATABASE_URL": url(runtime),
                    "HUBUUM_RESTORE_TEST_MIGRATION_DATABASE_URL": url(migrator),
                    "HUBUUM_ARCHIVE_TEST_DATABASE_URL": url(runtime, archive_database),
                    "HUBUUM_ARCHIVE_TEST_MIGRATION_DATABASE_URL": url(migrator, archive_database),
                    "HUBUUM_CRASH_TEST_DATABASE_URL": url(runtime, crash_database),
                    "HUBUUM_CRASH_TEST_MIGRATION_DATABASE_URL": url(migrator, crash_database),
                    "HUBUUM_CLAIM_TEST_DATABASE_URL": url(runtime, claim_database),
                    "HUBUUM_CLAIM_TEST_MIGRATION_DATABASE_URL": url(migrator, claim_database),
                    "HUBUUM_RETENTION_TEST_DATABASE_URL": url(runtime, retention_database),
                    "HUBUUM_RETENTION_TEST_MIGRATION_DATABASE_URL": url(migrator, retention_database),
                    "HUBUUM_RECEIPT_TEST_DATABASE_URL": url(runtime, receipt_database),
                    "HUBUUM_RECEIPT_TEST_MIGRATION_DATABASE_URL": url(migrator, receipt_database),
                    "HUBUUM_ERASURE_TEST_DATABASE_URL": url(runtime, erasure_database),
                    "HUBUUM_ERASURE_TEST_MIGRATION_DATABASE_URL": url(migrator, erasure_database)}
        if execute is not None:
            return execute(command, test_env)
        return subprocess.run(command, env=test_env, cwd=ROOT, check=False).returncode
    finally:
        sql(f"DROP DATABASE IF EXISTS {drill} WITH (FORCE);\n"
            f"DROP DATABASE IF EXISTS {receipt_database} WITH (FORCE);\n"
            f"DROP DATABASE IF EXISTS {retention_database} WITH (FORCE);\n"
            f"DROP DATABASE IF EXISTS {erasure_database} WITH (FORCE);\n"
            f"DROP DATABASE IF EXISTS {claim_database} WITH (FORCE);\n"
            f"DROP DATABASE IF EXISTS {crash_database} WITH (FORCE);\n"
            f"DROP DATABASE IF EXISTS {archive_database} WITH (FORCE);\n"
            f"DROP DATABASE IF EXISTS {database} WITH (FORCE);\n"
            f"DROP ROLE IF EXISTS {runtime};\n"
            f"DROP ROLE IF EXISTS {migrator};\n"
            f"DROP ROLE IF EXISTS {owner};\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--admin-binary", type=Path,
                        default=ROOT / "target" / "release" / ("hubuum-admin.exe" if os.name == "nt" else "hubuum-admin"))
    parser.add_argument("--database-url", default=os.environ.get("HUBUUM_DATABASE_URL"))
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not args.database_url or not command:
        parser.error("provide a test database URL and a command after --")
    return run_tests(command, args.admin_binary, args.database_url)
