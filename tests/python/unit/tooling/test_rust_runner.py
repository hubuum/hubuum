"""Exercise database isolation and cleanup without PostgreSQL or Cargo."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from urllib.parse import urlsplit

from support import ROOT


class RustRunnerTests(unittest.TestCase):
    def run_fixture(self, failure="", *, role_tests=None, arguments=(), inherited=None):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shutil.copy(ROOT / "run_tests.sh", root / "run_tests.sh")
            (root / "scripts").mkdir()
            shutil.copy(ROOT / "scripts/build-template-worker.sh", root / "scripts")
            binaries = root / "bin"
            binaries.mkdir()
            stub = binaries / "stub"
            stub.write_text(f"#!{sys.executable}\n" + '''
import json
import os
from pathlib import Path
import sys

name = Path(sys.argv[0]).name
args = sys.argv[1:]
call = {"tool": name, "args": args}
for key in ("HUBUUM_DATABASE_URL", "HUBUUM_MIGRATION_DATABASE_URL",
            "HUBUUM_REMOTE_SECRET_REMOTE_SHARED_TOKEN", "HUBUUM_REMOTE_SECRET_REMOTE_SUCCESS_TOKEN",
            "HUBUUM_RESTORE_TEST_DATABASE_URL", "HUBUUM_RESTORE_TEST_MIGRATION_DATABASE_URL",
            "HUBUUM_ARCHIVE_TEST_DATABASE_URL", "HUBUUM_ARCHIVE_TEST_MIGRATION_DATABASE_URL",
            "HUBUUM_CRASH_TEST_DATABASE_URL", "HUBUUM_CRASH_TEST_MIGRATION_DATABASE_URL",
            "HUBUUM_CLAIM_TEST_DATABASE_URL", "HUBUUM_CLAIM_TEST_MIGRATION_DATABASE_URL",
            "HUBUUM_ERASURE_TEST_DATABASE_URL", "HUBUUM_ERASURE_TEST_MIGRATION_DATABASE_URL",
            "HUBUUM_RETENTION_TEST_DATABASE_URL", "HUBUUM_RETENTION_TEST_MIGRATION_DATABASE_URL",
            "HUBUUM_RECEIPT_TEST_DATABASE_URL", "HUBUUM_RECEIPT_TEST_MIGRATION_DATABASE_URL",
            "HUBUUM_DATABASE_ROLE_TESTS", "HUBUUM_DATABASE_ROLE_MODE",
            "HUBUUM_DATABASE_OWNER_ROLE", "HUBUUM_DATABASE_MIGRATOR_ROLE",
            "HUBUUM_DATABASE_RUNTIME_ROLE", "PGOPTIONS", "CARGO_BIN_EXE_hubuum-template-worker"):
    call[key] = os.environ.get(key)
with open(os.environ["RUNNER_CALLS"], "a") as output:
    output.write(json.dumps(call) + "\\n")
if name == "cargo":
    if "--message-format=json" in args:
        print(json.dumps({"reason": "compiler-artifact", "target": {"name": "dependency"}}))
        if os.environ["RUNNER_FAILURE"] != "worker_artifact":
            print(json.dumps({"reason": "compiler-artifact", "target": {"name": "hubuum-template-worker"},
                              "executable": "/separate build directory/template worker"}))
    restore_migration = "--migrate" in args and (call["HUBUUM_DATABASE_URL"] or "").endswith("_restore")
    archive_migration = "--migrate" in args and (call["HUBUUM_DATABASE_URL"] or "").endswith("_archive")
    crash_migration = "--migrate" in args and (call["HUBUUM_DATABASE_URL"] or "").endswith("_crash")
    claim_migration = "--migrate" in args and (call["HUBUUM_DATABASE_URL"] or "").endswith("_claim")
    application_tests = args == ["test", "--features", "integration-test-support,embedded-migrations"]
    if (os.environ["RUNNER_FAILURE"] == "migration" and restore_migration
            or os.environ["RUNNER_FAILURE"] == "archive_migration" and archive_migration
            or os.environ["RUNNER_FAILURE"] == "crash_migration" and crash_migration
            or os.environ["RUNNER_FAILURE"] == "claim_migration" and claim_migration
            or os.environ["RUNNER_FAILURE"] == "tests" and application_tests):
        sys.exit(17)
if name == "diesel" and os.environ["RUNNER_FAILURE"] == "diesel":
    sys.exit(17)
if name == "python3" and args[:1] == ["-c"]:
    os.execv(sys.executable, [sys.executable, *args])
''')
            stub.chmod(0o755)
            for name in ("cargo", "diesel", "psql", "python3"):
                (binaries / name).symlink_to(stub)
            log = root / "calls.jsonl"
            environment = {
                key: value for key, value in os.environ.items()
                if not key.startswith("HUBUUM_") and key != "PGOPTIONS"
            }
            environment.update({
                "PATH": f"{binaries}:{os.environ['PATH']}",
                "HUBUUM_TEST_DB_PASSWORD": "fixture-password",
                "RUNNER_CALLS": str(log),
                "RUNNER_FAILURE": failure,
            })
            environment.update(inherited or {})
            if role_tests is not None:
                environment["HUBUUM_DATABASE_ROLE_TESTS"] = role_tests
            result = subprocess.run(
                ["bash", "run_tests.sh", *arguments], cwd=root, env=environment,
                capture_output=True, text=True, timeout=30,
            )
            calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
            return result, calls

    def test_role_tests_default_to_enabled_and_accept_explicit_true(self):
        for role_tests in (None, "true"):
            with self.subTest(role_tests=role_tests):
                result, calls = self.run_fixture(role_tests=role_tests)
                self.assertEqual(result.returncode, 0, result.stderr)
                tests = [call for call in calls
                         if call["tool"] == "cargo" and call["args"][0] == "test"]
                self.assertEqual(len(tests), 4)
                for call in tests:
                    self.assertEqual(call["HUBUUM_DATABASE_ROLE_TESTS"], "true")
                    self.assertEqual(call["HUBUUM_DATABASE_ROLE_MODE"], "split")
                self.assertTrue(any(
                    call["tool"] == "psql" and "scripts/create-test-database-roles.sql" in call["args"]
                    for call in calls
                ))

    def test_invalid_role_test_setting_fails_before_building_or_provisioning(self):
        for role_tests in ("", "TRUE", "0", "yes", "false "):
            with self.subTest(role_tests=role_tests):
                result, calls = self.run_fixture(role_tests=role_tests)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("HUBUUM_DATABASE_ROLE_TESTS", result.stdout + result.stderr)
                self.assertFalse(any(call["tool"] in {"cargo", "diesel", "psql"} for call in calls))

    def test_all_rust_suites_receive_cargo_reported_worker_path(self):
        result, calls = self.run_fixture()
        self.assertEqual(result.returncode, 0, result.stderr)
        tests = [call for call in calls if call["tool"] == "cargo" and call["args"][0] == "test"]
        self.assertEqual(len(tests), 4)
        for call in tests:
            self.assertEqual(call["CARGO_BIN_EXE_hubuum-template-worker"],
                             "/separate build directory/template worker")

    def test_only_application_workers_receive_synthetic_remote_credentials(self):
        result, calls = self.run_fixture()
        self.assertEqual(result.returncode, 0, result.stderr)
        application = next(call for call in calls if call["tool"] == "cargo" and call["args"][:2] == [
            "test", "--features",
        ])
        for key, value in (("HUBUUM_REMOTE_SECRET_REMOTE_SHARED_TOKEN", "shared-test-credential"),
                           ("HUBUUM_REMOTE_SECRET_REMOTE_SUCCESS_TOKEN", "expected-token")):
            self.assertEqual([call[key] for call in calls if call[key] is not None], [value])
            self.assertEqual(application[key], value)

    def test_missing_worker_artifact_fails_before_database_provisioning(self):
        result, calls = self.run_fixture("worker_artifact")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("exactly one template worker", result.stderr)
        self.assertFalse(any(call["tool"] in {"diesel", "psql"} for call in calls))

    def test_single_login_runs_general_suites_with_separate_migrated_restore_database(self):
        result, calls = self.run_fixture(role_tests="false")
        self.assertEqual(result.returncode, 0, result.stderr)
        tests = [call for call in calls if call["tool"] == "cargo" and call["args"][0] == "test"]
        self.assertEqual([call["args"] for call in tests], [
            ["test", "--workspace", "--exclude", "hubuum", "--exclude", "hubuum-storage-postgres"],
            ["test", "-p", "hubuum-storage-postgres", "--features",
             "integration-test-support,scale-benchmark-support,embedded-migrations"],
            ["test", "--features", "integration-test-support,embedded-migrations"],
        ])
        self.assertTrue(any(
            call["tool"] == "python3" and call["args"] == [
                "tests/python/run.py", "integration", "schema-budget",
            ] for call in calls
        ))
        for call in tests:
            self.assertEqual(call["HUBUUM_DATABASE_ROLE_TESTS"], "false")
            self.assertEqual(call["HUBUUM_DATABASE_ROLE_MODE"], "single")
            application = urlsplit(call["HUBUUM_DATABASE_URL"])
            restore = urlsplit(call["HUBUUM_RESTORE_TEST_DATABASE_URL"])
            archive = urlsplit(call["HUBUUM_ARCHIVE_TEST_DATABASE_URL"])
            crash = urlsplit(call["HUBUUM_CRASH_TEST_DATABASE_URL"])
            self.assertEqual(application.username, "postgres")
            self.assertEqual(restore.username, application.username)
            self.assertNotEqual(application.path, restore.path)
            self.assertEqual(archive.username, application.username)
            self.assertEqual(crash.username, application.username)
            self.assertEqual(len({application.path, restore.path, archive.path, crash.path}), 4)
            self.assertEqual(call["HUBUUM_DATABASE_URL"], call["HUBUUM_MIGRATION_DATABASE_URL"])
            self.assertEqual(call["HUBUUM_RESTORE_TEST_DATABASE_URL"],
                             call["HUBUUM_RESTORE_TEST_MIGRATION_DATABASE_URL"])
            self.assertEqual(call["HUBUUM_ARCHIVE_TEST_DATABASE_URL"],
                             call["HUBUUM_ARCHIVE_TEST_MIGRATION_DATABASE_URL"])
            self.assertEqual(call["HUBUUM_CRASH_TEST_DATABASE_URL"],
                             call["HUBUUM_CRASH_TEST_MIGRATION_DATABASE_URL"])
        first_test = calls.index(tests[0])
        for key in ("HUBUUM_DATABASE_URL", "HUBUUM_RESTORE_TEST_DATABASE_URL",
                    "HUBUUM_ARCHIVE_TEST_DATABASE_URL", "HUBUUM_CRASH_TEST_DATABASE_URL",
                    "HUBUUM_CLAIM_TEST_DATABASE_URL"):
            database_url = tests[0][key]
            self.assertTrue(any(
                call["tool"] == "cargo" and "--migrate" in call["args"]
                and call["HUBUUM_DATABASE_URL"] == database_url
                and call["HUBUUM_MIGRATION_DATABASE_URL"] == database_url
                for call in calls[:first_test]
            ), f"missing production migration for {key}")

    def test_single_login_clears_inherited_split_role_configuration(self):
        roles = ("HUBUUM_DATABASE_OWNER_ROLE", "HUBUUM_DATABASE_MIGRATOR_ROLE",
                 "HUBUUM_DATABASE_RUNTIME_ROLE")
        inherited = {name: "stale_role" for name in roles}
        inherited.update({
            "HUBUUM_DATABASE_ROLE_MODE": "split",
            "HUBUUM_MIGRATION_DATABASE_URL": "postgres://stale_role:password@localhost/stale",
            "PGOPTIONS": "-c role=stale_role",
        })
        result, calls = self.run_fixture(role_tests="false", inherited=inherited)
        self.assertEqual(result.returncode, 0, result.stderr)
        for call in calls:
            if call["tool"] in {"psql", "diesel"} or (
                    call["tool"] == "cargo" and call["args"][0] in {"run", "test"}):
                self.assertFalse(call["PGOPTIONS"])
            if call["tool"] == "cargo" and call["args"][0] in {"run", "test"}:
                for name in roles:
                    self.assertIsNone(call[name])
        sql = "\n".join(" ".join(call["args"]) for call in calls if call["tool"] == "psql")
        self.assertNotIn("create-test-database-roles.sql", sql)
        self.assertNotIn("DROP ROLE", sql)
        self.assertNotIn("REVOKE", sql)
        self.assertNotIn(" OWNER ", sql)

    def test_single_login_failure_removes_every_created_database_without_roles(self):
        for failure in ("diesel", "migration", "archive_migration", "crash_migration",
                        "claim_migration", "tests"):
            with self.subTest(failure=failure):
                result, calls = self.run_fixture(failure, role_tests="false")
                self.assertNotEqual(result.returncode, 0)
                sql = [call["args"][call["args"].index("-c") + 1] for call in calls
                       if call["tool"] == "psql" and "-c" in call["args"]]
                created = [statement.removesuffix(";").split()[2]
                           for statement in sql if statement.startswith("CREATE DATABASE ")]
                self.assertTrue(created)
                for name in created:
                    self.assertTrue(f"DROP DATABASE {name};" in sql
                                    or f"DROP DATABASE IF EXISTS {name};" in sql,
                                    f"database {name} was not cleaned up after {failure}")
                self.assertFalse(any("DROP ROLE" in statement for statement in sql))

    def test_control_databases_clone_the_migrated_claim_fixture_before_tests(self):
        for roles in ("false", "true"):
            with self.subTest(roles=roles):
                result, calls = self.run_fixture(role_tests=roles)
                self.assertEqual(result.returncode, 0, result.stderr)
                first_test = next(i for i, call in enumerate(calls)
                                  if call["tool"] == "cargo" and call["args"][0] == "test")
                for fixture in ("ERASURE", "RETENTION", "RECEIPT"):
                    runtime = urlsplit(calls[first_test][f"HUBUUM_{fixture}_TEST_DATABASE_URL"])
                    migrator = urlsplit(calls[first_test][f"HUBUUM_{fixture}_TEST_MIGRATION_DATABASE_URL"])
                    claim = urlsplit(calls[first_test]["HUBUUM_CLAIM_TEST_DATABASE_URL"])
                    self.assertNotEqual(runtime.path, claim.path)
                    self.assertEqual(runtime.path, migrator.path)
                    self.assertEqual(runtime.username, claim.username)
                    self.assertEqual(runtime.username == migrator.username, roles == "false")
                    migration = next(i for i, call in enumerate(calls[:first_test])
                                     if call["tool"] == "cargo" and "--migrate" in call["args"]
                                     and call["HUBUUM_DATABASE_URL"] == claim.geturl())
                    create = f"CREATE DATABASE {runtime.path[1:]} TEMPLATE {claim.path[1:]}"
                    if roles == "true":
                        create += " OWNER " + calls[first_test]["HUBUUM_DATABASE_OWNER_ROLE"]
                    self.assertTrue(any(
                        call["tool"] == "psql" and create + ";" in call["args"]
                        for call in calls[migration + 1:first_test]
                    ))

    def test_targeted_arguments_are_forwarded_to_each_general_suite(self):
        arguments = ["some::test", "--", "--exact", "--nocapture"]
        for role_tests in ("true", "false"):
            with self.subTest(role_tests=role_tests):
                result, calls = self.run_fixture(role_tests=role_tests, arguments=arguments)
                self.assertEqual(result.returncode, 0, result.stderr)
                tests = [call for call in calls
                         if call["tool"] == "cargo" and call["args"][0] == "test"]
                self.assertEqual(len(tests), 3)
                for call in tests:
                    self.assertEqual(call["args"][-len(arguments):], arguments)
                self.assertFalse(any("schema-budget" in call["args"] for call in calls))

    def test_restore_contract_uses_separately_migrated_database_with_split_roles(self):
        result, calls = self.run_fixture()
        self.assertEqual(result.returncode, 0, result.stderr)
        tests = next(call for call in calls if call["tool"] == "cargo" and call["args"] == [
            "test", "--features", "integration-test-support,embedded-migrations",
        ])
        application = urlsplit(tests["HUBUUM_DATABASE_URL"])
        runtime = urlsplit(tests["HUBUUM_RESTORE_TEST_DATABASE_URL"])
        migrator = urlsplit(tests["HUBUUM_RESTORE_TEST_MIGRATION_DATABASE_URL"])
        self.assertNotEqual(application.path, runtime.path)
        self.assertEqual(runtime.path, migrator.path)
        self.assertNotEqual(runtime.username, migrator.username)
        self.assertEqual(application.username, runtime.username)
        self.assertTrue(any(
            call["tool"] == "cargo" and "--migrate" in call["args"]
            and call["HUBUUM_DATABASE_URL"] == runtime.geturl()
            and call["HUBUUM_MIGRATION_DATABASE_URL"] == migrator.geturl()
            for call in calls
        ))

    def test_archive_and_crash_have_distinct_migrated_storage_with_split_roles(self):
        result, calls = self.run_fixture()
        self.assertEqual(result.returncode, 0, result.stderr)
        tests = next(call for call in calls if call["tool"] == "cargo" and call["args"] == [
            "test", "--features", "integration-test-support,embedded-migrations",
        ])
        targets = {urlsplit(tests[key]).path for key in (
            "HUBUUM_DATABASE_URL", "HUBUUM_RESTORE_TEST_DATABASE_URL",
            "HUBUUM_ARCHIVE_TEST_DATABASE_URL", "HUBUUM_CRASH_TEST_DATABASE_URL",
            "HUBUUM_CLAIM_TEST_DATABASE_URL",
        )}
        self.assertEqual(len(targets), 5)
        for fixture in ("ARCHIVE", "CRASH", "CLAIM"):
            with self.subTest(fixture=fixture):
                runtime = urlsplit(tests[f"HUBUUM_{fixture}_TEST_DATABASE_URL"])
                migrator = urlsplit(tests[f"HUBUUM_{fixture}_TEST_MIGRATION_DATABASE_URL"])
                self.assertEqual(runtime.path, migrator.path)
                self.assertNotEqual(runtime.username, migrator.username)
                self.assertTrue(any(
                    call["tool"] == "cargo" and "--migrate" in call["args"]
                    and call["HUBUUM_DATABASE_URL"] == runtime.geturl()
                    and call["HUBUUM_MIGRATION_DATABASE_URL"] == migrator.geturl()
                    for call in calls
                ))

    def test_failure_removes_all_databases_before_removing_shared_roles(self):
        for failure in ("migration", "archive_migration", "crash_migration", "claim_migration", "tests"):
            with self.subTest(failure=failure):
                result, calls = self.run_fixture(failure)
                self.assertNotEqual(result.returncode, 0)
                restore = next(call for call in calls if call["tool"] == "cargo"
                               and (call["HUBUUM_DATABASE_URL"] or "").endswith("_restore"))
                restore_name = urlsplit(restore["HUBUUM_DATABASE_URL"]).path.removeprefix("/")
                application_name = restore_name.removesuffix("_restore")
                sql = [call["args"][-1] for call in calls
                       if call["tool"] == "psql" and "-c" in call["args"]]
                for name in (restore_name, application_name + "_drill", application_name, application_name + "_archive",
                             application_name + "_crash", application_name + "_claim",
                             application_name + "_erasure", application_name + "_retention",
                             application_name + "_receipt"):
                    self.assertIn(f"DROP DATABASE IF EXISTS {name};", sql)
                self.assertIn("DROP ROLE IF EXISTS", sql[-1])
