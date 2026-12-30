"""Verify isolated restore provisioning and cleanup around CI test commands."""

import os
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

from integration.rust_tests import run_tests


class RustCiFixtureTests(unittest.TestCase):
    def exercise(self, failure=None):
        calls = []

        def run(command, **kwargs):
            calls.append((command, kwargs))
            if command[-1] == "--migrate" and (failure == "migration" or
                    failure == "archive_migration" and
                    "/hubuum_archive_" in kwargs["env"]["HUBUUM_DATABASE_URL"] or
                    failure == "crash_migration" and
                    "/hubuum_crash_" in kwargs["env"]["HUBUUM_DATABASE_URL"] or
                    failure == "claim_migration" and
                    "/hubuum_claim_" in kwargs["env"]["HUBUUM_DATABASE_URL"]):
                raise subprocess.CalledProcessError(17, command)
            return subprocess.CompletedProcess(command, 23 if command[0] == "cargo" else 0)

        with patch.dict(os.environ, {"HUBUUM_DATABASE_URL": "postgres://root@localhost/application",
                                     "PG_BIN": "/test/postgres/bin"}), patch(
            "integration.rust_tests.subprocess.run", side_effect=run,
        ):
            try:
                code = run_tests(["cargo", "test"], Path("hubuum-admin"),
                                 "postgres://root@localhost:5433/application?sslmode=require")
            except subprocess.CalledProcessError:
                code = 17
        return code, calls

    def test_runtime_and_restore_authority_are_distinct_from_application(self):
        code, calls = self.exercise()
        self.assertEqual(code, 23)
        env = next(kwargs["env"] for command, kwargs in calls if command[0] == "cargo")
        runtime = urlsplit(env["HUBUUM_RESTORE_TEST_DATABASE_URL"])
        migrator = urlsplit(env["HUBUUM_RESTORE_TEST_MIGRATION_DATABASE_URL"])
        self.assertNotEqual(runtime.username, migrator.username)
        self.assertEqual(runtime.path, migrator.path)
        drill = urlsplit(env["HUBUUM_RESTORE_DRILL_DATABASE_URL"])
        self.assertEqual(drill.username, migrator.username)
        self.assertNotIn(drill.path, ("/application", runtime.path))
        self.assertIn(f"DROP DATABASE IF EXISTS {drill.path[1:]}", calls[-1][1]["input"])
        self.assertNotEqual(runtime.path, "/application")
        self.assertEqual((runtime.port, runtime.query), (5433, "sslmode=require"))
        self.assertEqual(env["HUBUUM_DATABASE_URL"], "postgres://root@localhost/application")

    def test_workers_receive_synthetic_remote_credentials(self):
        _, calls = self.exercise()
        env = next(kwargs["env"] for command, kwargs in calls if command[0] == "cargo")
        self.assertEqual(env["HUBUUM_REMOTE_SECRET_REMOTE_SHARED_TOKEN"], "shared-test-credential")
        self.assertEqual(env["HUBUUM_REMOTE_SECRET_REMOTE_SUCCESS_TOKEN"], "expected-token")

    def test_migration_failure_still_removes_database_and_roles(self):
        code, calls = self.exercise("migration")
        self.assertEqual(code, 17)
        self.assertFalse(any(command[0] == "cargo" for command, _ in calls))
        self.assertIn("DROP DATABASE IF EXISTS", calls[-1][1]["input"])
        self.assertEqual(calls[-1][1]["input"].count("DROP ROLE IF EXISTS"), 3)

    def test_archive_and_crash_have_separate_migrated_storage(self):
        code, calls = self.exercise()
        self.assertEqual(code, 23)
        env = next(kwargs["env"] for command, kwargs in calls if command[0] == "cargo")
        targets = {urlsplit(env[key]).path for key in (
            "HUBUUM_DATABASE_URL", "HUBUUM_RESTORE_TEST_DATABASE_URL",
            "HUBUUM_ARCHIVE_TEST_DATABASE_URL", "HUBUUM_CRASH_TEST_DATABASE_URL",
            "HUBUUM_CLAIM_TEST_DATABASE_URL", "HUBUUM_ERASURE_TEST_DATABASE_URL", "HUBUUM_RETENTION_TEST_DATABASE_URL",
            "HUBUUM_RECEIPT_TEST_DATABASE_URL",
        )}
        self.assertEqual(len(targets), 8)
        for fixture in ("ARCHIVE", "CRASH", "CLAIM"):
            with self.subTest(fixture=fixture):
                runtime = urlsplit(env[f"HUBUUM_{fixture}_TEST_DATABASE_URL"])
                migrator = urlsplit(env[f"HUBUUM_{fixture}_TEST_MIGRATION_DATABASE_URL"])
                self.assertEqual(runtime.path, migrator.path)
                self.assertNotEqual(runtime.username, migrator.username)
                self.assertTrue(any(
                    command[-1] == "--migrate" and
                    kwargs["env"]["HUBUUM_DATABASE_URL"] == runtime.geturl() and
                    kwargs["env"]["HUBUUM_MIGRATION_DATABASE_URL"] == migrator.geturl()
                    for command, kwargs in calls
                ))
                self.assertIn(f"DROP DATABASE IF EXISTS {runtime.path[1:]}", calls[-1][1]["input"])

    def test_control_fixtures_clone_migrated_claim_storage_with_their_own_split_logins(self):
        code, calls = self.exercise()
        self.assertEqual(code, 23)
        test = next(i for i, (command, _) in enumerate(calls) if command[0] == "cargo")
        env = calls[test][1]["env"]
        claim = urlsplit(env["HUBUUM_CLAIM_TEST_DATABASE_URL"])
        for kind in ("ERASURE", "RETENTION", "RECEIPT"):
            with self.subTest(kind=kind):
                runtime = urlsplit(env[f"HUBUUM_{kind}_TEST_DATABASE_URL"])
                migrator = urlsplit(env[f"HUBUUM_{kind}_TEST_MIGRATION_DATABASE_URL"])
                self.assertEqual(runtime.path, migrator.path)
                self.assertNotEqual(runtime.username, migrator.username)
                self.assertEqual(runtime.username, claim.username)
                migration = next(i for i, (command, args) in enumerate(calls)
                                 if command[-1] == "--migrate" and args["env"]["HUBUUM_DATABASE_URL"] == claim.geturl())
                self.assertTrue(any(f"CREATE DATABASE {runtime.path[1:]} TEMPLATE {claim.path[1:]} OWNER " in args.get("input", "")
                                    for _, args in calls[migration + 1:test]))
                self.assertIn(f"DROP DATABASE IF EXISTS {runtime.path[1:]}", calls[-1][1]["input"])

    def test_isolated_migration_failure_cleans_up_all_databases(self):
        for failure in ("archive_migration", "crash_migration", "claim_migration"):
            with self.subTest(failure=failure):
                code, calls = self.exercise(failure)
                self.assertEqual(code, 17)
                self.assertFalse(any(command[0] == "cargo" for command, _ in calls))
                self.assertEqual(calls[-1][1]["input"].count("DROP DATABASE IF EXISTS"), 8)

    def test_failed_test_command_preserves_its_exit_code_and_cleans_up(self):
        code, calls = self.exercise()
        self.assertEqual(code, 23)
        cleanup = calls[-1][1]["input"]
        self.assertLess(cleanup.index("DROP DATABASE"), cleanup.index("DROP ROLE"))
