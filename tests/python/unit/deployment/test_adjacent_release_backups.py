"""Exercise the adjacent-release restore transition guard without containers."""

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from support import SCRIPTS


class OwnershipRollbackTests(unittest.TestCase):
    previous = ["20261001000001", "20261206000001"]
    project = [previous[0], "20261205000001", previous[1], "20261206000003"]
    ownership = "20261212000001"

    def rollback(self, candidate, reverted):
        script = (SCRIPTS / "test-adjacent-release-upgrade.sh").read_text()
        function = "ownership_rollback_mode() {" + script.split(
            "ownership_rollback_mode() {", 1
        )[1].split("\n}\n", 1)[0] + "\n}\n"
        return subprocess.run([
            "bash", "-c", function + 'ownership_rollback_mode "$@"', "fixture",
            json.dumps(self.previous), json.dumps(candidate), json.dumps(reverted),
        ], capture_output=True, text=True, timeout=10)

    def test_ownership_only_preserves_candidate_writes(self):
        result = self.rollback([*self.previous, self.ownership], self.previous)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "revert-class-ownership")

    def test_project_migrations_require_the_original_snapshot(self):
        result = self.rollback([*self.project, self.ownership], self.project)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "pre-upgrade-database-snapshot")

    def test_unexpected_history_cannot_start_the_previous_release(self):
        candidate = [*self.project, self.ownership]
        for before, after in (
            (candidate, candidate),
            (candidate, self.previous),
            (candidate, []),
            ([*candidate, "20261213000001"], candidate),
            ([self.previous[1], self.ownership], [self.previous[1]]),
        ):
            with self.subTest(before=before, after=after):
                self.assertNotEqual(self.rollback(before, after).returncode, 0)


class BackupTransitionTests(unittest.TestCase):
    def restore(self, source_version, candidate_version):
        script = (SCRIPTS / "test-adjacent-release-upgrade.sh").read_text()
        function = "verify_restore_artifact() {" + script.split(
            "verify_restore_artifact() {", 1
        )[1].split("\n}\n", 1)[0] + "\n}\n"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "source.json").write_text(json.dumps({"backup_version": source_version}))
            (root / "current.json").write_text(json.dumps({"backup_version": candidate_version}))
            result = subprocess.run([
                "bash", "-c", """
set -euo pipefail
test_root="$1"
current_backup_file="$test_root/current.json"
compose_fixture() {
  printf '%s\n' "$*" >> "$test_root/commands"
  printf '%s\n' '{"result":"passed","mode":"isolated_restore","restore_test":{"storage_ready":true,"target_cleanup":"schema_reset"}}'
}
compose=(compose_fixture)
""" + function + """
verify_restore_artifact "$test_root/source.json" postgres://fixture/disposable "$test_root/report.json" reset
""", "fixture", directory,
            ], capture_output=True, text=True, timeout=10)
            report = json.loads((root / "report.json").read_text()) if result.returncode == 0 else None
            commands = (root / "commands").read_text() if (root / "commands").exists() else ""
            return result, report, commands

    def test_supported_predecessors_use_the_candidate_directly(self):
        for source, candidate in (
            (6, 7), (6, 8), (7, 8), (6, 9), (7, 9), (8, 9), (9, 9),
            (6, 10), (7, 10), (8, 10), (9, 10), (10, 10),
            (6, 11), (7, 11), (8, 11), (9, 11), (10, 11), (11, 11),
            (6, 12), (7, 12), (8, 12), (9, 12), (10, 12), (11, 12), (12, 12),
        ):
            with self.subTest(source=source, candidate=candidate):
                result, report, commands = self.restore(source, candidate)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("candidate-api --verify-backup /verification/source.json", commands)
                self.assertEqual(report["recovery"], {
                    "path": "direct", "source_backup_version": source,
                    "candidate_backup_version": candidate, "candidate_storage_ready": True,
                    "target_cleanup": "schema_reset",
                })

    def test_unreviewed_transitions_do_not_attempt_restore(self):
        for source, candidate in (
            (5, 9), (9, 8), (5, 10), (10, 9), (5, 11), (11, 10),
            (5, 12), (12, 11), (13, 12), (11, 13), (12, 13),
        ):
            with self.subTest(source=source, candidate=candidate):
                result, _, commands = self.restore(source, candidate)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"untested backup format transition {source} -> {candidate}", result.stderr)
                self.assertEqual(commands, "")
