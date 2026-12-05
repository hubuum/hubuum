"""Final reports include late/failing work and read artifacts only as data."""

import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from support import load_script


report = load_script("benchmark-report.py")
github = load_script("benchmark_github.py")


class BenchmarkReportTests(unittest.TestCase):
    def setUp(self):
        self.run = {"html_url": "https://example.test/run", "head_sha": "abc", "conclusion": "failure",
                    "created_at": "2026-10-01T00:00:00Z", "run_attempt": 1, "run_number": 8}
        self.selection = {"scopes": ["micro", "postgres", "runtime", "resources"], "tags": ["query"],
                          "profile": "standard", "reasons": ["explicit selection"]}

    def job(self, name, conclusion="success", end="2026-10-01T00:01:00Z"):
        return {"name": name, "status": "completed", "conclusion": conclusion,
                "started_at": "2026-10-01T00:00:00Z", "completed_at": end, "steps": []}

    def test_final_report_includes_late_postgres_and_other_groups(self):
        jobs = [self.job("Benchmarks (micro) / benchmark"),
                self.job("Benchmarks (postgres) / benchmark", "failure", "2026-10-01T00:03:00Z"),
                self.job("Runtime behavior validation", "cancelled"),
                self.job("Template and schema resource evidence")]
        body = report.render(self.run, jobs, [("selection.json", self.selection)], [])
        self.assertIn("| postgres | failed | 3.00 min |", body)
        self.assertIn("| runtime | cancelled |", body)
        self.assertIn("| resources | passed |", body)
        self.assertIn("6.00 runner minutes", body)
        self.assertIn("3.00 minutes", body)
        self.assertIn("Queue time: unavailable", body)

    def test_missing_evidence_is_not_a_success(self):
        body = report.render(self.run, [], [], [])
        self.assertIn("Selection evidence unavailable", body)
        self.assertIn("| postgres | unavailable |", body)

    def test_explicit_target_reports_only_its_discovered_scope(self):
        selection = {**self.selection, "scopes": ["micro", "postgres"]}
        targets = {"include": [{"name": "micro", "selected_targets": ["gungraun:query/Cargo.toml:parse"]}]}
        body = report.render(self.run, [], [("selection.json", selection), ("target-selection.json", targets)], [])
        self.assertIn("Scopes: micro.", body)
        self.assertIn("| postgres | no selected targets |", body)

    def test_duplicate_artifact_copies_do_not_duplicate_work(self):
        record = {"operation_id": "one", "label": "unique-operation", "compile_seconds": 10}
        records = [("performance.jsonl", record), ("performance.jsonl", dict(record))]
        body = report.render(self.run, [], records, [])
        self.assertEqual(body.count("unique-operation"), 1)

    def test_measurement_names_are_escaped_and_profiles_visible(self):
        result = {"benchmark_name": "<b>|bad", "feature_name": "default [quick]", "backend": "criterion", "delta_pct": 4}
        body = report.render(self.run, [], [("result.json", result)], [])
        self.assertIn("&lt;b&gt;&#124;bad", body)
        self.assertIn("default [quick]", body)

    def test_older_run_cannot_overwrite_newer_or_changed_head(self):
        pr = {"head": {"sha": "abc"}}
        self.assertFalse(report.current_run(self.run, pr, [{**self.run, "run_number": 9, "status": "in_progress"}]))
        self.assertFalse(report.current_run(self.run, {"head": {"sha": "different"}}, []))
        self.assertFalse(report.current_run(self.run, pr, [{**self.run, "run_attempt": 2}]))
        self.assertTrue(report.current_run(self.run, pr, [self.run]))

    def test_archive_is_read_without_extracting_executable_content(self):
        data = io.BytesIO()
        with zipfile.ZipFile(data, "w") as archive:
            archive.writestr("selection.json", json.dumps(self.selection))
            archive.writestr("payload.py", "raise RuntimeError('must not run')")
        self.assertEqual(report.read_evidence(data.getvalue()), [("selection.json", self.selection)])

    def test_ignored_label_run_cannot_replace_or_fence_previous_results(self):
        useful = {**self.run, "id": 8, "status": "completed"}
        ignored = {**useful, "id": 9, "run_number": 9}
        jobs = lambda run: [{"conclusion": "skipped" if run["id"] == 9 else "success"}]
        self.assertEqual(report.latest_participating_run(ignored, [ignored, useful], jobs), useful)

    def test_newer_active_run_defers_the_final_comment(self):
        old = {**self.run, "id": 8, "status": "completed"}
        new = {**old, "id": 9, "run_number": 9, "status": "in_progress"}
        self.assertIsNone(report.latest_participating_run(old, [old, new], lambda run: []))

    def test_legacy_bot_report_is_migrated_without_touching_user_comments(self):
        user = {"id": 1, "user": {"login": "person"}, "body": "<!-- rust-pr-bench -->"}
        legacy = {"id": 2, "user": {"login": "github-actions[bot]"}, "body": "<!-- rust-pr-bench -->"}
        current = {"id": 3, "user": {"login": "github-actions[bot]"}, "body": report.MARKER}
        self.assertEqual(report.report_comments([user, legacy, current]), [current, legacy])

    def test_archive_traversal_is_rejected(self):
        data = io.BytesIO()
        with zipfile.ZipFile(data, "w") as archive:
            archive.writestr("../selection.json", "{}")
        with self.assertRaisesRegex(ValueError, "path"):
            report.read_evidence(data.getvalue())

    def test_paginated_job_metadata_is_complete(self):
        with patch.object(github, "api", side_effect=[{"jobs": [{}] * 100}, {"jobs": [{}]}]) as request:
            self.assertEqual(len(github.pages("jobs?filter=latest", "jobs")), 101)
        self.assertIn("&per_page=100&page=2", request.call_args.args[0])

    def test_empty_and_missing_selections_are_forwarded_separately(self):
        for evidence, expected in [
            ([], None),
            ([("selection.json", {**self.selection, "scopes": []})], []),
            ([("selection.json", self.selection)], None),
            ([("selection.json", self.selection), ("target-selection.json", {"include": []})], []),
        ]:
            with self.subTest(evidence=evidence):
                self.assertEqual(report.comment_context(self.run, [], evidence, [], [])["expected"], expected)

    def test_upload_keeps_details_and_only_the_renderer_summary_is_published(self):
        run = {**self.run, "id": 8, "event": "pull_request", "path": ".github/workflows/benchmarks.yml",
               "status": "completed", "pull_requests": [{"number": 25}]}
        scope = self.job("Benchmarks (micro) / benchmark", "failure")
        reasons = [f"affected input: {n}" for n in range(205)]
        plan = {**self.selection, "scopes": ["micro"], "reasons": reasons}
        targets = {"include": [{"name": "micro", "selected_targets": ["criterion:Cargo.toml:a", "criterion:Cargo.toml:b"]}]}
        summary = {"count": 2, "latest": {"commit": "abc", "summary": {"improved": 0, "regressions": 2, "accepted_regressions": 1}}}
        markdown = "Complete backend metrics"
        archive_files = [
            ("performance-selection-1", {"selection.json": plan}),
            ("performance-target-selection-1", {"target-selection.json": targets}),
            ("bench-report-example", {"summary-criterion.json": summary, "report-criterion.md": markdown}),
            ("bench-result-build", {"performance.jsonl": {"label": "base compiler", "compile_seconds": 42}}),
        ]
        for bench, delta in [("a", 5), ("b", 6)]:
            archive_files.append((f"bench-result-{bench}", {"result.json": {"benchmark_name": bench,
                "backend": "criterion", "feature_name": "default", "base_total": 100, "head_total": 100 + delta, "delta_pct": delta}}))
        artifacts = []
        responses = {"repo/actions/runs/8": run}
        for index, (name, files) in enumerate(archive_files):
            data = io.BytesIO()
            with zipfile.ZipFile(data, "w") as archive:
                for filename, value in files.items():
                    archive.writestr(filename, value if isinstance(value, str) else json.dumps(value))
            artifacts.append({"id": index, "name": name, "created_at": run["created_at"]})
            responses[f"repo/actions/artifacts/{index}/zip"] = data.getvalue()
        with tempfile.TemporaryDirectory() as directory:
            output, state = Path(directory) / "performance-report.md", Path(directory) / "state.json"
            with patch.object(report, "api", side_effect=lambda path, **_: responses[path]), \
                 patch.object(report, "latest_run", return_value=run), patch.object(report, "jobs_for", return_value=[scope]), \
                 patch.object(report, "pages", return_value=artifacts), patch.object(report.subprocess, "run") as render:
                render.return_value.stdout = json.dumps({"comment": "compact verdict", "problems": []})
                report.prepare("repo", 8, output, state, "shared/compact_report.py")
                payload = json.loads(render.call_args.kwargs["input"])
                self.assertEqual(payload["expected"], [["criterion", "a"], ["criterion", "b"]])
                self.assertEqual(payload["scope_states"], {"micro": "failed"})
                self.assertEqual(payload["lanes"][0]["summary-criterion.json"], summary)
            self.assertIn(reasons[-1], output.read_text())
            self.assertIn("42.00s", output.read_text())
            self.assertEqual((output.parent / "benchmark-details/2-criterion.md").read_text(), markdown)
            prepared = json.loads(state.read_text())
        body = prepared["comment"]
        self.assertEqual(body, report.MARKER + "\ncompact verdict")
        with patch.object(report, "latest_run", return_value=run), patch.object(report, "pages", return_value=[]), \
             patch.object(report, "api", return_value={"number": 25, "state": "open", "head": {"sha": "abc"}}) as api:
            report.publish("repo", prepared, "https://example.test/artifact")
            api.assert_called_with("repo/issues/25/comments", method="POST",
                                   body={"body": body + " · [Complete evidence](https://example.test/artifact)\n"})
        with patch.object(report, "latest_run", return_value={**run, "run_attempt": 2}), \
             patch.object(report, "api", return_value={"state": "open"}) as api:
            report.publish("repo", prepared, "https://example.test/older-artifact")
            api.assert_called_once_with("repo/pulls/25")
