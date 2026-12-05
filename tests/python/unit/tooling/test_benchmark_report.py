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

    def test_no_selection_has_only_the_verdict_and_timing_links(self):
        jobs = [{**self.job("Resolve benchmark scopes", end="2026-10-01T00:00:09Z"),
                 "html_url": "https://example.test/job"}]
        body = report.compact_comment({**self.run, "conclusion": "success"}, jobs,
                                      [("selection.json", {**self.selection, "scopes": []})], [], [])
        self.assertEqual(body.splitlines(), [
            report.MARKER, "## Performance · No benchmarks selected", "",
            "[Workflow runner time **9 s**](https://example.test/run) · "
            "[Slowest job **9 s** (Resolve benchmark scopes)](https://example.test/job)",
        ])

    def test_selection_and_results_are_independent(self):
        plan = ("selection.json", {**self.selection, "scopes": ["micro"]})
        targets = ("target-selection.json", {"include": [{"name": "micro", "selected_targets": [
            "criterion:Cargo.toml:a", "criterion:crates/b/Cargo.toml:b"]}]})
        one_result = ("result.json", {"backend": "criterion", "benchmark_name": "a", "feature_name": "default", "delta_pct": 1})
        for evidence, heading in [
            ([], "Results incomplete"), ([plan], "Results incomplete"),
            ([plan, targets], "Results incomplete"), ([plan, targets, one_result], "Results incomplete"),
            ([plan, ("target-selection.json", {"include": []})], "No benchmarks selected"),
        ]:
            with self.subTest(evidence=evidence):
                body = report.compact_comment(self.run, [], evidence, [], [])
                self.assertIn(f"## Performance · {heading}\n", body)
                if one_result in evidence:
                    self.assertIn("Missing measurements · crates/b/b", body)

    def test_runtime_only_failure_stays_visible(self):
        evidence = [("selection.json", {**self.selection, "scopes": ["runtime"]})]
        body = report.compact_comment(self.run, [self.job("Runtime behavior validation", "failure")], evidence, [], [])
        self.assertIn("## Performance · No benchmarks selected", body)
        self.assertIn("runtime failed", body)

    def test_clean_run_keeps_its_verdict_and_largest_movements_above_details(self):
        feature = "default [standard]"
        statuses = {("criterion", "templates", feature): "🟡 slight regression",
                    ("criterion", "hash", feature): "🟢 improved"}
        lane = report.BackendReport("criterion", {"improved": 1, "regressions": 0, "accepted_regressions": 0},
                                    50, statuses)
        targets = {"name": "micro", "selected_targets": ["criterion:Cargo.toml:templates", "criterion:Cargo.toml:hash"]}
        evidence = [("selection.json", {**self.selection, "scopes": ["micro"], "reasons": ["affected input"] * 210}),
                    ("target-selection.json", {"include": [targets]})]
        for bench, delta in [("templates", 5.19), ("hash", -3.33)]:
            evidence.append(("result.json", {"backend": "criterion", "benchmark_name": bench, "feature_name": feature,
                                              "delta_pct": delta}))
        body = report.compact_comment({**self.run, "conclusion": "success"}, [self.job("Benchmarks (micro)")],
                                      evidence, [lane], [])
        self.assertEqual(body.split("<details>")[0], f"""{report.MARKER}
## Performance · 0 regressions above threshold

2 benchmarks measured · 1 improved · 1/1 scopes passed · `abc`

| Backend | Measured | Improved | Unaccepted | Accepted | Threshold |
| --- | ---: | ---: | ---: | ---: | ---: |
| Criterion | 2 | 1 | 0 | 0 | 50% |

Largest slowdown templates **+5.19%** · Largest improvement hash **-3.33%**

""")

    def test_report_uses_lane_verdicts_and_preserves_the_full_evidence(self):
        run = {**self.run, "id": 8, "event": "pull_request", "path": ".github/workflows/benchmarks.yml",
               "status": "completed", "pull_requests": [{"number": 25}]}
        scope = self.job("Benchmarks (micro) / benchmark", "failure")
        reasons = [f"affected input: {n}" for n in range(205)]
        plan = {**self.selection, "scopes": ["micro"], "reasons": reasons}
        targets = {"include": [{"name": "micro", "selected_targets": ["criterion:Cargo.toml:a", "criterion:Cargo.toml:b"]}]}
        summary = {"count": 2, "latest": {"commit": "abc", "summary": {"improved": 0, "regressions": 2, "accepted_regressions": 1}}}
        markdown = """## Criterion Benchmark Report

Regression threshold: **3.00%**

<details><summary><strong>default</strong></summary>

| Benchmark | Base | Head | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| a | 100 | 105 | +5.00% | 🔴 regression |
| b | 100 | 106 | +6.00% | 🟠 accepted regression |

Metric-level breakdowns:

| Metric | Base | Head | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| a | 1 | 1 | +0.00% | ⚪ neutral |
"""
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
                 patch.object(report, "pages", return_value=artifacts):
                report.prepare("repo", 8, output, state)
            self.assertIn(reasons[-1], output.read_text())
            self.assertIn("42.00s", output.read_text())
            self.assertEqual((output.parent / "benchmark-details/2-criterion.md").read_text(), markdown)
            prepared = json.loads(state.read_text())
        body = prepared["comment"]
        self.assertIn("## Performance · 1 unaccepted regression", body)
        self.assertIn("Unaccepted regressions · a (+5.00%)", body)
        self.assertIn("Accepted regressions · b (+6.00%)", body)
        self.assertIn("| Criterion | 2 | 0 | 1 | 1 | 3% |", body)
        self.assertIn("<details><summary>Benchmark comparisons</summary>", body)
        self.assertNotIn("affected input", body)
        self.assertNotIn("base compiler", body)
        with patch.object(report, "latest_run", return_value=run), patch.object(report, "pages", return_value=[]), \
             patch.object(report, "api", return_value={"number": 25, "state": "open", "head": {"sha": "abc"}}) as api:
            report.publish("repo", prepared, "https://example.test/artifact")
            api.assert_called_with("repo/issues/25/comments", method="POST",
                                   body={"body": body + " · [Complete evidence](https://example.test/artifact)\n"})
        with patch.object(report, "latest_run", return_value={**run, "run_attempt": 2}), \
             patch.object(report, "api", return_value={"state": "open"}) as api:
            report.publish("repo", prepared, "https://example.test/older-artifact")
            api.assert_called_once_with("repo/pulls/25")
