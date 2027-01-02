"""Regression tests for optional per-session retention diagnostics."""

import json
from pathlib import Path
import tempfile
import unittest
from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from integration.task_retention import collect_application_logs
from support import task_retention_timing as timing


def line(at_us, hold_us, owner="sweep", **values):
    phases = dict.fromkeys(timing.PHASES, 0)
    phases.update(values)
    return json.dumps({"checkpoint_timing": {
        "at_us": at_us, "owner": owner, "outcome": "acquired", "wait_us": 3,
        "hold_us": hold_us, "encode_us": 1, "fsync_file_us": 1, "fsync_directory_us": 1,
        "phases": phases, "extra": "fixture-secret",
    }})


class TaskRetentionTimingTests(unittest.TestCase):
    @staticmethod
    def deployment(failure):
        def docker(command, *args, check):
            role = args[-1].removeprefix("fixture-secret-")
            if (role, command) == failure:
                return SimpleNamespace(returncode=1, stdout="", stderr="private-engine-error")
            record = line(2, 1) if role == "worker-1" and command == "logs" else ""
            return SimpleNamespace(returncode=0, stdout="", stderr=record)

        return SimpleNamespace(checkpoint_timing=True, name="fixture-secret", timing_clients={}, docker=docker,
                               application_containers=["fixture-secret-api-0", "fixture-secret-worker-0",
                                                       "fixture-secret-worker-1"])

    def test_incomplete_replica_logs_reject_report_but_preserve_other_logs(self):
        for role, command in [("api-0", "logs"), ("worker-0", "logs"), ("worker-0", "stop")]:
            with self.subTest(role=role, command=command), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                with self.assertRaises(RuntimeError) as error:
                    collect_application_logs(self.deployment((role, command)), root, completed=True)
                self.assertEqual(str(error.exception), f"Incomplete checkpoint timing logs for {role}")
                self.assertTrue((root / "timing-incomplete").exists())
                self.assertFalse((root / "checkpoint-timing.json").exists())
                self.assertIn("checkpoint_timing", (root / "application-2.log").read_text())

    def test_failed_logs_do_not_replace_a_workload_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(RuntimeError, "admission failed"):
                try:
                    raise RuntimeError("admission failed")
                finally:
                    collect_application_logs(self.deployment(("api-0", "logs")), root, completed=False)
            self.assertTrue((root / "timing-incomplete").exists())

    def test_successful_log_fetch_allows_idle_replicas(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            collect_application_logs(self.deployment(None), root, completed=True)
            report = json.loads((root / "checkpoint-timing.json").read_text())
            self.assertEqual([event["role"] for event in report["events"]], ["worker-1"])
            self.assertFalse((root / "timing-incomplete").exists())

    def test_disabled_sampling_never_contacts_postgres_or_creates_a_report(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(timing.subprocess, "Popen") as start:
            root = Path(directory)
            with timing.postgres_samples(SimpleNamespace(checkpoint_timing=False), root):
                start.assert_not_called()
            self.assertEqual(list(root.iterdir()), [])

    def test_sampling_uses_one_disposable_connection_on_the_observer_mask(self):
        deployment = SimpleNamespace(checkpoint_timing=True, name="fixture", affinity=True,
                                     cpu_plan={"administrator": "8,9"})
        sent = Event()
        client = MagicMock(returncode=0)
        client.__enter__.return_value = client
        client.stdin.flush.side_effect = sent.set
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(timing.subprocess, "Popen", return_value=client) as start:
            root = Path(directory)
            with timing.postgres_samples(deployment, root):
                self.assertTrue(sent.wait(5))
                start.call_args.kwargs["stdout"].write("{}\n")
            self.assertEqual(start.call_count, 1)
            command = start.call_args.args[0]
            self.assertEqual(command[:7], ["docker", "exec", "-i", "fixture-db", "taskset", "-c", "8,9"])
            self.assertEqual(command[-4:], ["-U", "corpus", "-d", "source"])
            client.communicate.assert_called_once_with(timeout=5)

    def test_empty_or_failed_postgres_observer_cannot_produce_successful_evidence(self):
        for code, output in [(1, "{}\n"), (0, "")]:
            with self.subTest(code=code), tempfile.TemporaryDirectory() as directory, \
                    patch.object(timing.subprocess, "Popen") as start:
                start.return_value.__enter__.return_value.returncode = code
                with self.assertRaisesRegex(RuntimeError, "sampler failed"):
                    with timing.postgres_samples(SimpleNamespace(checkpoint_timing=True, name="fixture",
                                                                 affinity=False), Path(directory)):
                        start.call_args.kwargs["stdout"].write(output)

    def test_only_known_numeric_phases_and_roles_can_reach_a_report(self):
        raw = line(10, 50, "admission", publications=1, tickets=3, activated=2, unknown="fixture-secret")
        event, = timing.timing_events([raw], "api-1")
        self.assertNotIn("fixture-secret", json.dumps(event))
        row, = timing.summarize([event], 10, 11)
        self.assertEqual([row["totals"][key] for key in ("publications", "tickets", "activated")], [1, 3, 2])
        for role, raw in [("fixture-secret", line(1, 1)), ("admin", line(1, 1, "fixture-secret")),
                          ("worker-1", line(1, 1, activated=True)), ("worker-0", line(1, 1, tickets=-1)),
                          ("api-0", line(1, 1, "admission", tickets=33)),
                          ("api-0", line(1, 1, "admission", tickets=2, activated=3))]:
            with self.subTest(role=role, line=raw), self.assertRaises(ValueError) as error:
                list(timing.timing_events([raw], role))
            self.assertNotIn("fixture-secret", str(error.exception))

    def test_only_the_native_admin_can_supply_status_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "application-0.log").write_text(line(2, 1, owner="status"))
            (root / "cleanup.json").write_text(json.dumps({"steady_started_ms": 0, "steady_until_ms": 1000}))
            with self.assertRaisesRegex(RuntimeError, "status timing"):
                timing.write_timing_report(root, ["api-0"])

    def test_timeout_has_wait_but_no_ownership_or_payload(self):
        raw = json.dumps({"checkpoint_timing": {
            "at_us": 10, "owner": "admission", "outcome": "timeout", "wait_us": 7, "secret": "fixture-secret"}})
        event, = timing.timing_events([raw], "api-1")
        self.assertEqual(event, {"at_us": 10, "owner": "admission", "outcome": "timeout",
                                 "wait_us": 7, "role": "api-1"})

    def test_one_timeout_can_overlap_both_api_and_worker_holds(self):
        timeout = {"at_us": 100, "wait_us": 50, "outcome": "timeout", "owner": "admission"}
        events = [*timing.timing_events([line(10, 40), line(50, 20)], "worker-0"),
                  *timing.timing_events([line(80, 70, "admission")], "api-0"), timeout]
        timing.correlate_timeouts(events)
        self.assertEqual([(item["role"], item["overlap_us"]) for item in timeout["overlaps"]],
                         [("api-0", 20), ("worker-0", 20)])

    def test_separate_timeout_and_acquisition_distributions_with_half_open_bounds(self):
        events = list(timing.timing_events([line(i, i + 1) for i in range(102)], "worker-1"))
        events.append({"at_us": 15, "wait_us": 44, "role": "worker-1", "owner": "sweep", "outcome": "busy"})
        acquired, busy = timing.summarize(events, 1, 101)
        self.assertEqual(acquired["hold_us"], {"p50": 51, "p95": 96, "p99": 100})
        self.assertEqual(acquired["totals"]["hold_us"], sum(range(2, 102)))
        self.assertEqual(busy["wait_us"]["p95"], 44)
        self.assertNotIn("hold_us", busy)

    def test_extracts_only_numeric_timings_and_fixed_categories_from_private_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "application-0.log").write_text("fixture-secret\n" + line(100_001_000, 12))
            (root / "cleanup-processes").mkdir()
            (root / "cleanup-processes/pass-1.json").write_text(json.dumps({
                "result": {"Ok": {"stderr": line(140_001_000, 22, "status"), "stdout": "fixture-secret"}}}))
            (root / "cleanup.json").write_text(json.dumps({"steady_started_ms": 1, "steady_until_ms": 360001}))
            timing.write_timing_report(root, ["worker-0"])
            data = (root / "checkpoint-timing.json").read_text()
            self.assertNotIn("fixture-secret", data)
            report = json.loads(data)
            self.assertEqual([row["role"] for row in report["events"]], ["worker-0", "admin"])
            self.assertEqual([row["role"] for row in report["last_240_seconds"]], ["admin"])

    def test_stale_admin_cannot_silently_drop_status_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "application-0.log").write_text(line(2, 1))
            (root / "cleanup.json").write_text(json.dumps({"steady_started_ms": 0, "steady_until_ms": 1000}))
            with self.assertRaisesRegex(RuntimeError, "status timing"):
                timing.write_timing_report(root, ["worker-0"])
            self.assertTrue((root / "checkpoint-timing.json").exists())

    def test_malformed_duration_is_rejected(self):
        with self.assertRaises(ValueError):
            list(timing.timing_events([line(1, "fixture-secret")], "api-1"))
