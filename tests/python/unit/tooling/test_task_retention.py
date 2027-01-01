"""Resource evidence remains meaningful when a real fixture run fails."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
import json
import copy
import io
import subprocess
import tempfile
import unittest

from integration import task_retention as RETENTION


class TaskRetentionMeasurementTests(unittest.TestCase):
    @staticmethod
    def api_policy():
        return {"revision": 7, "policy": {"deployment": 16, "principal": 2,
                "duration": 15000, "input_bytes": 16777216, "output_bytes": 16777216}}

    def test_api_fixture_policy_preserves_limits_and_verifies_cas_readback(self):
        before = self.api_policy()
        committed = copy.deepcopy(before)
        committed["revision"] += 1
        committed["policy"].update(deployment=32, principal=32)
        api = MagicMock(token="sensitive-bearer")
        api.get.side_effect = [before, committed]
        api.request.return_value = (committed, {})
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "api-request-policy.json"
            RETENTION.configure_api_request_policy(api, 32, output)
            report = json.loads(output.read_text())
            self.assertEqual(report, {"format_version": 1, "declared_concurrency": 32,
                                     "before": before, "committed": committed,
                                     "readback": committed, "verified": True})
            self.assertNotIn("sensitive-bearer", output.read_text())
        endpoint = "/api/v1/admin/api-request-capacity"
        api.request.assert_called_once_with("PUT", endpoint, {
            "expected_revision": 7, "policy": committed["policy"],
        })
        self.assertEqual([call.args for call in api.get.call_args_list], [(endpoint,), (endpoint,)])
        self.assertEqual(before, self.api_policy())

    def test_api_fixture_policy_rejects_invalid_concurrency_before_any_request(self):
        for value in (0, 129, True, "32", None):
            with self.subTest(value=value):
                api = MagicMock()
                with self.assertRaises(ValueError):
                    RETENTION.configure_api_request_policy(api, value, Path("unused"))
                api.get.assert_not_called()
                api.request.assert_not_called()

    def test_api_fixture_policy_cas_refusal_is_not_retried(self):
        api = MagicMock()
        api.get.return_value = self.api_policy()
        api.request.side_effect = RuntimeError("CAS refusal")
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "policy.json"
            with self.assertRaisesRegex(RuntimeError, "CAS refusal"):
                RETENTION.configure_api_request_policy(api, 32, output)
            self.assertFalse(output.exists())
        api.get.assert_called_once()
        api.request.assert_called_once()

    def test_api_fixture_policy_mismatch_fails_closed(self):
        for mismatch in ("response_revision", "response_policy", "readback"):
            with self.subTest(mismatch=mismatch), tempfile.TemporaryDirectory() as temporary:
                before = self.api_policy()
                committed = copy.deepcopy(before)
                committed["revision"] += 1
                committed["policy"].update(deployment=32, principal=32)
                readback = copy.deepcopy(committed)
                if mismatch == "response_revision":
                    committed["revision"] += 1
                elif mismatch == "response_policy":
                    committed["policy"]["duration"] += 1
                else:
                    readback["policy"]["principal"] -= 1
                api = MagicMock()
                api.get.side_effect = [before, readback]
                api.request.return_value = (committed, {})
                output = Path(temporary) / "policy.json"
                with self.assertRaises(RuntimeError):
                    RETENTION.configure_api_request_policy(api, 32, output)
                self.assertFalse(output.exists())
                api.request.assert_called_once()

    def test_repeat_measurements_preserve_every_failure_and_attempt_all_runs(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(RETENTION, "measured_run") as measured:
            root = Path(temporary) / "reports"
            measured.side_effect = [RuntimeError("first"), None, RuntimeError("third")]
            with self.assertRaises(ExceptionGroup) as errors:
                RETENTION.main(["--image", "fixture", "--scale-binary", __file__, "--admin-binary", __file__,
                                "--output-directory", str(root), "--runs", "3"])
            self.assertEqual([str(error) for error in errors.exception.exceptions], ["first", "third"])
            self.assertEqual([call.args[1:] for call in measured.call_args_list],
                             [(root / f"run-{i}", i) for i in (1, 2, 3)])

    def test_invalid_refill_bounds_fail_before_provisioning(self):
        for batch in ("0", "1001"):
            with self.subTest(batch=batch), patch.object(RETENTION, "measured_run") as measured, \
                    patch("sys.stderr", new_callable=io.StringIO), self.assertRaises(SystemExit):
                RETENTION.main(["--image", "fixture", "--scale-binary", "missing",
                                "--admin-binary", "missing", "--output-directory", "unused",
                                "--refill-max-batch", batch])
            measured.assert_not_called()

    def test_snapshot_mode_does_not_require_or_resolve_a_host_admin(self):
        for options in ([], ["--admin-binary", "absent"]):
            with self.subTest(options=options), tempfile.TemporaryDirectory() as temporary, \
                    patch.object(RETENTION, "measured_run") as measured:
                RETENTION.main(["--image", "fixture", "--scale-binary", __file__,
                                "--output-directory", str(Path(temporary) / "reports"),
                                "--profile", "shared", "--container-snapshots", *options])
                measured.assert_called_once()

    def test_shared_snapshots_accept_a_bounded_process_count(self):
        for count in (None, 1, 2, 4, 8):
            options = ["--worker-processes", str(count)] if count else []
            with self.subTest(count=count), tempfile.TemporaryDirectory() as temporary, \
                    patch.object(RETENTION, "measured_run") as measured:
                RETENTION.main(["--image", "fixture", "--scale-binary", __file__,
                                "--output-directory", str(Path(temporary) / "reports"),
                                "--profile", "shared", "--container-snapshots", *options])
                self.assertEqual(measured.call_args.args[0].worker_processes, count or 2)

    def test_worker_scaling_cannot_change_qualification_or_admission_only_runs(self):
        for count, extra in (("4", []), ("8", ["--container-snapshots", "--admission-only"]),
                             ("3", ["--container-snapshots"])):
            with self.subTest(count=count), patch("sys.stderr", new_callable=io.StringIO) as error, \
                    self.assertRaises(SystemExit):
                RETENTION.main(["--image", "fixture", "--scale-binary", __file__, "--admin-binary", __file__,
                                "--output-directory", "unused", "--profile", "shared",
                                "--worker-processes", count, *extra])
            self.assertIn("--worker-processes", error.getvalue())

    def test_host_trace_still_requires_a_host_admin(self):
        with patch("sys.stderr", new_callable=io.StringIO) as error, self.assertRaises(SystemExit):
            RETENTION.main(["--image", "fixture", "--scale-binary", __file__,
                            "--output-directory", "unused", "--profile", "shared"])
        self.assertIn("--admin-binary is required", error.getvalue())

    def test_session_scrapes_require_a_shared_snapshot_with_workers(self):
        for extra in ([], ["--container-snapshots", "--admission-only"]):
            with self.subTest(extra=extra), patch("sys.stderr", new_callable=io.StringIO) as error, \
                    self.assertRaises(SystemExit):
                RETENTION.main(["--image", "fixture", "--scale-binary", __file__, "--admin-binary", __file__,
                                "--output-directory", "unused", "--profile", "shared",
                                "--sample-checkpoint-sessions", *extra])
            self.assertIn("checkpoint session sampling requires", error.getvalue())

    def test_retention_lock_probe_requires_a_shared_diagnostic_with_workers_and_waves(self):
        for extra in (["--steady-seconds", "360"], ["--container-snapshots"],
                      ["--container-snapshots", "--steady-seconds", "360", "--admission-only"]):
            with self.subTest(extra=extra), patch("sys.stderr", new_callable=io.StringIO) as error, \
                    self.assertRaises(SystemExit):
                RETENTION.main(["--image", "fixture", "--scale-binary", __file__, "--admin-binary", __file__,
                                "--output-directory", "unused", "--profile", "shared",
                                "--trace-retention-locks", *extra])
            self.assertIn("retention lock tracing requires", error.getvalue())

    def test_direct_endpoint_uses_only_the_managed_network(self):
        deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
        deployment.name = "owned-fixture"
        deployment.direct_container_network = True
        deployment.docker = MagicMock(return_value=SimpleNamespace(stdout=json.dumps({
            "unrelated": {"IPAddress": "10.1.0.1"}, "owned-fixture": {"IPAddress": "10.2.0.2"},
        })))
        self.assertEqual(deployment.host_endpoint("owned-fixture-db", 5432), "10.2.0.2:5432")

    def test_direct_endpoint_rejects_missing_or_unusable_managed_addresses(self):
        deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
        deployment.name = "owned-fixture"
        deployment.direct_container_network = True
        for networks in ({"other": {"IPAddress": "10.2.0.2"}}, *(
                {"owned-fixture": {"IPAddress": address}}
                for address in ("", "0.0.0.0", "127.0.0.1", "224.0.0.1"))):
            with self.subTest(networks=networks), self.assertRaises(ValueError):
                deployment.docker = MagicMock(return_value=SimpleNamespace(stdout=json.dumps(networks)))
                deployment.host_endpoint("owned-fixture-db", 5432)

    def test_default_endpoint_keeps_the_published_port(self):
        deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
        deployment.direct_container_network = False
        deployment.docker = MagicMock(return_value=SimpleNamespace(stdout="127.0.0.1:32999\n"))
        self.assertEqual(deployment.host_endpoint("owned-fixture-db", 5432), "127.0.0.1:32999")
        deployment.docker.assert_called_once_with("port", "owned-fixture-db", "5432/tcp")

    def test_direct_effect_fixture_uses_the_managed_network_gateway(self):
        deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
        deployment.name = "owned-fixture"
        deployment.docker = MagicMock(return_value=SimpleNamespace(stdout=json.dumps({
            "unrelated": {"Gateway": "10.1.0.1"},
            "owned-fixture": {"IPAddress": "10.2.0.2", "Gateway": "10.2.0.1"},
        })))
        self.assertEqual(deployment.network_address("owned-fixture-db", "Gateway"), "10.2.0.1")

    def test_administrator_retries_only_lock_refusal_and_retains_elapsed_attempts(self):
        busy = RuntimeError('Docker run failed (1): Error: ServiceUnavailable("Control repository is busy; retry without bypassing protection")\n')
        with tempfile.TemporaryDirectory() as temporary:
            deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
            deployment.root = Path(temporary)
            deployment._admin_once = MagicMock(side_effect=[busy, "completed"])
            clock = [0.0]

            def sleep(seconds):
                clock[0] += seconds

            with patch.object(RETENTION.time, "monotonic", side_effect=lambda: clock[0]), \
                    patch.object(RETENTION.time, "sleep", side_effect=sleep):
                result = deployment.admin("source", "--task-retention", "set-policy",
                                          "--control-recovery-key", "fixture-secret")
            self.assertEqual(result, "completed")
            self.assertEqual(deployment._admin_once.call_count, 2)
            self.assertEqual(deployment._admin_once.call_args_list[0], deployment._admin_once.call_args_list[1])
            report_path, = deployment.root.glob("admin-contention-*.json")
            report = json.loads(report_path.read_text())
            self.assertEqual(report, {"attempts": 2, "completed": True, "elapsed_ms": 100,
                                      "retry_budget_seconds": 30, "refusals": [
                                          {"attempt": 1, "elapsed_ms": 0, "outcome": "control_repository_busy"},
                                      ]})
            self.assertNotIn("fixture-secret", report_path.read_text())

    def test_checkpoint_filter_changes_only_the_runtime_log_level(self):
        api = MagicMock()
        level = "warn,hubuum::task_sweep=debug,hubuum::task_admission=debug"
        api.get.side_effect = [{"revision": 7}, {"revision": 8, "effective": {"log_level": level}}]
        api.request.return_value = ({"committed_revision": 8}, {})
        RETENTION.enable_checkpoint_logging(api)
        api.request.assert_called_once_with("PATCH", "/api/v1/admin/runtime-settings/observability", {
            "expected_revision": 7, "changes": {"log_level": level},
        })

    def test_checkpoint_filter_requires_effective_readback(self):
        api = MagicMock()
        api.get.side_effect = [{"revision": 7}, {"revision": 8, "effective": {"log_level": "warn"}}]
        api.request.return_value = ({"committed_revision": 8}, {})
        with self.assertRaisesRegex(ValueError, "Checkpoint filter"):
            RETENTION.enable_checkpoint_logging(api)

    def test_worker_startup_waits_for_a_live_metrics_listener(self):
        with tempfile.TemporaryDirectory() as temporary:
            deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
            deployment.root, deployment.name = Path(temporary), "fixture"
            deployment.startup_poll_seconds = 0.01
            deployment.host_endpoint = MagicMock(return_value="127.0.0.1:12345")
            deployment.docker = MagicMock(return_value=SimpleNamespace(stdout=json.dumps({
                "Status": "running", "Running": True,
            })))
            response = MagicMock()
            response.__enter__.return_value.status = 200
            with patch.object(RETENTION.urllib.request, "urlopen", side_effect=[ConnectionRefusedError(), response]) as request, \
                    patch.object(RETENTION.time, "sleep") as pause:
                deployment.wait_for_startup("fixture-worker-0", "/metrics")
            pause.assert_called_once_with(0.01)
            self.assertEqual(request.call_count, 2)
            request.assert_called_with("http://127.0.0.1:12345/metrics", timeout=1)
            self.assertTrue(json.loads((deployment.root / "startup-worker-0.json").read_text())["completed"])

    def test_startup_rechecks_a_worker_that_loses_its_port_during_exit(self):
        with tempfile.TemporaryDirectory() as temporary:
            deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
            deployment.root, deployment.name = Path(temporary), "fixture"
            deployment.host_endpoint = MagicMock(side_effect=RuntimeError("no public port"))
            running = SimpleNamespace(stdout=json.dumps({"Status": "running", "Running": True}))
            exited = SimpleNamespace(stdout=json.dumps({"Status": "exited", "ExitCode": 1, "StartedAt": "t"}))
            deployment.docker = MagicMock(side_effect=[running, exited, exited, SimpleNamespace(stdout="", stderr="")])
            with patch.object(RETENTION.time, "sleep"), self.assertRaisesRegex(RuntimeError, "exited during startup"):
                deployment.wait_for_startup("fixture-worker-0", "/metrics")
            deployment.docker.assert_called_with("logs", "--since", "t", "fixture-worker-0")

    def test_startup_retries_only_recorded_lock_refusal(self):
        busy = "Recovery startup gate: Control repository is busy; retry without bypassing protection"
        with tempfile.TemporaryDirectory() as temporary:
            deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
            deployment.root, deployment.name = Path(temporary), "fixture"
            deployment.host_endpoint = MagicMock(return_value="127.0.0.1:12345")
            deployment.docker = MagicMock(side_effect=[
                SimpleNamespace(stdout=json.dumps({"Status": "exited", "Running": False,
                                                   "ExitCode": 3, "StartedAt": "attempt-start"})),
                SimpleNamespace(stdout="unrelated fixture-secret\n", stderr=json.dumps({"exit_code": 3, "message": busy})),
                SimpleNamespace(stdout="fixture-worker-0"),
                SimpleNamespace(stdout=json.dumps({"Status": "running", "Running": True})),
            ])
            response = MagicMock()
            response.__enter__.return_value.status = 200
            with patch.object(RETENTION.urllib.request, "urlopen", return_value=response), \
                    patch.object(RETENTION.time, "sleep"):
                deployment.wait_for_startup("fixture-worker-0", "/metrics")
            deployment.docker.assert_any_call("logs", "--since", "attempt-start", "fixture-worker-0")
            deployment.docker.assert_any_call("start", "fixture-worker-0")
            report_path = deployment.root / "startup-worker-0.json"
            report = json.loads(report_path.read_text())
            self.assertTrue(report["completed"])
            self.assertEqual(report["attempts"], 2)
            self.assertEqual([row["outcome"] for row in report["refusals"]], ["control_repository_busy"])
            self.assertNotIn("fixture-secret", report_path.read_text())

    def test_startup_does_not_restart_other_failures(self):
        busy = "Recovery startup gate: Control repository is busy; retry without bypassing protection"
        fatal = json.dumps({"exit_code": 3, "message": "Recovery startup gate: Control key does not match"})
        cases = ((3, fatal), (137, json.dumps({"exit_code": 137, "message": busy})),
                 (3, busy), (3, json.dumps({"exit_code": 3, "message": busy}) + "\n" + fatal))
        for exit_code, diagnostic in cases:
            with self.subTest(exit_code=exit_code, diagnostic=diagnostic), tempfile.TemporaryDirectory() as temporary:
                deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
                deployment.root, deployment.name = Path(temporary), "fixture"
                deployment.docker = MagicMock(side_effect=[
                    SimpleNamespace(stdout=json.dumps({"Status": "exited", "ExitCode": exit_code, "StartedAt": "attempt-start"})),
                    SimpleNamespace(stdout=diagnostic, stderr=""),
                ])
                with self.assertRaisesRegex(RuntimeError, "exited during startup"):
                    deployment.wait_for_startup("fixture-worker-0", "/metrics")
                self.assertEqual(deployment.docker.call_count, 2)
                report = json.loads((deployment.root / "startup-worker-0.json").read_text())
                self.assertFalse(report["completed"])
                self.assertEqual(report["attempts"], 1)

    def test_startup_contention_retry_budget_does_not_reset(self):
        busy = "Recovery startup gate: Control repository is busy; retry without bypassing protection"
        with tempfile.TemporaryDirectory() as temporary:
            deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
            deployment.root, deployment.name = Path(temporary), "fixture"
            clock = [0.0]

            def docker(*args):
                if args[0] == "inspect":
                    return SimpleNamespace(stdout=json.dumps({"Status": "exited", "ExitCode": 3, "StartedAt": "attempt-start"}))
                if args[0] == "logs":
                    clock[0] += 15
                    return SimpleNamespace(stdout=json.dumps({"exit_code": 3, "message": busy}), stderr="")
                return SimpleNamespace(stdout="fixture-worker-0")

            deployment.docker = MagicMock(side_effect=docker)
            with patch.object(RETENTION.time, "monotonic", side_effect=lambda: clock[0]), \
                    patch.object(RETENTION.time, "sleep"), self.assertRaisesRegex(RuntimeError, "contention budget"):
                deployment.wait_for_startup("fixture-worker-0", "/metrics")
            report = json.loads((deployment.root / "startup-worker-0.json").read_text())
            self.assertEqual(report["elapsed_ms"], 30000)
            self.assertEqual(report["attempts"], 2)
            self.assertFalse(report["completed"])

    def test_administrator_does_not_retry_recovery_required(self):
        failure = RuntimeError('Error: ServiceUnavailable("Recover independently acknowledged control before task administration")')
        with tempfile.TemporaryDirectory() as temporary:
            deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
            deployment.root = Path(temporary)
            deployment._admin_once = MagicMock(side_effect=failure)
            with self.assertRaisesRegex(RuntimeError, "Recover independently"):
                deployment.admin("source", "--task-retention", "set-policy")
            self.assertEqual(deployment._admin_once.call_count, 1)
            self.assertEqual(list(deployment.root.glob("admin-contention-*.json")), [])

    def test_administrator_stops_at_contention_retry_budget(self):
        with tempfile.TemporaryDirectory() as temporary:
            deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
            deployment.root = Path(temporary)
            clock = [0.0]

            def refuse(*args, **kwargs):
                clock[0] += 10
                raise RuntimeError('Error: ServiceUnavailable("Control repository is busy; retry without bypassing protection")')

            deployment._admin_once = MagicMock(side_effect=refuse)
            with patch.object(RETENTION.time, "monotonic", side_effect=lambda: clock[0]), \
                    patch.object(RETENTION.time, "sleep"):
                with self.assertRaisesRegex(RuntimeError, "Control repository is busy"):
                    deployment.admin("source", "--task-retention", "set-policy")
            self.assertEqual(deployment._admin_once.call_count, 3)
            report_path, = deployment.root.glob("admin-contention-*.json")
            self.assertEqual(json.loads(report_path.read_text()), {
                "attempts": 3, "completed": False, "elapsed_ms": 30000,
                "retry_budget_seconds": 30,
                "refusals": [
                    {"attempt": attempt, "elapsed_ms": 10000, "outcome": "control_repository_busy"}
                    for attempt in range(1, 4)
                ],
            })

    def test_administrator_preserves_fatal_failure_after_a_retry(self):
        busy = RuntimeError('Docker run failed (1): engine warning\nError: ServiceUnavailable("Control repository is busy; retry without bypassing protection")')
        fatal = RuntimeError('Error: ServiceUnavailable("Configured key does not own protected task authority")')
        with tempfile.TemporaryDirectory() as temporary:
            deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
            deployment.root = Path(temporary)
            deployment._admin_once = MagicMock(side_effect=[busy, fatal])
            with patch.object(RETENTION.time, "sleep"), \
                    self.assertRaisesRegex(RuntimeError, "Configured key"):
                deployment.admin("source", "--task-retention", "set-policy")
            self.assertEqual(deployment._admin_once.call_count, 2)
            report_path, = deployment.root.glob("admin-contention-*.json")
            self.assertFalse(json.loads(report_path.read_text())["completed"])

    def test_failed_captured_administrator_retains_private_redacted_diagnostics(self):
        with tempfile.TemporaryDirectory() as temporary:
            deployment = SimpleNamespace(root=Path(temporary), password="fixture-password",
                                         token_key="fixture-token-key", host_command=lambda command: command,
                                         host_environment=lambda: {})
            failure = subprocess.CalledProcessError(1, ["hubuum-admin"],
                                                   output="stdout fixture-password\n", stderr="stderr fixture-token-key\n")
            with patch.object(RETENTION.subprocess, "run", side_effect=failure), \
                    self.assertRaisesRegex(RuntimeError, "inspect retained artifacts"):
                RETENTION.run_native(deployment, ["hubuum-admin"], timeout=1, capture_output=True)
            files = list(Path(temporary).glob("failed-hubuum-admin-*.log"))
            self.assertEqual(len(files), 1)
            self.assertEqual(files[0].read_text(encoding="utf-8"), "stdout [redacted]\nstderr [redacted]\n")
            self.assertEqual(files[0].stat().st_mode & 0o777, 0o600)

    def test_native_administration_cannot_inherit_another_migration_database(self):
        deployment = RETENTION.RetentionDeployment.__new__(RETENTION.RetentionDeployment)
        deployment.host_url = "postgres://owned-fixture/source"
        deployment.token_key = "fixture-token-key"
        deployment.repository = Path("/tmp/owned-fixture/repository")
        deployment.key = Path("/tmp/owned-fixture/key")
        deployment.affinity = False
        with patch.dict(RETENTION.os.environ, {
                "HUBUUM_DATABASE_URL": "postgres://unrelated/runtime",
                "HUBUUM_MIGRATION_DATABASE_URL": "postgres://unrelated/privileged",
        }):
            environment = deployment.host_environment()
        self.assertEqual(environment["HUBUUM_DATABASE_URL"], deployment.host_url)
        self.assertEqual(environment["HUBUUM_MIGRATION_DATABASE_URL"], deployment.host_url)

    def test_affinity_plan_has_disjoint_process_budgets_and_reuses_local_role_slot(self):
        with patch.object(RETENTION.os, "sched_getaffinity", return_value=set(range(16)), create=True):
            plan = RETENTION.affinity_plan("shared")
        names = ("database", "api-0", "api-1", "worker-0", "worker-1", "administrator")
        masks = [RETENTION.cpu_set(plan[name]) for name in names]
        self.assertEqual([len(mask) for mask in masks], [4, 2, 2, 2, 2, 2])
        self.assertEqual(sum(map(len, masks)), len(set.union(*masks)))
        self.assertEqual(plan["all-2"], plan["api-0"])

    def test_affinity_plan_refuses_insufficient_cpus(self):
        with patch.object(RETENTION.os, "sched_getaffinity", return_value={0, 1}, create=True), \
                self.assertRaisesRegex(ValueError, "Not enough"):
            RETENTION.affinity_plan("local")

    def test_memory_parser_keeps_rss_and_kernel_high_water_separate(self):
        status = "Name:\tworker\nVmRSS:\t64 kB\nThreads:\t32\nVmHWM:\t192 kB\n"
        self.assertEqual(RETENTION.parse_proc_memory(status), {
            "VmRSS": 65536, "VmHWM": 196608,
        })

    def test_memory_parser_rejects_uninterpretable_measurements(self):
        for value in ("VmRSS: 12 MB", "VmRSS: -1 kB", "VmHWM: unknown kB"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                RETENTION.parse_proc_memory(value)

    def test_lock_sample_matches_only_the_granted_publication_lock(self):
        locks = [
            "1: FLOCK ADVISORY WRITE 41 08:02:93 0 EOF",
            "2: FLOCK ADVISORY WRITE 42 08:01:94 0 EOF",
            "3: POSIX ADVISORY WRITE 43 08:01:93 0 EOF",
            "4: FLOCK ADVISORY READ 44 08:01:93 0 EOF",
            "5: -> FLOCK ADVISORY WRITE 45 08:01:93 0 EOF",
            "6: FLOCK  ADVISORY  WRITE 46 08:01:93 0 EOF",
        ]
        self.assertEqual(RETENTION.publication_lock_owner(locks, "08:01:93"), 46)

    def test_lock_samples_keep_only_fixture_roles_and_unix_second_counts(self):
        monitor = RETENTION.Monitor(SimpleNamespace(name="fixture"), Path("repository"))
        monitor.processes = {"fixture-api-0": 41, "fixture-worker-1": 42}
        snapshots = [io.StringIO(f"1: FLOCK ADVISORY WRITE {pid} 00:00:93 0 EOF")
                     for pid in (41, 42, 42, 43, 44)]
        snapshots.extend([io.StringIO(""), PermissionError()])
        with patch.object(Path, "stat", return_value=SimpleNamespace(st_dev=0, st_ino=93)), \
                patch.object(Path, "open", side_effect=snapshots), \
                patch.object(Path, "read_bytes", side_effect=[b"hubuum-admin\n", FileNotFoundError()]), \
                patch.object(RETENTION.time, "time_ns", side_effect=[1_999_000_000] * 3 + [2_000_000_000] * 4):
            for _ in snapshots:
                monitor.sample_publication_lock()
        self.assertEqual(monitor.lock_samples_by_second, {
            1: {"api-0": 1, "worker-1": 2},
            2: {"admin": 1, "other": 1, "not_observed": 1, "unavailable": 1},
        })

    def test_snapshot_diagnostics_cannot_stand_in_for_the_host_trace(self):
        deployment = MagicMock()
        deployment.resources.side_effect = [{"usage_us": 3}, {"usage_us": 7}]
        with RETENTION.ContainerSnapshots(deployment) as monitor:
            monitor.add("worker")
        report = RETENTION.monitor_report(monitor)
        self.assertFalse(report["measurement_valid"])
        self.assertEqual(report["initial_cgroups"]["worker"]["usage_us"], 3)
        self.assertEqual(report["final_cgroups"]["worker"]["usage_us"], 7)
        self.assertNotIn("samples", report)

    def test_eight_workers_leave_database_connections_for_refill_and_status(self):
        for count in (None, 1, 2, 4, 8):
            with self.subTest(count=count), tempfile.TemporaryDirectory() as directory, \
                    patch.object(RETENTION.RetentionDeployment, "docker") as docker:
                docker.return_value.stdout = "{}"
                deployment = RETENTION.ProbedRetentionDeployment("fixture-image", Path(directory), profile="shared",
                                                               worker_processes=count)
                expected = ("-c", "track_commit_timestamp=on")
                if count == 8:
                    expected += ("-c", "max_connections=160")
                self.assertEqual(deployment.postgres_options, expected)

    def test_snapshot_admin_runs_in_a_metered_sibling_and_only_for_status(self):
        with tempfile.TemporaryDirectory(prefix="observer ' ") as temporary, \
                patch.object(RETENTION.RetentionDeployment, "docker") as docker:
            root = Path(temporary).resolve()
            docker.return_value.stdout = "{}"
            deployment = RETENTION.RetentionDeployment("fixture-image", root, profile="shared")
            deployment.database_ip = "10.0.0.3"
            deployment.host_url = "postgres://private-host"
            monitor = MagicMock()
            launcher = deployment.start_snapshot_admin(monitor)
            name = deployment.name + "-observer-admin"
            self.assertEqual(deployment.containers, [name])
            monitor.add.assert_called_once_with(name)
            docker.assert_called_with("run", "--detach", "--name", name, "--network", deployment.name,
                                      "--no-healthcheck", *deployment.environment("source"),
                                      "--entrypoint", "sleep", deployment.image, "infinity")
            for private in (str(root), deployment.password, deployment.token_key, deployment.runtime_key):
                self.assertNotIn(private, launcher.read_text())
            engine = root / "docker"
            engine.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\necho diagnostic >&2\nexit 17\n')
            engine.chmod(0o700)
            env = {**deployment.host_environment(), "PATH": str(root)}
            args = ["--task-retention", "status", "--control-recovery-directory", str(deployment.repository),
                    "--control-recovery-key", str(deployment.key), "--log-level", "error"]
            result = subprocess.run([launcher, *args], env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 17)
            self.assertEqual(result.stderr, "diagnostic\n")
            self.assertEqual(result.stdout.splitlines(), [
                "exec", name, "hubuum-admin", "--task-retention", "status",
                "--control-recovery-directory", "/control", "--control-recovery-key", "/control.key",
                "--log-level", "error",
            ])
            for invalid in (["--task-retention", "run", *args[2:]], [*args, "--extra"], [*args[:5], "other", *args[6:]]):
                with self.subTest(invalid=invalid):
                    result = subprocess.run([launcher, *invalid], env=env, capture_output=True)
                    self.assertEqual((result.returncode, result.stdout, result.stderr), (64, b"", b""))

    def test_container_resources_require_the_declared_ceilings_and_no_oom(self):
        deployment = MagicMock()
        deployment.cpu_limit.return_value = 2
        deployment.memory_limit.return_value = 536870912
        for cpu, memory, kills in (("max", 536870912, 0), ("200000", 1073741824, 0), ("200000", 536870912, 1)):
            deployment.docker.return_value.stdout = (
                f"{cpu} 100000\n{memory}\n256000\nusage_usec 23\noom_kill {kills}\n")
            with self.subTest(cpu=cpu, memory=memory, kills=kills), self.assertRaises(ValueError):
                RETENTION.RetentionDeployment.resources(deployment, "worker")

    def test_exited_container_cannot_be_registered_as_pid_zero(self):
        deployment = MagicMock()
        deployment.docker.return_value.stdout = "0\n"
        with self.assertRaisesRegex(ValueError, "no live process"):
            RETENTION.Monitor(deployment, Path("unused")).add("stopped")

    def test_failed_admission_retains_resources_and_removes_bearer_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "run"
            workload = Path(temporary) / "recipe.json"
            workload.write_text('{"count":1,"concurrency":1}', encoding="utf-8")
            arguments = SimpleNamespace(
                workload=workload, count=None, image="fixture", scale_binary=Path("scale"),
                admin_binary=Path("admin"), timeout=30, admission_only=True,
                profile="diagnostic", steady_seconds=0, refill_max_batch=256, worker_processes=1,
                recovery_probes=False,
                cpu_affinity=False, container_snapshots=False, sample_checkpoint_sessions=False,
                trace_retention_locks=False,
                direct_container_network=False,
                output_probe=False,
                physical_recovery_probes=False,
                safety_probes=False,
            )
            api = MagicMock(base="http://fixture", token="sensitive-bearer")
            api.get.return_value = {"policy": {"revision": 0, "policy": {
                "deployment": {}, "principal": {}, "collection": {}, "kinds": [],
            }}}
            api.request.return_value = ({"updated": True}, {})
            deployment = MagicMock()
            deployment.__enter__.return_value = deployment
            deployment.admin.side_effect = ["", "", "", '{"preview":{"confirmation":"proof"}}', '{}']
            deployment.login.return_value = api
            deployment.start_measured_api.return_value = (api, "fixture-api")
            deployment.repository = root / "repository"
            deployment.host_url = "postgres://fixture"
            deployment.host_environment.return_value = {}
            deployment.host_command.side_effect = lambda command: command
            deployment.cpu_plan = {}
            deployment.engine = {}
            deployment.containers = []
            deployment.application_containers = []
            monitor = MagicMock()
            monitor.__enter__.return_value = monitor
            monitor.peaks = {"fixture": {"sampled_rss_bytes": 4096}}
            monitor.samples = 3
            monitor.repository_peak_bytes = 100
            monitor.repository_peak_files = 2
            monitor.lock_samples_by_second = {1: {"api-0": 3}}
            monitor.errors = []
            monitor.enforcement = {}
            with patch.object(RETENTION, "RetentionDeployment", return_value=deployment), \
                    patch.object(RETENTION, "configure_api_request_policy") as configure_policy, \
                    patch.object(RETENTION, "Monitor", return_value=monitor), \
                    patch.object(RETENTION.subprocess, "run", side_effect=subprocess.CalledProcessError(1, "fixture")):
                with self.assertRaisesRegex(RuntimeError, "failed"):
                    RETENTION.measured_run(arguments, root, 1)
            configure_policy.assert_called_once_with(api, 1, root / "api-request-policy.json")
            report = json.loads((root / "resources.json").read_text(encoding="utf-8"))
            self.assertFalse(report["workload_completed"])
            self.assertFalse(report["p6_acceptance"])
            self.assertEqual(report["refill_max_batch"], 256)
            self.assertEqual(report["samples"], 3)
            self.assertEqual(report["publication_lock_samples_by_unix_second"], {"1": {"api-0": 3}})
            self.assertFalse((root / "tokens.json").exists())
            self.assertNotIn("sensitive-bearer", (root / "resources.json").read_text(encoding="utf-8"))
