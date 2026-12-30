"""Replay session intervals with scripted process counters and scrape clocks."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
from io import BytesIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import call, patch

from integration.corpus import read_json, write_json
from support import admission_sessions as sessions


BASE = 1_800_000_000_000
ORIGINS = {role: f"http://127.0.0.1:{18080 + i}" for i, role in enumerate(sessions.ROLES)}


def response(count):
    lines = ["hubuum_process_start_time_seconds 150", "hubuum_control_checkpoint_admission_timeouts_total 0",
             'unknown_metric{identity="private-value"} 9']
    if count:
        prefix = "hubuum_control_checkpoint_operation_duration_seconds_"
        for op in ("session_read", "session_hold", "admission_open", "admission_session", "encode_sign", "gc"):
            labels = f'{{operation="{op}",outcome="success"}}'
            lines.extend((f"{prefix}count{labels} {count}", f"{prefix}sum{labels} {count / 10}"))
    result = BytesIO("\n".join(lines).encode())
    result.status = 200
    return result


class AdmissionSessionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / sessions.FILE
        self.cleanup = {"steady_started_ms": BASE}

    def sample(self, counts=(0, 0, 1, 3, 4, 8, 9)):
        # Brackets are ten milliseconds wide and end on the exact cutoff
        # for two scrapes. The first and last straddle or follow the window.
        offsets = (119_995, 120_010, 180_000, 239_990, 250_000, 359_990, 360_010)
        ticks = [(BASE + offset + tick) * 1_000_000 for offset in offsets for _ in ORIGINS for tick in (0, 9)]
        responses = [response(n * role) for n in counts for role in range(1, 5)]
        sampler = sessions.SessionSampler(ORIGINS, self.root)
        with patch.object(sessions, "MAX_ROUNDS", len(counts)), patch.object(sessions, "time") as clock, \
                patch.object(sessions, "HTTPConnection") as connect, patch.object(sampler.stop, "wait", return_value=False):
            clock.time_ns.side_effect = ticks
            connect.return_value.getresponse.side_effect = responses
            with sampler:
                sampler.thread.join(timeout=2)
            self.assertEqual(connect.return_value.request.call_args_list, [call("GET", "/metrics")] * len(responses))

    def test_only_intervals_bounded_by_two_complete_scrapes_are_included(self):
        self.sample()
        windows = sessions.admission_sessions(self.root, self.cleanup)["windows"]
        first = windows["120-240"]["roles"]["api-0"]
        self.assertEqual((first["complete_intervals"], first["start_ms"], first["end_ms"]), (2, 120_010, 240_000))
        self.assertEqual((first["min_coverage_ms"], first["max_coverage_ms"]), (119_970, 119_990))
        self.assertEqual(first["operations"]["session_hold"]["success"], {"calls": 3, "seconds": 0.3})
        full = windows["120-360"]["roles"]
        self.assertEqual([full[k]["operations"]["session_read"]["success"]["calls"] for k in ORIGINS],
                         [8, 16, 24, 32])
        for op in ("gc", "encode_sign", "admission_open"):
            self.assertEqual(first["operations"][op]["success"]["calls"], 3)

    def sweep_event(self, offset, hold_us=1_000_000):
        completed = datetime.fromtimestamp(BASE // 1000, UTC) + timedelta(milliseconds=offset)
        return dict(time=completed.isoformat(), message="Task retention sweep completed",
                    hold_us=hold_us, open_us=2, select_us=3, initial_us=4, activate_us=5,
                    prepare_us=6, protect_us=7, purge_us=8, complete_us=hold_us - 35,
                    admissions=0, expirations=120, manifests=2, removed=1, rows=90, bytes=1024,
                    ignored="private-task")

    def worker_log(self, index, *events):
        (self.root / f"application-{index}.log").write_text(
            "entrypoint\n" + "\n".join(json.dumps(event) for event in events), encoding="utf-8")

    def test_sweeps_use_completion_time_and_strict_one_second_threshold(self):
        self.sample()
        self.worker_log(2, self.sweep_event(119_999), self.sweep_event(120_000, 1_000_001),
                        self.sweep_event(360_000))
        self.worker_log(3, self.sweep_event(239_999), self.sweep_event(240_000, 500_000))
        windows = sessions.admission_sessions(self.root, self.cleanup)["windows"]
        first = windows["120-240"]["worker_sweeps"]
        self.assertEqual(first["by_worker"], {"worker-0": 1, "worker-1": 1})
        self.assertEqual(first["hold_us"], 2_000_001)
        self.assertEqual(first["phase_totals"]["purge_us"], 16)
        self.assertEqual(first["over_one_second"], 1)
        self.assertEqual(first["over_one_second_phase_totals"]["purge_us"], 8)
        self.assertEqual(first["work"]["expirations"], 240)
        self.assertEqual(windows["120-360"]["worker_sweeps"]["completed"], 3)
        self.assertNotIn("private-task", str(windows))

    def test_sweep_groups_use_pending_work_even_when_nothing_was_removed(self):
        self.sample()
        self.worker_log(2, dict(self.sweep_event(130_000), manifests=0, removed=0),
                        dict(self.sweep_event(240_000), manifests=5))
        self.worker_log(3, dict(self.sweep_event(140_000, 1_200_000), manifests=5, removed=0),
                        dict(self.sweep_event(160_000, 800_000), manifests=5, removed=3))
        windows = sessions.admission_sessions(self.root, self.cleanup)["windows"]
        groups = windows["120-240"]["worker_sweeps"]["by_pending_manifests"]
        self.assertEqual(set(groups), {"0", "5"})
        self.assertEqual(groups["0"]["over_one_second"], 0)
        self.assertEqual(groups["5"]["completed"], 2)
        self.assertEqual(groups["5"]["over_one_second"], 1)
        self.assertEqual(groups["5"]["work"]["removed"], 3)
        self.assertEqual(groups["5"]["hold_us"], 2_000_000)
        self.assertEqual(groups["5"]["phase_totals"]["prepare_us"], 12)
        self.assertEqual(windows["120-360"]["worker_sweeps"]["by_pending_manifests"]["5"]["completed"], 3)

    def test_only_one_worker_reporting_sweeps_is_incomplete(self):
        self.sample()
        self.worker_log(2, self.sweep_event(130_000))
        with self.assertRaisesRegex(ValueError, "Incomplete worker"):
            sessions.admission_sessions(self.root, self.cleanup)

    def test_invalid_sweep_cannot_enter_a_report(self):
        self.sample()
        self.worker_log(2, self.sweep_event(130_000))
        for change in ({"hold_us": 0}, {"open_us": None}, {"admissions": True}, {"bytes": -1},
                       {"removed": 3}, {"time": "2026-12-30T12:00:00"}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "worker sweep"):
                self.worker_log(3, {**self.sweep_event(245_000), **change})
                sessions.admission_sessions(self.root, self.cleanup)

    def test_private_labels_and_origins_are_not_recorded(self):
        self.sample()
        evidence = self.path.read_text(encoding="utf-8")
        self.assertNotIn("private-value", evidence)
        self.assertNotIn("127.0.0.1", evidence)

    def test_counter_reset_aborts_and_persists_a_failed_sample(self):
        with self.assertRaisesRegex(RuntimeError, "reset"):
            self.sample((5, 4))
        with self.assertRaisesRegex(ValueError, "Invalid session"):
            sessions.admission_sessions(self.root, self.cleanup)

    def test_replay_detects_restarts_even_outside_the_selected_window(self):
        self.sample()
        evidence = read_json(self.path)
        evidence["roles"]["worker-1"][-1][evidence["columns"].index("started")] = 190
        write_json(self.path, evidence)
        with self.assertRaisesRegex(ValueError, "restarted"):
            sessions.admission_sessions(self.root, self.cleanup)

    def test_replay_rejects_a_missing_histogram_column_even_from_first_use(self):
        self.sample()
        original = read_json(self.path)
        for field in ("calls", "seconds"):
            with self.subTest(field=field):
                evidence = deepcopy(original)
                index = evidence["columns"].index("session_hold.success." + field)
                for row in evidence["roles"]["worker-0"]:
                    row[index] = None
                write_json(self.path, evidence)
                with self.assertRaisesRegex(ValueError, "Incomplete admission histogram"):
                    sessions.admission_sessions(self.root, self.cleanup)

    def test_scrape_errors_are_visible_without_response_or_origin_data(self):
        with patch.object(sessions, "_fetch", side_effect=OSError("private-value")):
            with self.assertRaisesRegex(RuntimeError, "api-0"):
                with sessions.SessionSampler(ORIGINS, self.root):
                    pass
        self.assertNotIn("private-value", self.path.read_text(encoding="utf-8"))

    def test_role_names_and_origins_are_bounded(self):
        for change in ({"other": "http://127.0.0.1"}, {"api-1": ORIGINS["api-0"]},
                       {"api-1": "http://user@127.0.0.1:18081"}, {"worker-0": "http://127.0.0.1/path"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                sessions.SessionSampler({**ORIGINS, **change}, self.root)

    def test_unsampled_runs_stay_available(self):
        self.assertIsNone(sessions.admission_sessions(self.root, self.cleanup))
