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


def origins(workers):
    roles = ["api-0", "api-1", *(f"worker-{i}" for i in range(workers))]
    return {role: f"http://127.0.0.1:{18080 + i}" for i, role in enumerate(roles)}


ORIGINS = origins(2)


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

    def sample(self, counts=(0, 0, 1, 3, 4, 8, 9), *, workers=2):
        endpoints = origins(workers)
        # Brackets are ten milliseconds wide and end on the exact cutoff
        # for two scrapes. The first and last straddle or follow the window.
        offsets = (119_995, 120_010, 180_000, 239_990, 250_000, 359_990, 360_010)
        ticks = [(BASE + offset + tick) * 1_000_000 for offset in offsets for _ in endpoints for tick in (0, 9)]
        responses = [response(n * role) for n in counts for role in range(1, len(endpoints) + 1)]
        sampler = sessions.SessionSampler(endpoints, self.root, workers)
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

    def application_log(self, index, *events):
        (self.root / f"application-{index}.log").write_text(
            "entrypoint\n" + "\n".join(json.dumps(event) for event in events), encoding="utf-8")

    def admission_events(self, offset):
        at = datetime.fromtimestamp(BASE // 1000, UTC) + timedelta(milliseconds=offset)
        common = dict(time=at.isoformat(), ignored="private-identifier")
        return [
            dict(common, message="Task admission session completed", hold_us=28,
                 open_us=1, select_us=2, covered_us=3, capture_us=4, publish_us=5,
                 published_us=6, close_us=7, selected=4, covered=1, published=2),
            dict(common, message="Task admission group completed", source="published",
                 tickets=2, activated=1, already_active=0, details_expired=0, failed=1,
                 setup_us=1, first_us=2, last_us=5, total_us=6, slowest_us=4, ticket_total_us=6),
            dict(common, message="PostgreSQL task activation completed", outcome="activated",
                 slot_us=1, pool_us=0, begin_us=0, lock_us=1, validate_us=0, activate_us=1,
                 events_us=1, finish_us=0, total_us=4),
            dict(common, message="PostgreSQL checkpoint capture completed", bytes=1024,
                 setup_us=0, query_us=2, decode_us=1, finish_us=1, total_us=4),
        ]

    def test_admission_clocks_are_attributed_independently_to_each_wave(self):
        self.sample()
        first = self.admission_events(120_000)
        second = self.admission_events(240_000)
        self.application_log(0, *self.admission_events(119_999), *first, *self.admission_events(360_000))
        self.application_log(1, *second, dict(first[1], source="covered", first_us=5),
                             dict(first[2], outcome="already_active", events_us=0, total_us=3))
        windows = sessions.admission_sessions(self.root, self.cleanup)["windows"]
        wave = windows["120-240"]["api_admissions"]
        self.assertEqual(wave["sessions"]["by_api"], {"api-0": 1, "api-1": 0})
        self.assertEqual(wave["sessions"]["totals"], {"selected": 4, "covered": 1, "published": 2})
        self.assertEqual(wave["activations"]["by_outcome"], {"activated": 1, "already_active": 1})
        self.assertEqual(wave["captures"]["timings"]["query_us"]["total"], 2)
        self.assertEqual(wave["groups"]["timings"]["spread_us"], {"total": 3, "p50": 0, "p95": 3, "max": 3})
        self.assertEqual(wave["groups"]["by_source"]["covered"]["by_tickets"], {"2": 1})
        self.assertEqual(wave["groups"]["by_source"]["published"]["totals"]["failed"], 1)
        later = windows["240-360"]["api_admissions"]
        self.assertEqual(later["sessions"]["by_api"], {"api-0": 0, "api-1": 1})
        self.assertIsNone(later["groups"]["by_source"]["covered"]["timings"]["total_us"]["p95"])
        self.assertEqual(windows["120-360"]["api_admissions"]["captures"]["totals"]["bytes"], 2048)
        self.assertNotIn("private-identifier", str(windows))

    def test_api_logs_from_older_images_leave_admission_breakdown_absent(self):
        self.sample()
        for index in (0, 1):
            self.application_log(index, {"message": "unrelated"})
        windows = sessions.admission_sessions(self.root, self.cleanup)["windows"]
        self.assertNotIn("api_admissions", windows["120-240"])

    def test_missing_replica_or_missing_kind_makes_the_evidence_incomplete(self):
        self.sample()
        events = self.admission_events(130_000)
        self.application_log(0, *events)
        for rows in ([], events[:-1]):
            with self.subTest(count=len(rows)), self.assertRaisesRegex(ValueError, "Incomplete API"):
                self.application_log(1, *rows)
                sessions.admission_sessions(self.root, self.cleanup)

    def test_corrupt_api_event_fails_even_outside_requested_waves(self):
        self.sample()
        events = self.admission_events(119_999)
        self.application_log(0, *events)
        for index, change in (
            (0, {"selected": 2}), (0, {"hold_us": 10}), (0, {"published": 0}),
            (1, {"source": "unknown"}), (1, {"tickets": 33, "activated": 32}),
            (1, {"failed": 0}), (1, {"first_us": 6}), (1, {"total_us": 7}),
            (1, {"slowest_us": 6}), (1, {"ticket_total_us": 9}), (1, {"ticket_total_us": 3}),
            (2, {"outcome": "unknown"}), (2, {"outcome": "already_active"}),
            (2, {"outcome": "details_expired", "events_us": 0, "total_us": 3}),
            (2, {"finish_us": False}), (2, {"slot_us": None}), (2, {"pool_us": -1}), (2, {"begin_us": 1}), (3, {"bytes": 2**64}),
            (3, {"time": "2026-12-30T12:00:00"}), (3, {"query_us": -1}),
        ):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "API"):
                self.application_log(1, *events, {**events[index], **change})
                sessions.admission_sessions(self.root, self.cleanup)

    def test_truncated_admission_event_is_rejected(self):
        self.sample()
        (self.root / "application-0.log").write_text('{"message":"Task admission group completed",')
        with self.assertRaisesRegex(ValueError, "Malformed API admission"):
            sessions.admission_sessions(self.root, self.cleanup)

    def test_sweeps_use_completion_time_and_strict_one_second_threshold(self):
        self.sample()
        self.application_log(2, self.sweep_event(119_999), self.sweep_event(120_000, 1_000_001),
                        self.sweep_event(360_000))
        self.application_log(3, self.sweep_event(239_999), self.sweep_event(240_000, 500_000))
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
        self.application_log(2, dict(self.sweep_event(130_000), manifests=0, removed=0),
                        dict(self.sweep_event(240_000), manifests=5))
        self.application_log(3, dict(self.sweep_event(140_000, 1_200_000), manifests=5, removed=0),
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

    def test_sweep_logs_follow_all_declared_worker_processes_after_the_two_apis(self):
        for workers in (1, 2, 4, 8):
            with self.subTest(workers=workers):
                write_json(self.root / "resources.json", {"worker_processes": workers})
                self.sample(workers=workers)
                for i in range(workers):
                    self.application_log(i + 2, *[self.sweep_event(130_000)] * (i + 1))
                wave = sessions.admission_sessions(self.root, self.cleanup)["windows"]["120-360"]
                self.assertEqual(wave["worker_sweeps"]["by_worker"],
                                 {f"worker-{i}": i + 1 for i in range(workers)})
                self.path.unlink()

    def test_sample_count_cannot_override_declared_worker_processes(self):
        self.sample()
        for count in (True, 2.0, 0, 1, 3, 4, 8, 16):
            with self.subTest(count=count), self.assertRaises(ValueError):
                write_json(self.root / "resources.json", {"worker_processes": count})
                sessions.admission_sessions(self.root, self.cleanup)

    def test_a_missing_origin_is_not_a_smaller_deployment(self):
        with self.assertRaisesRegex(ValueError, "declared workers"):
            sessions.SessionSampler(ORIGINS, self.root, 4)

    def test_only_one_worker_reporting_sweeps_is_incomplete(self):
        self.sample()
        self.application_log(2, self.sweep_event(130_000))
        with self.assertRaisesRegex(ValueError, "Incomplete worker"):
            sessions.admission_sessions(self.root, self.cleanup)

    def test_invalid_sweep_cannot_enter_a_report(self):
        self.sample()
        self.application_log(2, self.sweep_event(130_000))
        for change in ({"hold_us": 0}, {"open_us": None}, {"admissions": True}, {"bytes": -1},
                       {"removed": 3}, {"time": "2026-12-30T12:00:00"}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "worker sweep"):
                self.application_log(3, {**self.sweep_event(245_000), **change})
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
