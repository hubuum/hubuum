"""Production task timing must separate the two windows and reject gaps."""

import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from integration import task_scaling as driver
from integration.corpus import write_json
from support.task_scaling import (
    checkpoint_deltas, claim_occupancy, comparison, queue_summary, retention_lock_summary, shared_waves, summarize,
    worker_drain,
)


def admission(task):
    return {"task_id": task, "principal_index": task % 2, "admission_ms": 15,
            "unavailable_attempts": 0, "duplicate_ms": None, "conflict_ms": None}


def marks(task, prepared, ready, claim, finished):
    def mark(phase, commit, start=None, end=None):
        return {"phase": phase, "task": task, "kind": "import", "xid": str(commit),
                "start_us": start, "end_us": end, "commit_us": commit, "capacity_wait_us": 2}

    return [mark("prepared", prepared, prepared - 10), mark("ready", ready, ready - 5),
            mark("activation_lock", ready, ready - 4, ready - 3),
            mark("lock", prepared, prepared - 8, prepared - 6),
            mark("lock", claim, claim - 40, claim - 35),
            mark("selection", claim, claim - 30, claim - 20),
            mark("lease", claim, end=claim - 15), mark("fence", claim, claim - 10, claim - 8),
            mark("succeeded", finished)]


class TaskScalingTests(unittest.TestCase):
    def setUp(self):
        self.rows = (marks(1, 10, 20, 100, 170) + marks(2, 130, 150, 200, 290)
                     + marks(3, 160, 220, 300, 400))

    def report(self):
        return summarize([admission(1)], [admission(2), admission(3)], self.rows, {})

    def test_overlap_excludes_seed_readiness_and_worker_tail(self):
        overlap = self.report()["overlap"]
        self.assertEqual((overlap["us"], overlap["completions"], overlap["replacements"]),
                         (100, 1, 2))
        self.assertEqual(overlap["completion_per_s"], 10_000)
        self.assertEqual(overlap["ready_per_s"], 20_000)

    def test_readiness_excludes_http_response_and_duplicate_time(self):
        self.assertEqual(self.report()["p95_us"]["ready"], 60)

    def test_pre_activation_pairs_each_reservation_with_its_own_transaction(self):
        # One task waits 15 us then spends 45 us activating. The other waits
        # 35 us then spends 5 us activating. Subtracting p95s gives 15, not 35.
        self.rows = (marks(1, 10, 20, 100, 170) + marks(2, 130, 190, 240, 290)
                     + marks(3, 160, 200, 300, 400))
        ready = next(m for m in self.rows if m["phase"] == "ready" and m["task"] == 2)
        ready["start_us"] = 145
        self.assertEqual(self.report()["p95_us"]["pre_activation"], 35)

    def test_refill_offset_uses_first_selection_and_first_replacement_transaction(self):
        self.assertEqual(self.report()["refill_offset_us"], 50)

    def test_worker_timing_uses_the_first_lock_in_each_completion_transaction(self):
        for done in [r for r in self.rows if r["phase"] == "succeeded"]:
            at = done["commit_us"]
            for offset in (4, 8):
                self.rows.append(dict(done, phase="lock", start_us=at - offset, end_us=at - offset + 1))
        timing = self.report()["worker_timing"]
        self.assertEqual(timing["claim_to_completion_lock"],
                         {"count": 3, "total_us": 236, "p50_us": 82, "p95_us": 92, "max_us": 92})
        self.assertEqual(timing["completion_to_next_claim"],
                         {"count": 2, "total_us": 40, "p50_us": 10, "p95_us": 30, "max_us": 30})
        self.assertEqual((timing["peak_ordinary_leases"], timing["unfinished_after_last_ready"],
                          timing["drain_us"]), (1, 2, 180))

    def test_incomplete_completion_locks_cannot_become_a_partial_timing(self):
        done = next(r for r in self.rows if r["phase"] == "succeeded")
        self.rows.append(dict(done, phase="lock", start_us=160, end_us=162))
        self.assertIsNone(self.report()["worker_timing"]["claim_to_completion_lock"])
        self.rows[-1]["start_us"] = 99
        with self.assertRaisesRegex(ValueError, "completion lock"):
            self.report()

    def test_overlapping_leases_cannot_be_paired_as_consecutive_claims(self):
        self.rows = (marks(1, 10, 20, 100, 260) + marks(2, 130, 150, 200, 220)
                     + marks(3, 160, 220, 300, 400))
        timing = self.report()["worker_timing"]
        self.assertEqual(timing["peak_ordinary_leases"], 2)
        self.assertIsNone(timing["completion_to_next_claim"])
        self.assertEqual(timing["unfinished_after_last_ready"], 2)

    def test_unresolved_lease_duration_cannot_create_a_negative_idle_gap(self):
        self.rows = (marks(1, 10, 20, 100, 260) + marks(2, 130, 150, 200, 200)
                     + marks(3, 160, 220, 300, 400))
        timing = self.report()["worker_timing"]
        self.assertIsNone(timing["claim_to_completion_lock"])
        self.assertIsNone(timing["completion_to_next_claim"])

    def test_publication_counters_exclude_setup_and_detect_restarts(self):
        start = dict(verify_seconds=1, publish_seconds=2, coalescing_wait_seconds=3,
                     process_start_seconds=4, admission_lock_timeouts=0, contended_lock_attempts=1)
        end = dict(start, publish_seconds=2.75)
        report = {"api_before": [start], "api_after": [end]}
        self.assertEqual(checkpoint_deltas(report)["publish_seconds"], 0.75)
        for change in ({"process_start_seconds": 5}, {"admission_lock_timeouts": None}, {"publish_seconds": 0}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                checkpoint_deltas({**report, "api_after": [{**end, **change}]})

    def test_queue_preserves_age_before_window_and_clips_both_ends(self):
        self.assertEqual(queue_summary([(1, 13), (11, 14), (17, 30), (25, 33)], 10, 20),
                         {"mean": 0.9, "peak": 2, "oldest_us": 12, "empty_fraction": 0.3,
                          "concurrent_fraction": 0.2})

    def test_pending_window_counts_two_reserved_tasks_until_first_activation(self):
        self.rows = (marks(1, 10, 20, 100, 170) + marks(2, 130, 180, 200, 290)
                     + marks(3, 160, 220, 300, 400))
        pending = self.report()["pending_protection"]
        self.assertEqual((pending["peak"], pending["concurrent_fraction"]), (2, 0.2))

    def test_nested_activation_lock_does_not_shorten_the_outer_hold(self):
        lock = next(m for m in self.rows if m["phase"] == "activation_lock" and m["task"] == 2)
        self.rows.insert(0, dict(lock, start_us=148, end_us=149))
        self.rows.append(dict(lock, task=3, xid="220", start_us=218, end_us=219, commit_us=220))
        self.assertEqual(self.report()["p95_us"]["activation_lock_hold"], 3)

    def test_empty_polls_and_partial_holds_are_clipped_to_overlap(self):
        polls = [{"xid": i, "task": None, "start_us": i - 4, "end_us": i - 2, "commit_us": i}
                 for i in (13, 22, 33)]
        locks = {i: {"end_us": i - 6} for i in (13, 22, 33)}
        self.assertEqual(claim_occupancy(polls, locks, 10, 20),
                         {"hold_fraction": 0.7, "empty_polls": 1})

    def test_exclusive_holds_clip_straddlers_but_time_whole_calls_by_commit(self):
        def lock(start, acquired, commit):
            return dict(phase="lock", xid=str(commit), start_us=start, end_us=acquired, commit_us=commit)

        rows = [lock(1, 4, 10), lock(10, 12, 18), lock(18, 25, 30), lock(30, 33, 44)]
        rows += [dict(rows[1], phase="selection", task=None, start_us=13, end_us=16),
                 dict(rows[2], phase="purged"), dict(rows[2], phase="retired"),
                 dict(rows[0], phase="activation_lock", xid="shared", commit_us=40)]
        result = retention_lock_summary(rows, 10, 40)
        groups = result["by_operation"]
        self.assertEqual((result["observed_hold_us"], result["hold_fraction"]), (18, 0.6))
        self.assertEqual(groups["empty_poll"]["hold"]["total_us"], 6)
        self.assertEqual(groups["cleanup"]["hold"]["count"], 1)
        self.assertEqual(groups["other"]["observed_hold_us"], 7)
        self.assertEqual(groups["other"]["hold"]["total_us"], 6)
        self.assertEqual(groups["other"]["call"]["total_us"], 3)
        clipped = retention_lock_summary(rows, 14, 30)["by_operation"]
        self.assertEqual(clipped["empty_poll"]["observed_hold_us"], 4)
        self.assertEqual(clipped["empty_poll"]["hold"]["total_us"], 6)
        self.assertEqual(clipped["cleanup"]["observed_hold_us"], 5)
        self.assertIsNone(clipped["cleanup"]["hold"])

    def test_claim_phases_partition_the_first_exclusive_hold(self):
        claim = next(row for row in self.rows if row["phase"] == "selection" and row["task"] == 2)
        self.rows.insert(0, dict(claim, phase="lock", start_us=181, end_us=182))
        report = self.report()["overlap"]["retention_lock"]["by_operation"]
        self.assertEqual(report["admission"]["observed_hold_us"], 12)
        self.assertEqual(report["claim"]["hold"]["total_us"], 35)
        self.assertEqual({name: x["total_us"] for name, x in report["claim"]["phases"].items()},
                         {"pre_selection": 5, "selection": 10, "lease_update": 5,
                          "pre_fence": 5, "fence": 2, "post_fence": 8})

    def test_claim_completion_overlap_clips_both_edges_and_excludes_pre_selection(self):
        rows = []
        for task, commit in ((1, 100), (2, 110)):
            claim = [r for r in marks(task, 10, 20, commit, 200) if r["commit_us"] == commit]
            next(r for r in claim if r["phase"] == "lock")["phase"] = "claim_lock"
            rows.extend(claim)
        rows.extend([dict(phase="lock", xid="done", start_us=55, end_us=60, commit_us=90),
                     dict(phase="lock", xid="done", start_us=81, end_us=82, commit_us=90),
                     dict(phase="succeeded", xid="done", task=3, end_us=80, commit_us=90)])
        # The claims hold for [65, 100) and [75, 110), with selection at 70
        # and 80. The completion overlaps them from 70 to 90, counted once.
        result = retention_lock_summary(rows[::-1], 68, 105)
        self.assertEqual((result["observed_hold_us"], result["hold_fraction"]), (22, 0.5946))
        self.assertEqual(result["concurrency"], {
            "union_hold_us": 37, "union_hold_fraction": 1,
            "claim_span_us": 35, "completion_span_us": 22,
            "claim_completion_overlap_us": 20, "claim_completion_overlap_fraction": 0.5405,
            "compatible_claim_hold_us": 62, "compatible_claim_calls": 1,
        })
        claim = result["by_operation"]["claim"]
        self.assertEqual((claim["hold_fraction"], claim["observed_hold_us"]), (1, 62))
        self.assertEqual((claim["compatible_calls"], claim["hold"]["count"]), (1, 1))
        polls = [r for r in rows if r["phase"] == "selection"]
        locks = {r["xid"]: r for r in rows if r["phase"] == "claim_lock"}
        self.assertEqual(claim_occupancy(polls, locks, 68, 105)["hold_fraction"], 1)

    def test_early_exit_and_empty_poll_share_no_successful_claim_time(self):
        rows = [dict(phase="claim_lock", xid="early", start_us=1, end_us=3, commit_us=10),
                dict(phase="claim_lock", xid="empty", start_us=5, end_us=6, commit_us=16),
                dict(phase="selection", xid="empty", task=None, start_us=8, end_us=14, commit_us=16)]
        result = retention_lock_summary(rows, 0, 20)
        self.assertEqual(result["hold_fraction"], 0)
        self.assertEqual(result["concurrency"]["union_hold_us"], 13)
        self.assertEqual(result["concurrency"]["claim_span_us"], 0)
        self.assertEqual(result["by_operation"]["other"]["compatible_hold_us"], 7)
        self.assertEqual(result["by_operation"]["empty_poll"]["compatible_hold_us"], 10)

    def test_claim_lock_never_substitutes_for_a_writer(self):
        lock = dict(phase="claim_lock", xid="x", start_us=1, end_us=2, commit_us=10)
        for phase in ("lock", "prepared", "task_insert", "succeeded", "failed", "purged", "retired"):
            with self.subTest(phase=phase), self.assertRaisesRegex(ValueError, "compatible claim lock"):
                retention_lock_summary([lock, dict(lock, phase=phase)], 0, 20)

    def test_scheduler_work_counts_claims_and_empty_polls_by_commit(self):
        for row in self.rows:
            if row["phase"] == "selection":
                row.update(task_entries=1023 + row["task"], task_blocks=20 * row["task"])
        self.rows.extend([
            dict(phase="lock", xid="empty", start_us=222, end_us=223, commit_us=230),
            dict(phase="selection", xid="empty", start_us=224, end_us=229, commit_us=230,
                 task=None, task_entries=0, task_blocks=4),
        ])
        groups = retention_lock_summary(self.rows, 100, 300)["by_operation"]
        work = groups["claim"]["scheduler_work"]
        self.assertEqual((work["calls"], work["over_1024_entries"]), (2, 1))
        self.assertEqual(work["task_entries"], {"total": 2049, "p50": 1024, "p95": 1025, "max": 1025})
        self.assertEqual(work["task_blocks"]["total"], 60)
        self.assertEqual(groups["empty_poll"]["scheduler_work"]["task_blocks"]["total"], 4)

    def test_scheduler_work_requires_complete_nonnegative_counters(self):
        polls = [row for row in self.rows if row["phase"] == "selection"]
        legacy = retention_lock_summary(self.rows, 0, 400)["by_operation"]["claim"]
        self.assertNotIn("scheduler_work", legacy)
        for row in polls:
            row.update(task_entries=1, task_blocks=3)
        for entries, blocks in ((None, 3), (1, -1), (True, 3), (0, 3)):
            with self.subTest(entries=entries, blocks=blocks), self.assertRaises(ValueError):
                polls[1].update(task_entries=entries, task_blocks=blocks)
                retention_lock_summary(self.rows, 0, 400)

    def test_initial_capacity_uses_the_first_lock_and_whole_polls_by_commit(self):
        polls = [r for r in self.rows if r["phase"] == "selection"]
        for poll, (start, end) in zip(polls, [(66, 69), (165, 166), (265, 270)], strict=True):
            poll.update(initial_capacity_start_us=start, initial_capacity_end_us=end)
        self.rows.extend([
            dict(phase="lock", xid="100", start_us=69, end_us=70, commit_us=100),
            dict(phase="claim_lock", xid="empty", start_us=222, end_us=223, commit_us=230),
            dict(phase="selection", xid="empty", task=None, start_us=228, end_us=229, commit_us=230,
                 initial_capacity_start_us=224, initial_capacity_end_us=228),
        ])
        groups = retention_lock_summary(self.rows[::-1], 100, 300)["by_operation"]
        claims = groups["claim"]["initial_capacity"]
        self.assertEqual(claims["call"], {"count": 2, "total_us": 4, "p50_us": 1, "p95_us": 3, "max_us": 3})
        self.assertEqual({k: v["total_us"] for k, v in claims.items()},
                         {"before_call": 1, "call": 4, "after_call_to_selection": 5, "held_through_commit": 65})
        self.assertEqual(groups["claim"]["phases"]["pre_selection"]["total_us"], 10)
        empty = groups["empty_poll"]["initial_capacity"]
        self.assertEqual({k: v["total_us"] for k, v in empty.items()},
                         {"before_call": 1, "call": 4, "after_call_to_selection": 0, "held_through_commit": 2})

    def test_initial_capacity_requires_complete_clocks_on_selections_only(self):
        legacy = retention_lock_summary(self.rows, 0, 400)["by_operation"]["claim"]
        self.assertNotIn("initial_capacity", legacy)
        polls = [r for r in self.rows if r["phase"] == "selection"]
        for poll in polls:
            poll.update(initial_capacity_start_us=poll["start_us"] - 4, initial_capacity_end_us=poll["start_us"])
        for start, end in ((None, 70), (False, 70), (65, 70.0), (64, 69), (66, 71), (68, 67)):
            with self.subTest(start=start, end=end), self.assertRaisesRegex(ValueError, "initial capacity"):
                polls[0].update(initial_capacity_start_us=start, initial_capacity_end_us=end)
                retention_lock_summary(self.rows, 0, 400)
        polls[0].update(initial_capacity_start_us=65, initial_capacity_end_us=70)
        misplaced = dict(self.rows[0], initial_capacity_start_us=7, initial_capacity_end_us=8)
        with self.assertRaisesRegex(ValueError, "outside selection"):
            retention_lock_summary([misplaced, *self.rows[1:]], 0, 400)
        partial = dict(self.rows[0], initial_capacity_end_us=None)
        with self.assertRaisesRegex(ValueError, "Incomplete initial capacity"):
            retention_lock_summary([partial, *self.rows[1:]], 0, 400)
        # Require a consistent probe even for selections outside this window.
        for missing, key in enumerate(("initial_capacity_start_us", "initial_capacity_end_us"), 1):
            del polls[0][key]
            with self.subTest(missing=missing), self.assertRaisesRegex(ValueError, "initial capacity"):
                retention_lock_summary(self.rows, 101, 400)

    def test_receipt_admission_relock_splits_one_hold_even_if_marks_are_unordered(self):
        rows = [dict(phase="lock", xid="x", start_us=15, end_us=16, commit_us=20),
                dict(phase="prepared", xid="x", commit_us=20),
                dict(phase="lock", xid="x", start_us=2, end_us=5, commit_us=20)]
        result = retention_lock_summary(rows, 0, 30)["by_operation"]["admission"]
        self.assertEqual(result["observed_hold_us"], 15)
        self.assertEqual({k: v["total_us"] for k, v in result["phases"].items()},
                         {"pre_relock": 10, "relock": 1, "post_relock": 4})

    def test_admission_insert_partitions_the_entire_hold_by_commit(self):
        rows = [dict(phase="lock", xid="x", start_us=15, end_us=16, commit_us=20),
                dict(phase="task_insert", xid="x", start_us=7, end_us=12, commit_us=20),
                dict(phase="prepared", xid="x", start_us=1, commit_us=20),
                dict(phase="lock", xid="x", start_us=2, end_us=5, commit_us=20)]
        result = retention_lock_summary(rows, 10, 21)["by_operation"]["admission"]
        self.assertEqual(result["observed_hold_us"], 10)
        self.assertEqual({k: v["total_us"] for k, v in result["phases"].items()},
                         {"pre_insert": 2, "task_insert": 5, "pre_receipt": 3,
                          "relock": 1, "post_relock": 4})

    def test_admission_insert_rejects_ambiguous_or_out_of_order_clocks(self):
        base = [dict(phase="lock", xid="x", start_us=2, end_us=5, commit_us=20),
                dict(phase="prepared", xid="x", commit_us=20),
                dict(phase="lock", xid="x", start_us=15, end_us=16, commit_us=20)]
        for start, end, count in ((4, 8, 1), (7, 6, 1), (7, 16, 1), (7, None, 1), (7, 12, 2)):
            with self.subTest(start=start, end=end, count=count), self.assertRaisesRegex(ValueError, "insert timing"):
                insert = dict(phase="task_insert", xid="x", start_us=start, end_us=end, commit_us=20)
                retention_lock_summary([*base, *([insert] * count)], 0, 30)

    def test_completion_split_requires_a_terminal_clock_for_every_commit(self):
        rows = []
        for i, outcome in enumerate(("succeeded", "failed", "partially_succeeded", "cancelled"), 1):
            commit = i * 10
            rows.extend([dict(xid=i, phase="lock", start_us=commit - 8, end_us=commit - 6, commit_us=commit),
                         dict(xid=i, phase=outcome, end_us=commit - 2, commit_us=commit)])

        def completion():
            return retention_lock_summary(rows, 0, 50)["by_operation"]["completion"]

        self.assertEqual(completion()["phases"]["pre_terminal"]["total_us"], 16)
        self.assertEqual(completion()["phases"]["post_terminal"]["total_us"], 8)
        rows[-1]["end_us"] = None
        self.assertEqual(completion()["hold"]["count"], 4)
        self.assertEqual(completion()["phases"], {})
        rows[-1]["end_us"] = 41
        with self.assertRaisesRegex(ValueError, "terminal"):
            completion()

    def test_retention_lock_rejects_missing_and_reversed_clocks(self):
        for phase, update in (("lock", {"end_us": None}), ("lock", {"start_us": 200}),
                              ("selection", {"commit_us": 97}), ("lease", {"end_us": 0}),
                              ("fence", {"end_us": False}), ("prepared", {"commit_us": None})):
            with self.subTest(phase=phase, update=update), self.assertRaises(ValueError):
                rows = marks(1, 10, 20, 100, 170)
                next(row for row in rows if row["phase"] == phase).update(update)
                retention_lock_summary(rows, 0, 180)

    def test_lock_replay_rejects_ambiguous_claim_stages(self):
        for phase in ("selection", "lease", "fence"):
            with self.subTest(phase=phase), self.assertRaises(ValueError):
                duplicate = next(row for row in self.rows if row["phase"] == phase)
                retention_lock_summary([*self.rows, duplicate], 0, 400)

    def test_missing_or_duplicate_commit_cannot_become_a_rate(self):
        for phase in ("prepared", "ready", "lease", "selection", "fence", "succeeded"):
            row = next(row for row in self.rows if row["phase"] == phase)
            for count in (0, 2):
                with self.subTest(phase=phase, count=count), self.assertRaises(ValueError):
                    rows = [r for r in self.rows if r != row] + [row] * count
                    summarize([admission(1)], [admission(2), admission(3)], rows, {})

    def test_failed_task_rejects_run_and_retains_only_local_failure_fields(self):
        deployment = Mock()
        deployment.docker.return_value.stdout = 'startup\n{"message":"ready","error":"irrelevant"}'
        deployment.docker.return_value.stderr = (
            '{"message":"Claimed task failed","task_id":123,"task_kind":"export","error":"stale snapshot"}')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(ValueError, "1 unsuccessful"):
                driver.check_outcomes(deployment, "worker", root, [{"phase": "failed"}, {"phase": "succeeded"}])
            self.assertEqual(driver.read_json(root / "worker-failures.json"),
                             [{"task_kind": "export", "error": "stale snapshot"}])

    def test_artifact_refusal_is_recorded_separately_from_concurrent_failures(self):
        deployment = Mock()
        deployment.docker.return_value.stdout = "\n".join(json.dumps(row) for row in [
            {"message": "Artifact operation refused", "reason": "task_capacity_resident_bytes",
             "identity": "private-id", "error": "private details"},
            {"message": "Claimed task failed", "task_kind": "import", "error": "unrelated"},
            {"message": "Claimed task failed", "task_kind": "export", "error": "Artifact operation failed"},
        ])
        deployment.docker.return_value.stderr = ""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(ValueError, "2 unsuccessful"):
                driver.check_outcomes(deployment, "worker", root, [{"phase": "failed"}] * 2)
            self.assertEqual(driver.read_json(root / "worker-failures.json"), [
                {"artifact_refusal": "task_capacity_resident_bytes"},
                {"task_kind": "import", "error": "unrelated"},
                {"task_kind": "export", "error": "Artifact operation failed"},
            ])

    def test_worker_fence_from_another_transaction_is_rejected(self):
        next(row for row in self.rows if row["phase"] == "fence")["xid"] = "other"
        with self.assertRaisesRegex(ValueError, "claim"):
            self.report()

    def test_deadlines_are_checked_outside_overlap_too(self):
        for phase in ("purged", "retired"):
            with self.subTest(phase=phase), self.assertRaisesRegex(ValueError, phase):
                self.rows.append({"phase": phase, "start_us": 501, "commit_us": 500})
                try:
                    self.report()
                finally:
                    self.rows.pop()

    def test_matched_requests_change_only_concurrency(self):
        for workload in driver.WORKLOADS:
            with self.subTest(workload=workload):
                first = driver.recipe(workload, 120, 1)
                second = driver.recipe(workload, 120, 2)
                self.assertEqual({**first, "concurrency": 2}, second)

    def test_matrix_reverses_submitter_order_and_retains_incomplete_runs(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(driver, "measure") as measure:
            measure.return_value = {"overlap": {"retired": 0, "purged": 1}}
            root = Path(directory) / "reports"
            with self.assertRaises(ExceptionGroup), patch("builtins.print"), \
                    patch.object(driver.subprocess, "check_output", return_value="pinned"):
                driver.main(["--image", "fixture", "--scale-binary", __file__,
                             "--output-directory", str(root), "--runs", "2", "--slots", "4"])
            self.assertEqual([call.args[2:] for call in measure.call_args_list],
                             [(4, 1), (4, 2), (4, 2), (4, 1)])
            self.assertEqual(len(driver.read_json(root / "report.json")["failed"]), 4)

    def matrix(self):
        results = []
        for clients in (1, 2):
            for run, paired in enumerate((100, 110, 900), 1):
                row = self.report()
                row["overlap"].update(purged=1, retired=1)
                row.update(submitters=clients, slots=1, run=run, paired_per_s=paired,
                           wal_bytes=4000, resources={"worker": {"cpu": 2, "memory_bytes": 8, "usage_us": 4}})
                results.append(row)
        return {"format_version": 1, "slots": [1], "runs": 3, "count": 2, "seed": 1, "startup_poll_ms": 10,
                "workload": "mixed", "scale_sha256": "a", "probe_sha256": "b",
                "recipe_sha256": "c", "image": "test", "postgres_image": "postgres", "results": results}

    def test_comparison_keeps_per_case_medians(self):
        candidate = self.matrix()
        candidate["results"][1]["paired_per_s"] = 121
        results = comparison(self.matrix(), candidate)["medians"]
        self.assertEqual(results[0]["paired_per_s"], {"before": 110, "after": 121, "percent": 10})
        self.assertEqual(results[1]["paired_per_s"]["percent"], 0)

    def test_stage_comparison_uses_median_of_per_run_means_and_requires_every_sample(self):
        baseline, candidate = self.matrix(), self.matrix()
        for report, calls in ((baseline, [1, 10, 100]), (candidate, [2, 20, 200])):
            for row in report["results"]:
                count = calls[row["run"] - 1]
                op = {"success": {"calls": count, "seconds": 0.04}, "failure": {"calls": 1, "seconds": 1}}
                row["admission_stages"] = {"apis": [{"operations": {"admission_session": op}}]}
        candidate["results"][-1]["admission_stages"]["apis"][0]["operations"]["admission_session"] = {
            "success": {"calls": 0, "seconds": 0}}
        first, second = comparison(baseline, candidate)["medians"]
        key = "admission_session_success_mean_us"
        self.assertEqual(first[key], {"before": 4000, "after": 2000, "percent": -50})
        self.assertNotIn(key, second)

    def test_unmatched_runs_are_never_reported_as_gains(self):
        for mismatch in ("recipe", "startup", "limits", "missing", "failed"):
            with self.subTest(mismatch=mismatch), self.assertRaises(ValueError):
                candidate = self.matrix()
                if mismatch == "recipe":
                    candidate["recipe_sha256"] = "other"
                elif mismatch == "startup":
                    candidate["startup_poll_ms"] = 500
                elif mismatch == "limits":
                    candidate["results"][0]["resources"]["worker"]["cpu"] = 8
                elif mismatch == "missing":
                    candidate["results"].pop()
                else:
                    candidate["failed"] = ["1"]
                comparison(self.matrix(), candidate)


class WorkerDrainTests(unittest.TestCase):
    def setUp(self):
        self.seed = [admission(i) for i in range(1, 11)]
        self.rows = []
        for i in range(1, 11):
            claim = 900 + 100 * i
            rows = marks(i, 20 * i - 10, 20 * i, claim, claim + 50)
            next(row for row in rows if row["phase"] == "lease")["process"] = int(i not in (3, 4, 5, 7))
            done = rows[-1]
            done.update(xid=f"finish-{i}", end_us=claim + 46)
            self.rows.extend([*rows, dict(done, phase="lock", start_us=claim + 38, end_us=claim + 42)])

    def report(self, registered=1200):
        return worker_drain(self.seed, list(reversed(self.rows)), registered, 2, 2)

    def test_common_window_counts_terminal_commits_and_clips_leases(self):
        result = self.report(1350)
        self.assertEqual((result["start_us"], result["end_us"], result["completed"]), (1350, 1850, 5))
        self.assertEqual(result["completed_per_s"], 10_000)
        self.assertEqual(result["by_process"], [3, 2])
        self.assertEqual(result["whole_drain_per_s"], 10_204.08)
        self.assertEqual((result["leases"]["mean"], result["backlog"]["mean"]), (0.5, 3.5))
        self.assertEqual(result["active_lease_us"]["p95_us"], 50)
        self.assertEqual(result["claim_to_completion_lock"]["total_us"], 5 * 38)
        self.assertEqual(result["retention_lock"]["by_operation"]["completion"]["call"]["count"], 5)

    def test_tied_boundaries_keep_all_start_completions_and_exclude_all_end_completions(self):
        for row in self.rows:
            if row["xid"] in ("finish-2", "finish-3", "finish-8"):
                at = 1850 if row["xid"] == "finish-8" else 1350
                row.update(start_us=at, end_us=at, commit_us=at)
        result = self.report()
        self.assertEqual(result["by_process"], [4, 2])
        self.assertEqual((result["completed"], result["completed_per_s"]), (6, 12_000))

    def test_registration_after_first_measured_completion_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "registration after 4 of 10 completions"):
            self.report(1351)

    def test_all_seed_tasks_must_be_ready_before_first_poll(self):
        for row in self.rows:
            if row["xid"] == "200":
                row["commit_us"] = 971
        with self.assertRaisesRegex(ValueError, "all tasks were ready"):
            self.report()

    def test_seed_must_include_admission_and_activation_locks(self):
        for phase in ("lock", "activation_lock"):
            with self.subTest(phase=phase), self.assertRaisesRegex(ValueError, "lock timing"):
                rows = [row for row in self.rows if not (row["phase"] == phase and row["commit_us"] < 30)]
                worker_drain(self.seed, rows, 1200, 2, 2)

    def test_empty_queue_before_last_window_boundary_is_rejected(self):
        for row in self.rows:
            if row["xid"] == "1900":
                for key in ("start_us", "end_us", "commit_us"):
                    if row[key] is not None:
                        row[key] -= 60
        with self.assertRaisesRegex(ValueError, "queue emptied"):
            self.report()

    def test_worker_active_only_in_warmup_or_tail_does_not_count(self):
        for row in self.rows:
            if row["phase"] == "lease":
                row["process"] = int(row["task"] in (1, 10))
        with self.assertRaisesRegex(ValueError, "without a completion"):
            self.report()

    def test_drain_keeps_both_claim_modes_in_one_phase_distribution(self):
        for row in self.rows:
            if row["phase"] == "lock" and row["task"] == 5 and row["commit_us"] == 1400:
                row["phase"] = "claim_lock"
        result = self.report()["retention_lock"]
        claim = result["by_operation"]["claim"]
        self.assertEqual((claim["hold"]["count"], claim["compatible_calls"]), (5, 1))
        self.assertEqual(claim["phases"]["selection"]["total_us"], 50)
        self.assertEqual(result["concurrency"]["union_hold_us"] - result["observed_hold_us"], 35)
        self.assertEqual(result["concurrency"]["claim_completion_overlap_us"], 0)

    def test_process_identity_must_resolve_even_on_a_warmup_lease(self):
        lease = next(row for row in self.rows if row["phase"] == "lease")
        for process in (None, True, -1, 2):
            with self.subTest(process=process), self.assertRaisesRegex(ValueError, "Unknown worker process"):
                lease["process"] = process
                self.report()

    def test_lease_attribution_cannot_exceed_one_process_capacity(self):
        # Tasks 4 and 5 both run on process zero. The second process's spare
        # slot cannot make overlapping leases on a single slot plausible.
        for row in self.rows:
            if row["xid"] == "finish-4":
                row.update(start_us=1420, end_us=1425, commit_us=1430)
        with self.assertRaisesRegex(ValueError, "More active leases"):
            worker_drain(self.seed, self.rows, 1200, 2, 1)

    def test_missing_or_foreign_transitions_reject_the_whole_drain(self):
        for phase in ("prepared", "ready", "selection", "lease", "fence", "succeeded"):
            row = next(row for row in self.rows if row["phase"] == phase)
            for extra in ([], [row, row], [dict(row, task=101)]):
                with self.subTest(phase=phase, extra=extra), self.assertRaises(ValueError):
                    worker_drain(self.seed, [r for r in self.rows if r is not row] + extra, 1200, 2, 2)

    def test_unexpected_outcome_outside_window_invalidates_run(self):
        for phase in ("failed", "partially_succeeded", "cancelled", "unknown"):
            with self.subTest(phase=phase), self.assertRaises(ValueError):
                worker_drain(self.seed, [*self.rows, dict(self.rows[-1], phase=phase)], 1200, 2, 2)

    def test_worker_drain_rejects_expiry_even_after_the_timed_window(self):
        for phase in ("purged", "retired"):
            with self.subTest(phase=phase), self.assertRaisesRegex(ValueError, "Expiry during worker drain"):
                expiry = dict(self.rows[-1], phase=phase, start_us=2000, commit_us=2100)
                worker_drain(self.seed, [*self.rows, expiry], 1200, 2, 2)

    def test_incomplete_completion_lock_cannot_be_omitted_from_percentiles(self):
        self.rows.pop()
        with self.assertRaisesRegex(ValueError, "completion lock"):
            self.report()

    def test_drain_workers_launch_together_and_keep_process_order(self):
        deployment = driver.ScalingDeployment.__new__(driver.ScalingDeployment)
        deployment.name = "fixture"
        deployment.containers, deployment.application_containers = [], []
        deployment.affinity, deployment.image = False, "image"
        deployment.environment = lambda database: ["--env", f"role={deployment.role}"]
        deployment.docker = Mock()
        names = ["fixture-worker-0", "fixture-worker-1"]
        ready = threading.Barrier(2, timeout=5)

        def startup(name, path):
            self.assertEqual(path, "/metrics")
            self.assertEqual(deployment.containers, names)
            self.assertEqual(deployment.application_containers, names)
            ready.wait()

        deployment.wait_for_startup = startup
        self.assertEqual(deployment.start_drain_workers(2), names)
        self.assertEqual(deployment.role, "api")
        commands = [call.args for call in deployment.docker.call_args_list]
        self.assertCountEqual([args[args.index("--name") + 1] for args in commands], names)
        for call in deployment.docker.call_args_list:
            self.assertIn("role=worker", call.args)

    def test_drain_propagates_startup_failure_before_measuring(self):
        deployment = driver.ScalingDeployment.__new__(driver.ScalingDeployment)
        deployment._worker_command = Mock(side_effect=lambda index: (f"worker-{index}", ["run"]))
        deployment.docker = Mock()
        deployment.wait_for_startup = Mock(side_effect=RuntimeError("startup failed"))
        with self.assertRaisesRegex(RuntimeError, "startup failed"):
            deployment.start_drain_workers(2)

    def test_worker_process_matrix_reverses_order_with_fixed_slots(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(driver, "measure_workers") as measure, \
                patch.object(driver.subprocess, "check_output", return_value="pinned"), patch("builtins.print"):
            measure.return_value = {"completed_per_s": 10}
            root = Path(directory) / "reports"
            driver.main(["--image", "fixture", "--worker-processes", "1", "2", "4", "8",
                         "--slots", "2", "--seed", "2400", "--runs", "2", "--scale-binary", __file__,
                         "--output-directory", str(root)])
            self.assertEqual([call.args[2:] for call in measure.call_args_list],
                             [(2, n) for n in (1, 2, 4, 8, 8, 4, 2, 1)])
            self.assertEqual(json.loads((root / "report.json").read_text())["worker_start"], "parallel")

    def test_large_worker_drain_uses_a_smaller_queue_without_refill(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(driver, "measure_workers") as measure, \
                patch.object(driver.subprocess, "check_output", return_value="pinned"), patch("builtins.print"):
            measure.return_value = {"completed_per_s": 10}
            root = Path(directory) / "reports"
            driver.main(["--image", "fixture", "--worker-processes", "4", "--workload", "large",
                         "--scale-binary", __file__, "--output-directory", str(root)])
            report = json.loads((root / "report.json").read_text(encoding="utf-8"))
            self.assertEqual((report["workload"], report["seed"], report["count"]), ("large", 400, 0))


class SharedWaveTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "cleanup-processes").mkdir()

        def lifetime(terminal, absent):
            return {"terminal_at_ms": terminal, "receipt_expires_at_ms": terminal + 120_000,
                    "details_expires_at_ms": terminal + 30_000, "first_receipt_absence_ms": absent,
                    "receipt_retirement_observed_ms": absent + 3000, "detail_removal_observed_ms": terminal + 31_000,
                    "last_observed_nonterminal_ms": None, "last_observed_ms": 600_000}

        def report(keys):
            return {"origins": 2, "requested": len(keys), "completed": len(keys),
                    "cohort": "private-cohort", "failures": [],
                    "admissions": [{"task_identity": key, "unavailable_attempts": 3} for key in keys]}

        def sample(at, registered, receipts, pending=False):
            return {"started_ms": at - 1, "completed_ms": at, "receipts": receipts, "target": 4,
                    "registered_tasks": registered, "producer_pending": pending}

        write_json(self.root / "admission.json", report(["private-task", "b", "c", "d"]))
        self.cleanup = {
            "phase": "steady_refill_and_drain", "steady_seconds": 360, "steady_started_ms": 0,
            "steady_until_ms": 360_000, "completed": True, "count": 6, "cohort": "private-cohort",
            "raw_lifetimes": {"private-task": lifetime(0, 125_000), "b": lifetime(100_000, 260_000),
                              "c": lifetime(240_000, 365_000), "d": lifetime(400_000, 525_000),
                              "e": lifetime(300_000, 421_000), "f": lifetime(390_000, 511_000)},
            "physical_occupancy": [sample(140_000, 4, 3), sample(180_000, 5, 4),
                                   sample(255_000, 5, 3), sample(310_000, 5, 3, True)],
            "refill_decisions": [], "refill_timings": []}
        for number, key, at, registered in [(4, "e", 140_000, 150_000), (5, "f", 255_000, 360_000)]:
            self.cleanup["refill_decisions"].append({"pass": number, "requested": 1, "target": 4,
                "observed_receipts": 3, "registered_tasks": number, "at_ms": at})
            self.cleanup["refill_timings"].append({"pass": number, "registered_at_ms": registered})
            write_json(self.root / "cleanup-processes" / f"refill-{number}.json",
                       dict(report([key]), producer_entered_ms=at + 1))

    def report(self):
        write_json(self.root / "cleanup.json", self.cleanup)
        return shared_waves(self.root)

    def test_clips_left_held_occupancy_at_both_boundaries(self):
        windows = self.report()["windows"]
        self.assertEqual(windows["120-240"]["mean_receipts"], 3.67)
        self.assertEqual(windows["240-360"]["mean_receipts"], 3.12)
        self.assertEqual(windows["120-360"]["mean_pct"], 84.896)

    def traced_marks(self):
        rows = []
        for task in range(1, 7):
            done = 120_000_000 + 1000 * (task - 1)
            rows.extend(marks(task, done - 400, done - 300, done - 200, done))
            rows.append(dict(rows[-1], phase="lock", start_us=done - 100, end_us=done - 80))
        return rows

    def test_retention_trace_uses_microseconds_at_shared_wave_boundaries(self):
        write_json(self.root / "marks.json", self.traced_marks())
        windows = self.report()["windows"]
        self.assertNotIn("worker_polls", windows["120-240"])
        self.assertEqual(windows["0-120"]["retention_lock"]["by_operation"]["completion"]["observed_hold_us"], 80)
        later = windows["120-240"]["retention_lock"]["by_operation"]["completion"]
        self.assertEqual(later["observed_hold_us"], 400)
        self.assertEqual(later["hold"]["count"], 6)

    def poll_marks(self, empty_starts=()):
        rows = []
        for task, offset in enumerate((0, 10_000, 30_000, 31_000, 32_000, 119_995_000), 1):
            ready = 120_000_000 + offset
            done = ready + 400
            rows.extend(marks(task, ready - 50, ready, ready + 200, done))
            rows.append(dict(rows[-1], phase="lock", start_us=done - 100, end_us=done - 80))
        for row in rows:
            row["worker_slot"] = max(2, row["task"]) if row["phase"] == "selection" else None
        for offset, slot, wait in empty_starts:
            at = 120_000_000 + offset
            lock = dict(phase="claim_lock", xid=f"idle-{at}", start_us=at, end_us=at + wait, commit_us=at + 20)
            rows.extend([lock, dict(lock, phase="selection", start_us=at + 10, end_us=at + 15,
                                    task=None, worker_slot=slot)])
        return rows

    def test_counts_unique_slots_by_first_lock_start_in_complete_half_open_bursts(self):
        # First two ready commits exactly 10 ms apart form one burst. Its
        # last poll commits outside it, and the final burst crosses a wave cut.
        rows = self.poll_marks([(0, 1, 1), (19_999, 1, 1), (20_000, 6, 1)])
        first_lock = next(row for row in rows if row["start_us"] == 120_019_999)
        rows.append(dict(first_lock, start_us=120_020_001, end_us=120_020_002))
        write_json(self.root / "marks.json", rows[::-1])
        windows = self.report()["windows"]
        polls = windows["120-240"]["worker_polls"]
        self.assertEqual(polls["burst_gap_us"], 10_000)
        self.assertEqual(polls["ready_bursts"], {
            "one_or_two": {"bursts": 1, "ready": 2, "attempts": 4, "empty_attempts": 2,
                           "distinct_slots_total": 2, "max_slots": 2},
            "three_or_more": {"bursts": 1, "ready": 3, "attempts": 3, "empty_attempts": 0,
                              "distinct_slots_total": 3, "max_slots": 3}})
        self.assertEqual(windows["240-360"]["worker_polls"]["ready_bursts"]["one_or_two"]["bursts"], 0)
        both = windows["120-360"]["worker_polls"]["ready_bursts"]["one_or_two"]
        self.assertEqual((both["bursts"], both["distinct_slots_total"], both["max_slots"]), (2, 3, 2))

    def test_empty_polls_use_committed_depth_at_lock_start_and_scheduler_entry(self):
        # At +200 us the only ready task's lease commits. The last poll
        # commits exactly at the wave boundary and belongs to the next wave.
        rows = self.poll_marks([(40, 1, 3), (195, 1, 5), (290, 1, 1), (119_999_980, 1, 1)])
        write_json(self.root / "marks.json", rows)
        windows = self.report()["windows"]
        one = {"count": 1, "hold_us": 19, "pre_selection_us": 9}
        self.assertEqual(windows["120-240"]["worker_polls"]["empty_by_queue"], {
            "already_empty": one,
            "drained_before_selection": {"count": 1, "hold_us": 15, "pre_selection_us": 5},
            "ready_at_selection": {"count": 1, "hold_us": 17, "pre_selection_us": 7}})
        self.assertEqual(windows["240-360"]["worker_polls"]["empty_by_queue"]["already_empty"], one)

    def test_rejects_partial_invalid_and_misplaced_worker_slots(self):
        for slot in (None, False, True, -1, 0, "1", 1.5, "missing"):
            with self.subTest(slot=slot):
                rows = self.poll_marks([(40, 1, 1)])
                if slot == "missing":
                    del rows[-1]["worker_slot"]
                else:
                    rows[-1]["worker_slot"] = slot
                write_json(self.root / "marks.json", rows)
                with self.assertRaisesRegex(ValueError, "worker slot"):
                    self.report()
        rows = self.poll_marks()
        rows[0]["worker_slot"] = 1
        write_json(self.root / "marks.json", rows)
        with self.assertRaisesRegex(ValueError, "worker slot outside selection"):
            self.report()

    def test_queue_depth_includes_prior_arrivals_but_latency_follows_new_work_through_drain(self):
        rows = []
        for task, ready, claimed, finished in (
                (1, 119, 121, 122), (2, 120, 370, 371), (3, 240, 241, 242),
                (4, 250, 251, 252), (5, 260, 261, 262), (6, 270, 271, 272)):
            done = finished * 1_000_000
            rows.extend(marks(task, ready * 1_000_000 - 50, ready * 1_000_000, claimed * 1_000_000, done))
            rows.append(dict(rows[-1], phase="lock", start_us=done - 100, end_us=done - 80))
        write_json(self.root / "marks.json", rows)
        wave = self.report()["windows"]["120-240"]["worker_queue"]
        self.assertEqual(wave["backlog"]["mean"], 1.008)
        self.assertEqual(wave["backlog"]["peak"], 2)
        self.assertEqual(wave["ready_to_lease"]["count"], 1)
        self.assertEqual(wave["ready_to_lease"]["p95_us"], 250_000_000)
        self.assertEqual(wave["lease_to_success"]["p95_us"], 1_000_000)
        self.assertEqual(wave["ready_to_success"]["p95_us"], 251_000_000)

    def test_older_marks_without_ready_events_do_not_imply_an_empty_queue(self):
        write_json(self.root / "marks.json", [r for r in self.traced_marks() if r["phase"] != "ready"])
        self.assertNotIn("worker_queue", self.report()["windows"]["120-360"])

    def test_a_missing_ready_event_cannot_shorten_the_observed_queue(self):
        rows = self.traced_marks()
        rows.remove(next(r for r in rows if r["phase"] == "ready"))
        write_json(self.root / "marks.json", rows)
        with self.assertRaisesRegex(ValueError, "Incomplete ready-to-completion"):
            self.report()

    def test_shared_wave_allows_compatible_claims_but_requires_terminal_writers(self):
        rows = self.traced_marks()
        claims = {r["xid"] for r in rows if r["phase"] == "selection"}
        for row in rows:
            if row["phase"] == "lock" and row["xid"] in claims:
                row["phase"] = "claim_lock"
        write_json(self.root / "marks.json", rows)
        report = self.report()["windows"]["120-240"]["retention_lock"]
        self.assertEqual(report["by_operation"]["claim"]["compatible_calls"], 5)
        rows[-1]["phase"] = "claim_lock"
        write_json(self.root / "marks.json", rows)
        with self.assertRaisesRegex(ValueError, "compatible claim lock"):
            self.report()

    def test_a_missing_selection_cannot_reclassify_a_claim_as_other(self):
        rows = self.traced_marks()
        rows.remove(next(row for row in rows if row["phase"] == "selection"))
        write_json(self.root / "marks.json", rows)
        with self.assertRaisesRegex(ValueError, "Missing scheduler selection"):
            self.report()

    def test_reversed_exclusive_clock_invalidates_only_intersecting_windows(self):
        rows = self.traced_marks()
        for row in rows:
            if row["phase"] == "selection":
                row["worker_slot"] = 1
        rows.append(dict(phase="lock", xid="early", start_us=25, end_us=20, commit_us=30))
        write_json(self.root / "marks.json", rows)
        windows = self.report()["windows"]
        for name in ("0-120", "0-360"):
            self.assertEqual(set(windows[name]["retention_lock"]), {"unavailable"})
            self.assertNotIn("worker_polls", windows[name])
        self.assertIn("worker_polls", windows["120-360"])
        claims = windows["120-360"]["retention_lock"]["by_operation"]["claim"]
        self.assertEqual(claims["hold"]["count"], 5)

    def test_reversed_initial_capacity_clock_preserves_independent_windows(self):
        rows = self.traced_marks()
        for row in rows:
            if row["phase"] == "selection":
                row.update(initial_capacity_start_us=row["start_us"] - 4, initial_capacity_end_us=row["start_us"])
            else:
                row.update(initial_capacity_start_us=None, initial_capacity_end_us=None)
        first = next(row for row in rows if row["phase"] == "selection")
        first["initial_capacity_end_us"] = first["initial_capacity_start_us"] - 1
        write_json(self.root / "marks.json", rows)
        windows = self.report()["windows"]
        for name in ("0-120", "0-360"):
            self.assertIn("unavailable", windows[name]["retention_lock"])
        claim = windows["120-360"]["retention_lock"]["by_operation"]["claim"]
        self.assertEqual(claim["initial_capacity"]["call"]["count"], 5)

    def test_unlocked_poll_and_cleanup_marks_are_rejected(self):
        for phase in ("selection", "purged", "retired"):
            with self.subTest(phase=phase):
                rows = self.traced_marks()
                rows.append(dict(phase=phase, task=None, xid="missing", commit_us=100))
                write_json(self.root / "marks.json", rows)
                with self.assertRaisesRegex(ValueError, "Missing retention lock"):
                    self.report()

    def test_missing_requested_trace_is_an_error(self):
        write_json(self.root / "resources.json", {"task_probe_sha256": "a" * 64})
        with self.assertRaisesRegex(ValueError, "Missing retention lock trace"):
            self.report()

    def test_incomplete_trace_is_an_error(self):
        write_json(self.root / "marks.json", [])
        with self.assertRaisesRegex(ValueError, "Incomplete admission trace"):
            self.report()

    def test_seed_publisher_time_is_separate_from_refill(self):
        path = self.root / "admission.json"
        initial = driver.read_json(path)
        before = dict(process_start_seconds=100, admission_lock_timeouts=0, contended_lock_attempts=0,
                      verify_seconds=0, publish_seconds=0, coalescing_wait_seconds=0)
        write_json(path, dict(initial, api_before=[before, before],
                              api_after=[dict(before, publish_seconds=i) for i in (3, 4)]))
        report = self.report()
        self.assertEqual([api["operations"]["publish"]["success"]["seconds"]
                          for api in report["initial_stages"]["apis"]], [3, 4])
        self.assertEqual(report["admission_stages"]["summary"]["apis"], [])

    def test_distinct_admission_intervals_exclude_retries_and_hide_identifiers(self):
        report = self.report()
        self.assertNotIn("private-", str(report))
        self.assertEqual(report["refill_retries_503"], 6)
        self.assertEqual(report["windows"]["120-240"]["fresh"], {"lower": 1, "upper": 1})
        self.assertEqual(report["windows"]["240-360"]["fresh"], {"lower": 0, "upper": 1})

    def test_503_responses_use_server_completion_for_crossing_producers(self):
        self.cleanup["refill_decisions"][1]["at_ms"] = 230_000
        path = self.root / "cleanup-processes" / "refill-5.json"
        write_json(path, dict(driver.read_json(path), producer_entered_ms=230_001))
        for i, times in enumerate((["02:21", "02:23", "02:26"], ["03:59.999", "04:00", "06:00.001"])):
            lines = [json.dumps({"time": f"1970-01-01T00:{t}Z", "method": "POST", "status": 503,
                                 "path": "/api/v1/imports", "message": "private-request"}) for t in times]
            (self.root / f"application-{i}.log").write_text("\n".join(lines))
        windows = self.report()["windows"]
        self.assertEqual(windows["120-240"]["refill_503_responses"], 4)
        self.assertEqual(windows["240-360"]["refill_503_responses"], 1)
        self.assertNotIn("private-", str(windows))

    def test_incomplete_logs_cannot_turn_retries_into_zero_refusals(self):
        for i in range(2):
            (self.root / f"application-{i}.log").write_text("unrelated log line")
        self.assertIsNone(self.report()["windows"]["120-240"]["refill_503_responses"])

    def test_only_a_query_entirely_before_the_cut_proves_an_early_retirement(self):
        samples = self.cleanup["physical_occupancy"]
        samples.insert(2, dict(samples[2], started_ms=239_000, completed_ms=240_001))
        self.assertEqual(self.report()["windows"]["120-240"]["retired"], {"lower": 1, "upper": 2})
        samples[2]["completed_ms"] = 240_000
        self.assertEqual(self.report()["windows"]["120-240"]["retired"], {"lower": 2, "upper": 2})

    def test_originals_and_expiry_use_half_open_windows_and_inclusive_steady_cutoff(self):
        report = self.report()
        windows = report["windows"]
        self.assertEqual([windows[key]["original_completed"] for key in ("0-120", "120-240", "240-360")],
                         [2, 0, 1])
        self.assertEqual(windows["120-360"]["original_outstanding"], 1)
        self.assertEqual(windows["120-360"]["expiry"]["receipt"]["eligible"], 2)
        self.assertEqual(report["steady_expiry"]["receipt"]["eligible"], 3)
        self.assertEqual(report["steady_expiry"]["receipt"]["p95_ms"], 43_000)

    def test_refill_completions_exclude_originals_and_use_half_open_windows(self):
        self.cleanup["raw_lifetimes"]["e"]["terminal_at_ms"] = 240_000
        windows = self.report()["windows"]
        self.assertEqual([windows[key]["refill_completed"] for key in ("0-120", "120-240", "240-360")],
                         [0, 0, 1])
        self.assertEqual(windows["120-360"]["refill_completed"], 1)

    def test_refill_can_finish_before_its_batch_is_registered(self):
        self.cleanup["raw_lifetimes"]["f"]["terminal_at_ms"] = 359_999
        self.cleanup["refill_timings"][1]["registered_at_ms"] = 360_001
        self.assertEqual(self.report()["windows"]["240-360"]["refill_completed"], 2)

    def test_unknown_refill_clock_only_affects_windows_after_producer_entry(self):
        self.cleanup["completed"] = False
        self.cleanup["raw_lifetimes"]["f"].update(terminal_at_ms=None, receipt_expires_at_ms=None,
                                                  first_receipt_absence_ms=None, receipt_retirement_observed_ms=None)
        windows = self.report()["windows"]
        self.assertEqual(windows["120-240"]["refill_unknown"], 0)
        self.assertEqual(windows["240-360"]["refill_unknown"], 1)
        self.assertEqual(windows["240-360"]["refill_completed"], 1)

    def test_backlog_counts_prior_deadlines_and_distinguishes_absence_from_verification(self):
        row = self.cleanup["raw_lifetimes"]["private-task"]
        row.update(first_detail_absence_ms=120_000, detail_removal_observed_ms=240_001)
        cuts = self.report()["expiry_backlog_at_s"]
        self.assertEqual(cuts["120"]["detail"], {"awaiting_absence": 0, "awaiting_verification": 1,
                                                "peak_awaiting_absence": 1, "peak_awaiting_verification": 1,
                                                "oldest_unverified_ms": 90_000, "unknown_deadlines": 0})
        self.assertEqual(cuts["240"]["detail"]["oldest_unverified_ms"], 210_000)
        self.assertIsNone(cuts["360"]["detail"]["oldest_unverified_ms"])

    def test_peak_includes_short_backlog_cleared_between_cuts(self):
        self.cleanup["raw_lifetimes"]["private-task"].update(
            first_detail_absence_ms=131_000, detail_removal_observed_ms=132_001)
        self.cleanup["raw_lifetimes"]["b"]["detail_removal_observed_ms"] = 131_001
        cuts = self.report()["expiry_backlog_at_s"]
        # At second 131 the old detail is absent and both await verification.
        self.assertEqual(cuts["240"]["detail"]["peak_awaiting_absence"], 1)
        self.assertEqual(cuts["240"]["detail"]["peak_awaiting_verification"], 2)
        self.assertEqual(cuts["240"]["detail"]["awaiting_verification"], 0)
        self.assertEqual(cuts["360"]["detail"]["peak_awaiting_verification"], 0)

    def test_deadlines_at_cut_are_excluded_and_verification_at_cut_proves_completion(self):
        self.cleanup["raw_lifetimes"]["b"].update(first_receipt_absence_ms=239_999,
                                                  receipt_retirement_observed_ms=240_000)
        cuts = self.report()["expiry_backlog_at_s"]
        self.assertEqual(cuts["120"]["receipt"]["awaiting_verification"], 0)
        self.assertEqual(cuts["240"]["receipt"]["awaiting_verification"], 0)

    def test_missing_verification_and_missing_deadline_are_distinct(self):
        self.cleanup["completed"] = False
        self.cleanup["raw_lifetimes"]["b"]["detail_removal_observed_ms"] = None
        self.cleanup["raw_lifetimes"]["c"]["details_expires_at_ms"] = None
        detail = self.report()["expiry_backlog_at_s"]["360"]["detail"]
        self.assertEqual(detail, {"awaiting_absence": 1, "awaiting_verification": 1,
                                  "peak_awaiting_absence": 1, "peak_awaiting_verification": 1,
                                  "oldest_unverified_ms": 230_000, "unknown_deadlines": 1})

    def test_impossible_first_absence_is_rejected(self):
        for at in (29_999, 31_001):
            with self.subTest(at=at), self.assertRaisesRegex(ValueError, "expiry observation order"):
                self.cleanup["raw_lifetimes"]["private-task"]["first_detail_absence_ms"] = at
                self.report()

    def test_unknown_deadline_is_neither_a_completion_nor_a_proven_retirement(self):
        self.cleanup["completed"] = False
        self.cleanup["raw_lifetimes"]["b"].update(terminal_at_ms=None, receipt_expires_at_ms=None,
                                                  first_receipt_absence_ms=None, receipt_retirement_observed_ms=None)
        report = self.report()
        self.assertFalse(report["full_drain"])
        self.assertEqual(report["windows"]["120-240"]["original_unknown"], 1)
        self.assertIsNone(report["steady_expiry"]["receipt"]["p95_ms"])

    def test_censored_expiry_does_not_become_a_passing_percentile(self):
        self.cleanup["completed"] = False
        self.cleanup["raw_lifetimes"]["b"]["receipt_retirement_observed_ms"] = None
        expiry = self.report()["steady_expiry"]["receipt"]
        self.assertEqual(expiry, {"eligible": 3, "censored": 1, "unknown_deadlines": 0, "p95_ms": None})

    def test_older_producer_may_lack_entry_time_but_registration_is_required(self):
        path = self.root / "cleanup-processes" / "refill-4.json"
        report = driver.read_json(path)
        del report["producer_entered_ms"]
        write_json(path, report)
        self.assertEqual(self.report()["windows"]["120-240"]["fresh"], {"lower": 1, "upper": 1})
        del self.cleanup["refill_timings"]
        with self.assertRaisesRegex(ValueError, "registration"):
            self.report()

    def test_duplicate_admissions_are_rejected(self):
        path = self.root / "cleanup-processes" / "refill-5.json"
        report = driver.read_json(path)
        report["admissions"][0]["task_identity"] = "private-task"
        write_json(path, report)
        with self.assertRaisesRegex(ValueError, "Repeated receipt"):
            self.report()
