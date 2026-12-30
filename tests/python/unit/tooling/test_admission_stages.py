"""Admission diagnostics must preserve producer boundaries and API identities."""

from pathlib import Path
import tempfile
import unittest

from integration.corpus import write_json
from support.admission_stages import admission_stages, refill_stages


def scrape(directory, phase, api, count, *, start=10, stages=True):
    prefix = "hubuum_control_checkpoint_"
    lines = [f"hubuum_process_start_time_seconds {start + api}",
             f"{prefix}admission_timeouts_total {count}",
             f'{prefix}lock_attempts_total{{outcome="contended"}} {3 * count}']
    names = ["verify", "publish", "coalescing_wait", "private_value"]
    if stages:
        names.extend(("admission_gather", "admission_session", "admission_publish", "admission_activate"))
    for op in names:
        for outcome, multiplier in (("success", 2), ("failure", 1)):
            if not count and outcome == "failure":
                continue
            labels = f'{{outcome="{outcome}",operation="{op}"}}'
            metric = prefix + "operation_duration_seconds_"
            lines.extend((f"{metric}count{labels} {count * multiplier}",
                          f"{metric}sum{labels} {count * multiplier / 10}"))
    path = directory / f"{phase}-admission-api-{api}.prom"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def add_success(path, op, count, seconds):
    metric = "hubuum_control_checkpoint_operation_duration_seconds_"
    labels = f'{{operation="{op}",outcome="success"}}'
    with path.open("a", encoding="utf-8") as target:
        target.write(f"{metric}count{labels} {count}\n{metric}sum{labels} {seconds}\n")


class AdmissionStageTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.directory = self.root / "cleanup-processes"
        self.directory.mkdir()
        self.cleanup = {"steady_started_ms": 100, "refill_decisions": [], "refill_timings": []}

    def batch(self, start, end, count):
        i = len(self.cleanup["refill_decisions"])
        self.cleanup["refill_decisions"].append({"pass": i, "at_ms": start + 100})
        self.cleanup["refill_timings"].append({"pass": i, "registered_at_ms": end + 100})
        write_json(self.directory / f"refill-{i}.json", {"origins": 2, "producer_entered_ms": start + 100})
        path = self.directory / f"refill-{i}-metrics"
        path.mkdir()
        for api in (0, 1):
            # Idle gaps between batches must not be charged to a producer.
            scrape(path, "before", api, i * 100)
            scrape(path, "after", api, i * 100 + count * (api + 1))
        return path

    def test_success_and_failure_count_first_appearance_separately(self):
        scrape(self.root, "before", 0, 0)
        scrape(self.root, "after", 0, 3)
        result = admission_stages({"origins": 1}, self.root)
        api, = result["apis"]
        self.assertTrue(api["admission_stages_available"])
        self.assertEqual(api["operations"]["admission_gather"]["success"], {"calls": 6, "seconds": 0.6})
        self.assertEqual(api["operations"]["coalescing_wait"]["failure"], {"calls": 3, "seconds": 0.3})
        self.assertNotIn("admission_open", api["operations"])
        self.assertIsNone(api["admission_retry_mean_ms"])
        self.assertNotIn("private_value", str(result))

    def test_file_operations_are_reported_independently_of_publication(self):
        before = scrape(self.root, "before", 0, 10)
        after = scrape(self.root, "after", 0, 12)
        for index, name in enumerate(("read", "write", "fsync_file", "fsync_directory"), 1):
            add_success(before, name, 2, 0.5)
            add_success(after, name, 2 + index, 0.5 + index / 10)
        api, = admission_stages({"origins": 1}, self.root)["apis"]
        for index, name in enumerate(("read", "write", "fsync_file", "fsync_directory"), 1):
            with self.subTest(operation=name):
                self.assertEqual(api["operations"][name]["success"], {"calls": index, "seconds": index / 10})

    def test_retry_mean_subtracts_only_final_opens_from_successful_sessions(self):
        before = scrape(self.root, "before", 0, 10)
        after = scrape(self.root, "after", 0, 14)
        add_success(before, "admission_open", 20, 1.2)
        add_success(after, "admission_open", 28, 1.6)
        add_success(after, "session_read", 12, 0.8)
        add_success(after, "session_hold", 11, 2.1)
        api, = admission_stages({"origins": 1}, self.root)["apis"]
        self.assertEqual(api["operations"]["admission_open"]["success"], {"calls": 8, "seconds": 0.4})
        self.assertEqual(api["operations"]["session_read"]["success"], {"calls": 12, "seconds": 0.8})
        self.assertEqual(api["operations"]["session_hold"]["success"], {"calls": 11, "seconds": 2.1})
        self.assertEqual(api["admission_retry_mean_ms"], 50.0)

    def test_zero_retry_time_requires_successes_with_matching_open_deltas(self):
        before = scrape(self.root, "before", 0, 0)
        add_success(before, "admission_open", 0, 0)
        for sessions, opens, duration, expected in ((3, 6, 0.6, 0.0), (0, 0, 0, None),
                                                    (3, 5, 0.4, None), (3, 6, 0.7, None)):
            with self.subTest(sessions=sessions, opens=opens, duration=duration):
                after = scrape(self.root, "after", 0, sessions)
                add_success(after, "admission_open", opens, duration)
                api, = admission_stages({"origins": 1}, self.root)["apis"]
                self.assertEqual(api["admission_retry_mean_ms"], expected)

    def test_weight_by_success_count_and_reject_offsetting_batch_mismatches(self):
        first = self.batch(121_000, 122_000, 1)
        second = self.batch(150_000, 151_000, 2)
        # The first API reports 2 then 4 matching successes. The second
        # reports 4 then 8 sessions but 5 then 7 final opens.
        for api, counts in enumerate(((2, 4), (5, 7))):
            add_success(first / f"after-admission-api-{api}.prom", "admission_open", counts[0], 0.1)
            add_success(second / f"before-admission-api-{api}.prom", "admission_open", 200, 10)
            add_success(second / f"after-admission-api-{api}.prom", "admission_open", 200 + counts[1], 10.1)
        window = refill_stages(self.root, self.cleanup)["windows"]["120-240"]
        self.assertEqual([api["admission_retry_mean_ms"] for api in window["apis"]], [66.666667, None])

    def test_old_scrapes_do_not_imply_zero_duration_for_new_stages(self):
        scrape(self.root, "before", 0, 10, stages=False)
        scrape(self.root, "after", 0, 14, stages=False)
        api, = admission_stages({"origins": 1}, self.root)["apis"]
        self.assertFalse(api["admission_stages_available"])
        self.assertNotIn("admission_gather", api["operations"])
        self.assertEqual(api["operations"]["verify"]["success"], {"calls": 8, "seconds": 0.8})

    def test_only_fully_contained_producers_count_at_each_api(self):
        self.batch(110_000, 120_000, 5)
        self.batch(120_001, 239_999, 3)
        self.batch(240_000, 280_000, 2)
        self.batch(350_000, 360_000, 1)
        report = refill_stages(self.root, self.cleanup)
        first = report["windows"]["120-240"]
        self.assertEqual((first["complete_batches"], first["crossing_batches"]), (1, 1))
        self.assertEqual([a["admission_timeouts"] for a in first["apis"]], [3, 6])
        self.assertEqual([a["lock_attempts"]["contended"] for a in first["apis"]], [9, 18])
        self.assertEqual(report["windows"]["0-360"]["complete_batches"], 3)
        self.assertEqual(report["summary"]["complete_batches"], 4)
        self.assertEqual([a["admission_timeouts"] for a in report["summary"]["apis"]], [11, 22])

    def test_process_change_between_batches_is_rejected_even_on_second_api(self):
        self.batch(10, 20, 1)
        later = self.batch(30, 40, 1)
        scrape(later, "before", 1, 100, start=12)
        scrape(later, "after", 1, 102, start=12)
        with self.assertRaisesRegex(ValueError, "restarted"):
            refill_stages(self.root, self.cleanup)

    def test_raw_scrapes_must_match_native_origin_order(self):
        directory = self.batch(10, 20, 1)
        swapped = [{"process_start_seconds": 11}, {"process_start_seconds": 10}]
        with self.assertRaisesRegex(ValueError, "origin"):
            admission_stages({"origins": 2, "api_before": swapped, "api_after": swapped}, directory)

    def test_missing_or_invalid_evidence_is_not_silently_averaged(self):
        scrape(self.root, "before", 0, 10)
        for invalid in ("missing", "reset", "disappeared", "nonfinite"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                if invalid == "reset":
                    scrape(self.root, "after", 0, 9)
                if invalid == "disappeared":
                    scrape(self.root, "after", 0, 12, stages=False)
                if invalid == "nonfinite":
                    scrape(self.root, "after", 0, float("inf"))
                admission_stages({"origins": 1}, self.root)

    def test_json_only_archives_retain_measured_fields(self):
        before = dict(process_start_seconds=12, admission_lock_timeouts=3, contended_lock_attempts=5,
                      verify_seconds=5, publish_seconds=1, coalescing_wait_seconds=45)
        report = {"api_before": [before], "api_after": [dict(before, coalescing_wait_seconds=72)]}
        result = admission_stages(report, self.root)
        self.assertEqual(result["source"], "snapshot")
        self.assertEqual(result["apis"][0]["operations"]["coalescing_wait"],
                         {"success": {"calls": None, "seconds": 27}})

    def test_no_archived_metrics_leave_diagnostics_unavailable(self):
        result = admission_stages({"origins": 1}, self.root)
        self.assertIsNone(result["source"])
        self.assertEqual(result["apis"], [])
