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
        self.assertNotIn("private_value", str(result))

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
