"""Bounded, process-local publisher counters between each producer's two scrapes.

The stages can nest and coalescing waits can overlap. Seconds are cumulative
client or operation time, never a partition of elapsed wall time.
"""

from collections import Counter
from math import isfinite

from integration.corpus import read_json, require


STAGES = ("admission_gather", "admission_session", "admission_publish", "admission_activate")
OPERATIONS = (*STAGES, "publish", "verify", "coalescing_wait")
OUTCOMES = ("success", "failure")
LOCKS = ("acquired", "contended", "failure")
PREFIX = "hubuum_control_checkpoint_"


def _series():
    # Accept only fixed exporter labels, in either order. Do not copy arbitrary
    # label values, process start times, paths or raw scrapes into the report.
    keys = {"hubuum_process_start_time_seconds": "started",
            PREFIX + "admission_timeouts_total": "timeouts"}
    for outcome in LOCKS:
        keys[f'{PREFIX}lock_attempts_total{{outcome="{outcome}"}}'] = outcome
    for op in OPERATIONS:
        for outcome in OUTCOMES:
            a, b = f'operation="{op}"', f'outcome="{outcome}"'
            for labels in (a + "," + b, b + "," + a):
                for suffix, unit in (("sum", "seconds"), ("count", "calls")):
                    name = PREFIX + "operation_duration_seconds_" + suffix
                    keys[f"{name}{{{labels}}}"] = (op, outcome, unit)
    return keys


SERIES = _series()


def _scrape(path):
    with path.open("rb") as source:
        data = source.read(4 * 1024 * 1024 + 1)
    require(len(data) <= 4 * 1024 * 1024, "Oversized admission scrape")
    sample = {}
    for line in data.decode("utf-8").splitlines():
        name, _, raw = line.partition(" ")
        key = SERIES.get(name)
        if key is not None:
            require(key not in sample, "Duplicate admission metric")
            sample[key] = float(raw)
    for op in OPERATIONS:
        for outcome in OUTCOMES:
            require(((op, outcome, "seconds") in sample) == ((op, outcome, "calls") in sample),
                    "Incomplete admission histogram")
    return sample


def _snapshot(row):
    # Archived JSON retained successful durations only, without histograms.
    result = {"started": row["process_start_seconds"], "timeouts": row["admission_lock_timeouts"],
              "contended": row["contended_lock_attempts"]}
    for op in ("publish", "verify", "coalescing_wait"):
        result[op, "success", "seconds"] = row[op + "_seconds"]
    return result


def _samples(report, directory):
    n = report.get("origins", len(report.get("api_before", ())) or 1)
    require(n in (1, 2), "Unexpected number of API origins")
    paths = [[directory / f"{phase}-admission-api-{i}.prom" for i in range(n)]
             for phase in ("before", "after")]
    if any(path.is_file() for group in paths for path in group):
        require(all(path.is_file() for group in paths for path in group), "Incomplete API scrapes")
        samples = [[_scrape(path) for path in group] for group in paths]
        for key, group in zip(("api_before", "api_after"), samples, strict=True):
            if report.get(key):
                require([s.get("started") for s in group] == [s["process_start_seconds"] for s in report[key]],
                        "API scrape does not match the reported origin")
        return "prometheus", samples
    if not report.get("api_before") and not report.get("api_after"):
        return None, []
    require(len(report["api_before"]) == len(report["api_after"]) == n, "Incomplete API snapshots")
    return "snapshot", [[_snapshot(row) for row in report[key]] for key in ("api_before", "api_after")]


def _validate(previous, samples):
    for i, sample in enumerate(samples):
        for key, value in sample.items():
            require(type(value) in (int, float) and isfinite(value) and value >= 0,
                    "Missing or invalid admission counter")
            if key != "started" and not (isinstance(key, tuple) and key[-1] == "seconds"):
                require(int(value) == value, "Invalid admission count")
        require(sample.get("started", 0) > 0 and "timeouts" in sample, "Missing API process evidence")
        if previous:
            require(sample["started"] == previous[i]["started"], "API restarted between samples")
            require(all(k in sample and sample[k] >= v for k, v in previous[i].items()),
                    "Missing or reset admission counter")


def _batches(inputs):
    batches = []
    source = previous = None
    for start, end, report, directory in inputs:
        kind, samples = _samples(report, directory)
        require(not batches or kind == source, "Mixed admission evidence")
        source = kind
        deltas = []
        if samples:
            before, after = samples
            require(not previous or len(previous) == len(before), "API origin count changed")
            _validate(previous, before)
            _validate(before, after)
            for a, b in zip(before, after, strict=True):
                deltas.append({k: v - a.get(k, 0) for k, v in b.items() if k != "started"})
            previous = after
        batches.append((start, end, deltas))
    return source, batches


def _totals(group, source):
    total = Counter()
    for delta in group:
        total.update(delta)
    raw = source == "prometheus"
    operations = {}
    for op in OPERATIONS:
        if any((op, outcome, "seconds") in total for outcome in OUTCOMES):
            operations[op] = {
                outcome: {"calls": int(total[op, outcome, "calls"]) if raw else None,
                          "seconds": round(total[op, outcome, "seconds"], 9)}
                for outcome in OUTCOMES if raw or outcome == "success"}
    return {"admission_stages_available": all(op in operations for op in STAGES),
            "operations": operations, "admission_timeouts": int(total["timeouts"]),
            "lock_attempts": {k: int(total[k]) for k in LOCKS if raw or k in total}}


def _window(source, batches, start, end):
    complete = [values for a, b, values in batches if start <= a and b <= end]
    crossing = sum(a < end and start < b for a, b, _ in batches) - len(complete)
    return {"complete_batches": len(complete), "crossing_batches": crossing,
            "apis": [_totals(group, source) for group in zip(*complete, strict=True)]}


def admission_stages(report, directory):
    """Analyze one native admission run. Keep API results in origin order."""
    source, batches = _batches([(0, 1, report, directory)])
    return {"source": source, **_window(source, batches, 0, 1)}


def refill_stages(root, cleanup):
    """Only sum complete producer batches. A crossing batch is never prorated."""
    base = cleanup["steady_started_ms"]
    registrations = {t["pass"]: t["registered_at_ms"] for t in cleanup["refill_timings"]}
    require(len(registrations) == len(cleanup["refill_timings"]) == len(cleanup["refill_decisions"]),
            "Incomplete producer timing evidence")
    directory = root / "cleanup-processes"

    def inputs():
        previous = base
        for decision in cleanup["refill_decisions"]:
            number = decision["pass"]
            require(type(number) is int and number >= 0 and number in registrations, "Invalid refill pass")
            report = read_json(directory / f"refill-{number}.json")
            start = report.get("producer_entered_ms", decision["at_ms"])
            # Both timestamps round down. Registration at the exact cutoff
            # millisecond cannot prove the producer finished before the cutoff.
            registered = registrations.pop(number)
            require(previous <= decision["at_ms"] <= start <= registered, "Invalid refill clock")
            previous = registered
            yield start, registered + 1, report, directory / f"refill-{number}-metrics"

    source, batches = _batches(inputs())
    windows = {f"{a}-{b}": _window(source, batches, base + a * 1000, base + b * 1000)
               for a, b in ((0, 120), (120, 240), (240, 360), (120, 360), (0, 360))}
    return {"source": source, "summary": _window(source, batches, base, float("inf")), "windows": windows}
