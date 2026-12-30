"""Bounded, process-local publisher counters between each producer's two scrapes.

The stages can nest and coalescing waits can overlap. Seconds are cumulative
client or operation time, never a partition of elapsed wall time.
"""

from collections import Counter
from math import isfinite

from integration.corpus import read_json, require


STAGES = ("admission_gather", "admission_session", "admission_publish", "admission_activate")
# Before/after producer scrapes also retain file costs. Keep the periodic
# session sampling format stable so older runs can still be replayed.
FILE_OPERATIONS = ("read", "write", "fsync_file", "fsync_directory")
OPERATIONS = (*STAGES, "admission_open", "session_read", "session_hold",
              "publish", "verify", "encode_sign", "gc", "coalescing_wait", *FILE_OPERATIONS)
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
        return read_counters(source)


def read_counters(source):
    """Apply the same bounds and fixed labels to archived and live scrapes."""
    data = source.read(4 * 1024 * 1024 + 1)
    require(len(data) <= 4 * 1024 * 1024, "Oversized admission scrape")
    sample = {}
    for line in data.decode("utf-8").splitlines():
        name, _, raw = line.partition(" ")
        key = SERIES.get(name)
        if key is not None:
            require(key not in sample, "Duplicate admission metric")
            sample[key] = float(raw)
    validate_histograms(sample)
    return sample


def validate_histograms(sample):
    """Scrapes and their compact replays retain both count and duration."""
    for op in OPERATIONS:
        for outcome in OUTCOMES:
            require(((op, outcome, "seconds") in sample) == ((op, outcome, "calls") in sample),
                    "Incomplete admission histogram")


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


def counter_delta(previous, sample):
    """Check one process, allowing a lazy series to appear on first use."""
    for key, value in sample.items():
        require(type(value) in (int, float) and isfinite(value) and value >= 0,
                "Missing or invalid admission counter")
        if key != "started" and not (isinstance(key, tuple) and key[-1] == "seconds"):
            require(int(value) == value, "Invalid admission count")
    require(sample.get("started", 0) > 0 and "timeouts" in sample, "Missing process evidence")
    if previous is None:
        return None
    require(sample["started"] == previous["started"], "Process restarted between samples")
    require(all(k in sample and sample[k] >= v for k, v in previous.items()),
            "Missing or reset admission counter")
    return {k: v - previous.get(k, 0) for k, v in sample.items() if k != "started"}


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
            for i, (a, b) in enumerate(zip(before, after, strict=True)):
                counter_delta(previous[i] if previous else None, a)
                deltas.append(counter_delta(a, b))
            previous = after
        batches.append((start, end, deltas))
    return source, batches


def _admission_retry_mean_ms(group):
    """Successful sessions include the final open. Remove it once per call.

    A scrape can separate the two observations. Check each producer before
    pooling so mismatches across different producers cannot cancel out.
    """
    calls = retry_ns = 0
    for delta in group:
        count = delta.get(("admission_session", "success", "calls"), 0)
        if count != delta.get(("admission_open", "success", "calls"), 0):
            return None
        if count:
            elapsed = delta["admission_session", "success", "seconds"]
            opened = delta["admission_open", "success", "seconds"]
            difference = round((elapsed - opened) * 1_000_000_000)
            if difference < 0:
                return None
            retry_ns += difference
            calls += count
    return round(retry_ns / calls / 1_000_000, 6) if calls else None


def counter_totals(group, source):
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
            "admission_retry_mean_ms": _admission_retry_mean_ms(group),
            "operations": operations, "admission_timeouts": int(total["timeouts"]),
            "lock_attempts": {k: int(total[k]) for k in LOCKS if raw or k in total}}


def _window(source, batches, start, end):
    complete = [values for a, b, values in batches if start <= a and b <= end]
    crossing = sum(a < end and start < b for a, b, _ in batches) - len(complete)
    return {"complete_batches": len(complete), "crossing_batches": crossing,
            "apis": [counter_totals(group, source) for group in zip(*complete, strict=True)]}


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
