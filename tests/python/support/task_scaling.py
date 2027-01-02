"""Compare task scaling runs with PostgreSQL commit clocks and bounded API counters."""

from bisect import bisect_left, bisect_right
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from itertools import accumulate, chain, pairwise
import json
from statistics import median

from integration.corpus import read_json, require
from integration.scheduling_benchmark import percentile
from support.admission_sessions import admission_sessions
from support.admission_stages import STAGES, admission_stages, refill_stages


def checkpoint_deltas(report):
    """Preserve the native client's scrape boundaries and reject counter resets."""
    before, = report["api_before"]
    after, = report["api_after"]
    require(before["process_start_seconds"] and before["process_start_seconds"] == after["process_start_seconds"],
            "Cannot verify one API process across refill")
    result = {}
    for key in ("verify_seconds", "publish_seconds", "coalescing_wait_seconds",
                "admission_lock_timeouts", "contended_lock_attempts"):
        require(before[key] is not None and after[key] is not None and after[key] >= before[key],
                f"Missing or reset API counter {key}")
        result[key] = round(after[key] - before[key], 6)
    return result


def queue_summary(intervals, start, end):
    """Clip already ready work and the worker tail to the same observation window."""
    changes = defaultdict(int)
    oldest = 0
    for ready, claim in intervals:
        require(ready <= claim, "Claim before readiness")
        left, right = max(start, ready), min(end, claim)
        if left < right:
            changes[left] += 1
            changes[right] -= 1
            oldest = max(oldest, right - ready)
    previous = start
    depth = peak = integral = empty = concurrent = 0
    for at, delta in sorted(changes.items()):
        integral += depth * (at - previous)
        if not depth:
            empty += at - previous
        if depth >= 2:
            concurrent += at - previous
        depth += delta
        peak = max(peak, depth)
        previous = at
    empty += end - previous
    return {"mean": round(integral / (end - start), 3), "peak": peak, "oldest_us": oldest,
            "empty_fraction": round(empty / (end - start), 4),
            "concurrent_fraction": round(concurrent / (end - start), 4)}


def rate(count, elapsed_us):
    require(elapsed_us > 0, "Empty measurement window")
    return round(count * 1_000_000 / elapsed_us, 2)


def _stage_mean_us(row, stage):
    """Mean per successful publisher operation, independent of batch size."""
    apis = row.get("admission_stages", {}).get("apis", [])
    observations = [api["operations"].get(stage, {}).get("success", {}) for api in apis]
    if not observations or any(obs.get("calls") is None for obs in observations):
        return None
    calls = sum(obs["calls"] for obs in observations)
    return round(1_000_000 * sum(obs["seconds"] for obs in observations) / calls, 2) if calls else None


def comparison(baseline, candidate):
    """Keep absolute medians beside deltas, including the one-slot result."""
    def change(a, b):
        return {"before": a, "after": b, "percent": round(100 * (b - a) / a, 2) if a else None}

    def groups(report):
        require(not report.get("failed"), "Cannot compare a failed measurement")
        grouped = defaultdict(list)
        for result in report["results"]:
            overlap = result["overlap"]
            require(overlap["purged"] and overlap["retired"], "Missing cleanup overlap")
            resources = result["resources"]
            limits = tuple((role, r["cpu"], r["memory_bytes"]) for role, r in sorted(resources.items()))
            grouped[result["slots"], result["submitters"]].append((result, limits))
        return grouped

    for key in ("format_version", "postgres_image", "workload", "recipe_sha256", "probe_sha256",
                "scale_sha256", "startup_poll_ms", "seed", "count", "runs", "slots"):
        require(baseline[key] == candidate[key], f"Different measurement setting {key}")
    before, after = groups(baseline), groups(candidate)
    expected = {(slot, clients) for slot in candidate["slots"] for clients in (1, 2)}
    require(before.keys() == after.keys() == expected, "Incomplete measurement matrix")
    fields = {
        "completion_per_s": lambda r: r["completion_per_s"],
        "ready_per_s": lambda r: r["ready_per_s"],
        "paired_per_s": lambda r: r["paired_per_s"],
        "overlap_completion_per_s": lambda r: r["overlap"]["completion_per_s"],
        "overlap_ready_per_s": lambda r: r["overlap"]["ready_per_s"],
        "ready_p95_us": lambda r: r["p95_us"]["ready"],
        "pre_activation_p95_us": lambda r: r["p95_us"]["pre_activation"],
        "activation_p95_us": lambda r: r["p95_us"]["activation"],
        "cpu_us": lambda r: sum(x["usage_us"] for x in r["resources"].values()),
        "wal_bytes": lambda r: r["wal_bytes"],
    }
    changes = []
    for key in sorted(expected):
        for cohort in (before[key], after[key]):
            require(sorted(row["run"] for row, _ in cohort) == list(range(1, candidate["runs"] + 1)),
                    "Incomplete or repeated measurement")
            require(all(limits == before[key][0][1] for _, limits in cohort), "Different resource ceilings")
        delta = {"slots": key[0], "submitters": key[1]}
        for name, field in fields.items():
            a, b = (median(field(row) for row, _ in group) for group in (before[key], after[key]))
            delta[name] = change(a, b)
        for stage in (*STAGES, "admission_open", "session_read", "session_hold", "encode_sign", "gc"):
            samples = [[_stage_mean_us(row, stage) for row, _ in group] for group in (before[key], after[key])]
            if all(None not in group for group in samples):
                delta[stage + "_success_mean_us"] = change(*map(median, samples))
        changes.append(delta)
    return {"baseline": baseline["image"], "candidate": candidate["image"], "medians": changes}


def _union_us(intervals):
    """Measure wall time once even if several transactions overlap."""
    covered = 0
    previous = None
    for left, right in sorted(intervals):
        if previous is not None:
            left = max(previous, left)
        if left < right:
            covered += right - left
            previous = right
    return covered


def claim_occupancy(polls, locks, start, end):
    """Include unsuccessful polls, even those that straddle either boundary."""
    holds = []
    empty = 0
    for poll in polls:
        lock = locks[poll["xid"]]
        require(lock["end_us"] <= poll["start_us"] <= poll["end_us"] <= poll["commit_us"],
                "Incomplete scheduler timing")
        holds.append((max(start, lock["end_us"]), min(end, poll["commit_us"])))
        if poll["task"] is None and start <= poll["commit_us"] <= end:
            empty += 1
    return {"hold_fraction": round(_union_us(holds) / (end - start), 4), "empty_polls": empty}


def _duration_summary(values):
    if not values:
        return None
    return {"count": len(values), "total_us": sum(values), "p50_us": percentile(values, 50),
            "p95_us": percentile(values, 95), "max_us": max(values)}


def _scheduler_work(polls):
    """Report whole calls by commit. Older probes have no work counters."""
    fields = ("task_entries", "task_blocks")
    if not any(key in poll for poll in polls for key in fields):
        return None
    require(all(type(poll.get(key)) is int and poll[key] >= 0 for poll in polls for key in fields),
            "Missing or invalid scheduler work counters")
    require(all(poll["task"] is None or poll["task_entries"] > 0 for poll in polls),
            "Successful selection without task work")

    def distribution(values):
        return {"total": sum(values), "p50": percentile(values, 50),
                "p95": percentile(values, 95), "max": max(values)}

    return {"calls": len(polls), "over_1024_entries": sum(p["task_entries"] > 1024 for p in polls),
            **{key: distribution([p[key] for p in polls]) for key in fields}}


def _retention_operation(rows, acquired, commit):
    """Classify the transaction once, even when cleanup removed several rows."""
    phases = {row["phase"]: row for row in rows}
    require("selection" in phases or phases.keys().isdisjoint(("lease", "fence")),
            "Missing scheduler selection for retention claim")
    if "selection" in phases:
        poll = phases["selection"]
        require("task" in poll and sum(row["phase"] == "selection" for row in rows) == 1
                and type(poll.get("start_us")) is type(poll.get("end_us")) is int
                and acquired <= poll["start_us"] <= poll["end_us"] <= commit, "Invalid retention poll")
        if poll["task"] is None:
            require("lease" not in phases and "fence" not in phases, "Lease on an empty poll")
            return "empty_poll", {}
        lease, fence = phases.get("lease", {}), phases.get("fence", {})
        require(sum(row["phase"] in ("lease", "fence") for row in rows) == 2
                and lease.get("task") == fence.get("task") == poll["task"]
                and type(lease.get("end_us")) is type(fence.get("start_us")) is type(fence.get("end_us")) is int
                and poll["end_us"] <= lease["end_us"] <= fence["start_us"] <= fence["end_us"] <= commit,
                "Incomplete retention claim")
        return "claim", {
            "pre_selection": poll["start_us"] - acquired,
            "selection": poll["end_us"] - poll["start_us"],
            "lease_update": lease["end_us"] - poll["end_us"],
            "pre_fence": fence["start_us"] - lease["end_us"],
            "fence": fence["end_us"] - fence["start_us"],
            "post_fence": commit - fence["end_us"],
        }
    terminal = [row for row in rows if row["phase"] in ("succeeded", "failed", "partially_succeeded", "cancelled")]
    if terminal:
        # Older probes recorded only the commit clock.
        if len(terminal) == 1 and (at := terminal[0].get("end_us")) is not None:
            require(type(at) is int and acquired <= at <= commit, "Invalid terminal transition clock")
            return "completion", {"pre_terminal": at - acquired, "post_terminal": commit - at}
        return "completion", {}
    if "prepared" in phases:
        # In the protected workload, receipt admission re-acquires the lock
        # after the task insert. Only split an unambiguous second call.
        locks = [row for row in rows if row["phase"] == "lock"]
        if len(locks) == 2:
            nested = max(locks, key=lambda r: (r["start_us"], r["end_us"]))
            require(acquired <= nested["start_us"], "Overlapping retention lock calls")
            before = {"pre_relock": nested["start_us"] - acquired}
            if "task_insert" in phases:
                insert = phases["task_insert"]
                require(sum(row["phase"] == "task_insert" for row in rows) == 1
                        and type(insert.get("start_us")) is type(insert.get("end_us")) is int
                        and acquired <= insert["start_us"] <= insert["end_us"] <= nested["start_us"],
                        "Invalid admission insert timing")
                before = {
                    "pre_insert": insert["start_us"] - acquired,
                    "task_insert": insert["end_us"] - insert["start_us"],
                    "pre_receipt": nested["start_us"] - insert["end_us"],
                }
            return "admission", {
                **before,
                "relock": nested["end_us"] - nested["start_us"],
                "post_relock": commit - nested["end_us"],
            }
        return "admission", {}
    if "purged" in phases or "retired" in phases:
        return "cleanup", {}
    return "other", {}


class _ReversedLockClock(ValueError):
    """A wall-clock step prevents timing a lock in this window."""


def _retention_locks(rows):
    """A compatible lock may guard a poll or a lease, never a receipt change."""
    locks = [row for row in rows if row["phase"] in ("lock", "claim_lock")]
    compatible = {row["xid"] for row in locks if row["phase"] == "claim_lock"}
    if compatible:
        require(all(row["phase"] in ("claim_lock", "selection", "lease", "fence")
                    for row in rows if row["xid"] in compatible),
                "Unexpected transition or mixed lock modes under a compatible claim lock")
    return locks


def retention_lock_summary(marks, start_us, end_us):
    summary, _ = _retention_lock_window(_retention_transactions(marks), start_us, end_us)
    return summary


def _retention_transactions(marks):
    """Check the probe shape once across the capture, including polls outside timed windows."""
    transactions = defaultdict(list)
    has_capacity = legacy_selection = False
    for row in marks:
        require(type(row.get("xid")) in (str, int) and type(row.get("commit_us")) is int,
                "Missing retention transaction or commit clock")
        has_start = "initial_capacity_start_us" in row
        has_end = "initial_capacity_end_us" in row
        require(has_start == has_end, "Incomplete initial capacity clocks")
        if has_start:
            has_capacity = True
            start, end = row["initial_capacity_start_us"], row["initial_capacity_end_us"]
            if row["phase"] == "selection":
                require(type(start) is type(end) is int, "Missing or invalid initial capacity clocks")
            else:
                require(start is None and end is None, "Unexpected initial capacity clocks outside selection")
        elif row["phase"] == "selection":
            legacy_selection = True
        transactions[row["xid"]].append(row)
    require(not (has_capacity and legacy_selection), "Missing initial capacity clocks on some selections")
    return transactions.values()


def _initial_capacity(attempts, start_us, end_us):
    """Time the first capacity call separately from the scheduler's re-acquisition."""
    samples = defaultdict(list)
    for lock, poll in attempts:
        if "initial_capacity_start_us" not in poll:
            return None  # Legacy trace.
        acquired, commit = lock["end_us"], poll["commit_us"]
        begin, end = poll["initial_capacity_start_us"], poll["initial_capacity_end_us"]
        if begin > end:
            raise _ReversedLockClock("Clock moved backwards during initial capacity lock")
        require(acquired <= begin and end <= poll["start_us"], "Invalid initial capacity timing")
        if start_us <= commit < end_us:
            samples["before_call"].append(begin - acquired)
            samples["call"].append(end - begin)
            samples["after_call_to_selection"].append(poll["start_us"] - end)
            samples["held_through_commit"].append(commit - end)
    return {key: _duration_summary(values) for key, values in samples.items()}


def _retention_lock_window(transactions, start_us, end_us):
    """Clip holds to [start, end), but time whole operations by commit.

    The headline fraction covers serialized writers. Per-operation time
    sums all transactions, while occupancy fractions count overlapping
    holds only once. Claim spans start at successful scheduler entry,
    excluding the capacity wait that can precede selection.
    """
    require(type(start_us) is type(end_us) is int and start_us < end_us, "Invalid retention lock window")
    timings = {op: defaultdict(list) for op in ("claim", "empty_poll", "completion", "admission", "cleanup", "other")}
    polls = {"claim": [], "empty_poll": []}
    holds = defaultdict(list)
    compatible_us = defaultdict(int)
    compatible_calls = defaultdict(int)
    claim_spans = []
    writer_us = 0
    for rows in transactions:
        locks = _retention_locks(rows)
        if not locks:  # activation_lock is shared and can overlap other readers.
            continue
        commit = locks[0]["commit_us"]
        require(all(r["commit_us"] == commit for r in rows)
                and all(type(r.get("start_us")) is type(r.get("end_us")) is int
                        and max(r["start_us"], r["end_us"]) <= commit for r in locks),
                "Invalid retention lock timing")
        if commit < start_us or all(min(r["start_us"], r["end_us"]) >= end_us for r in locks):
            continue
        if any(r["start_us"] > r["end_us"] for r in locks):
            raise _ReversedLockClock("Retention lock clock moved backwards")
        # The first call owns the lock through commit. Nested calls do not restart it.
        lock = min(locks, key=lambda r: (r["start_us"], r["end_us"]))
        acquired = lock["end_us"]
        op, phases = _retention_operation(rows, acquired, commit)
        left, right = max(start_us, acquired), min(end_us, commit)
        if left < right:
            holds[op].append((left, right))
            if lock["phase"] == "claim_lock":
                compatible_us[op] += right - left
            else:
                writer_us += right - left
            if op == "claim":
                claim_spans.append((max(start_us, acquired + phases["pre_selection"]), right))
        if op in polls:
            # A burst can include a start even when the poll commits after the cutoff.
            polls[op].append((lock, next(row for row in rows if row["phase"] == "selection")))
        if start_us <= commit < end_us:
            if lock["phase"] == "claim_lock":
                compatible_calls[op] += 1
            timings[op]["call"].append(acquired - lock["start_us"])
            timings[op]["hold"].append(commit - acquired)
            for name, duration in phases.items():
                timings[op][name].append(duration)

    window = end_us - start_us
    require(writer_us <= window, "Serialized retention holds exceed the observation window")
    by_operation = {}
    for op, samples in timings.items():
        by_operation[op] = {
            "observed_hold_us": sum(right - left for left, right in holds[op]),
            "hold_fraction": round(_union_us(holds[op]) / window, 4),
            "compatible_hold_us": compatible_us[op], "compatible_calls": compatible_calls[op],
            "call": _duration_summary(samples["call"]), "hold": _duration_summary(samples["hold"]),
            "phases": {k: _duration_summary(v) for k, v in samples.items()
                       if k not in ("call", "hold") and len(v) == len(samples["hold"])},
        }
        if op in polls:
            if capacity := _initial_capacity(polls[op], start_us, end_us):
                by_operation[op]["initial_capacity"] = capacity
            committed = [poll for _, poll in polls[op] if start_us <= poll["commit_us"] < end_us]
            if (work := _scheduler_work(committed)) is not None:
                by_operation[op]["scheduler_work"] = work
    union = _union_us(chain.from_iterable(holds.values()))
    claims = _union_us(claim_spans)
    completions = _union_us(holds["completion"])
    overlap = claims + completions - _union_us(chain(claim_spans, holds["completion"]))
    return {"window_us": window, "observed_hold_us": writer_us, "hold_fraction": round(writer_us / window, 4),
            "by_operation": by_operation,
            "concurrency": {
                "union_hold_us": union, "union_hold_fraction": round(union / window, 4),
                "claim_span_us": claims, "completion_span_us": completions,
                "claim_completion_overlap_us": overlap,
                "claim_completion_overlap_fraction": round(overlap / window, 4),
                "compatible_claim_hold_us": sum(compatible_us.values()),
                "compatible_claim_calls": sum(compatible_calls.values()),
            }}, chain.from_iterable(polls.values())


def _first_locks(rows):
    # A nested re-acquisition is already part of the first lock hold.
    result = {}
    for row in rows:
        require(type(row.get("start_us")) is type(row.get("end_us")) is int
                and row["start_us"] <= row["end_us"] <= row["commit_us"], "Invalid lock timing")
        if row["xid"] not in result or row["start_us"] < result[row["xid"]]["start_us"]:
            result[row["xid"]] = row
    return result


def _transition_lock(event, locks, name):
    lock = locks.get(event["xid"])
    require(lock and type(event.get("start_us")) is int and event["start_us"] <= lock["start_us"]
            and lock["commit_us"] == event["commit_us"], f"Invalid {name} lock timing")
    return lock


def _task_trace(admissions, marks):
    """Match each admission to one complete, ordered execution."""
    require(admissions and all(type(a.get("task_id")) is int for a in admissions), "Missing fresh task")
    tasks = {a["task_id"]: a for a in admissions}
    require(len(tasks) == len(admissions), "Repeated fresh task")
    by_phase = defaultdict(list)
    for mark in marks:
        require(type(mark.get("commit_us")) is int, "Missing transaction commit clock")
        if mark.get("phase") in ("purged", "retired"):
            require(type(mark.get("start_us")) is int and mark["commit_us"] >= mark["start_us"],
                    f"Missing deadline or early {mark['phase']} commit")
        require(type(mark.get("xid")) in (str, int) and type(mark.get("phase")) is str,
                "Missing transaction or phase")
        by_phase[mark["phase"]].append(mark)

    events = {}
    for phase in ("prepared", "ready", "selection", "lease", "fence", "succeeded"):
        events[phase] = {}
        for row in by_phase[phase]:
            if phase == "selection" and "task" in row and row["task"] is None:
                continue
            task = row.get("task")
            require(type(task) is int and task in tasks and task not in events[phase],
                    f"Unexpected or repeated {phase} transition")
            events[phase][task] = row
        require(events[phase].keys() == tasks.keys(), f"Missing {phase} transition")

    locks = _first_locks(_retention_locks(marks))
    for i, chosen in events["selection"].items():
        lease, fence = events["lease"][i], events["fence"][i]
        lock = locks.get(chosen["xid"])
        require(lock and lease["xid"] == fence["xid"] == chosen["xid"]
                and events["prepared"][i]["commit_us"] <= events["ready"][i]["commit_us"]
                <= chosen["commit_us"] <= events["succeeded"][i]["commit_us"]
                and type(chosen.get("start_us")) is type(chosen.get("end_us")) is int
                and type(lease.get("end_us")) is type(fence.get("start_us")) is type(fence.get("end_us")) is int
                and lock["end_us"] <= chosen["start_us"] <= chosen["end_us"]
                <= lease["end_us"] <= fence["start_us"] <= fence["end_us"]
                <= chosen["commit_us"] == lease["commit_us"] == fence["commit_us"] == lock["commit_us"],
                "Incomplete or out-of-order claim")
    return tasks, by_phase, events, locks


def worker_drain(seed, marks, registered_us, processes, slots):
    """Measure a preloaded queue over [p40, p90) of terminal commit clocks.

    All workers must have registered by the start. Credit completions to
    the process that took the lease, including claims before the window.
    Leases include time spent waiting to settle. The separate whole-drain
    rate includes startup skew from the first poll to the final commit.
    """
    require(type(processes) is type(slots) is int and processes > 0 and slots > 0,
            "Invalid worker configuration")
    tasks, by_phase, events, locks = _task_trace(seed, marks)
    require(by_phase.keys().isdisjoint({"purged", "retired"}), "Expiry during worker drain")
    require(by_phase.keys() <= events.keys() | {"lock", "claim_lock", "activation_lock", "task_insert"},
            "Unexpected or unsuccessful worker transition")
    for poll in by_phase["selection"]:
        require(poll["xid"] in locks and type(poll.get("start_us")) is type(poll.get("end_us")) is int
                and locks[poll["xid"]]["end_us"] <= poll["start_us"] <= poll["end_us"] <= poll["commit_us"],
                "Incomplete scheduler timing")
    first = min(row["start_us"] for row in by_phase["selection"])
    require(max(row["commit_us"] for row in by_phase["ready"]) <= first, "Drain began before all tasks were ready")
    commits = [row["commit_us"] for row in by_phase["succeeded"]]
    start, end = percentile(commits, 40), percentile(commits, 90)
    require(type(registered_us) is int and start < end, "Incomplete registration or empty drain window")
    if registered_us > start:
        completed = sum(commit <= registered_us for commit in commits)
        raise ValueError(f"Late worker registration after {completed} of {len(commits)} completions. "
                         "Increase --seed for the entire comparison.")
    # The entire seed was ready before the first poll. Its depth can only
    # decrease, so the last claim gives an exact check even for tiny gaps.
    require(max(row["commit_us"] for row in by_phase["lease"]) >= end, "Ready queue emptied during drain window")

    activation_locks = _first_locks(by_phase["activation_lock"])
    by_process = [0] * processes
    backlog = []
    leases = [[] for _ in range(processes)]
    durations = []
    before_lock = []
    for i in tasks:
        prepared, ready = events["prepared"][i], events["ready"][i]
        _transition_lock(prepared, locks, "admission")
        _transition_lock(ready, activation_locks, "activation")
        require(prepared["commit_us"] <= ready["start_us"], "Invalid activation window")
        lease, done = events["lease"][i], events["succeeded"][i]
        process = lease.get("process")
        require(type(process) is int and 0 <= process < processes, "Unknown worker process")
        claim, finish = lease["commit_us"], done["commit_us"]
        lock = locks.get(done["xid"])
        require(lock and claim <= lock["start_us"] <= lock["end_us"] <= lock["commit_us"] == finish,
                "Missing or invalid completion lock")
        backlog.append((ready["commit_us"], claim))
        leases[process].append((claim, finish))
        if start <= finish < end:
            by_process[process] += 1
            durations.append(finish - claim)
            before_lock.append(lock["start_us"] - claim)
    require(all(by_process), "Worker process without a completion in the drain window")
    last = max(commits)
    require(all(queue_summary(active, first, last)["peak"] <= slots for active in leases),
            "More active leases than slots in one worker process")
    active = queue_summary((interval for group in leases for interval in group), start, end)
    completed = sum(by_process)
    return {"start_us": start, "end_us": end, "completed": completed,
            "completed_per_s": rate(completed, end - start), "by_process": by_process,
            "leases": active, "backlog": queue_summary(backlog, start, end),
            "active_lease_us": _duration_summary(durations),
            "claim_to_completion_lock": _duration_summary(before_lock),
            "retention_lock": retention_lock_summary(marks, start, end),
            "whole_drain_per_s": rate(len(tasks), last - first)}


def summarize(seed, refill, marks, reads):
    admissions = seed + refill
    tasks, by_phase, events, locks = _task_trace(admissions, marks)
    prepared, ready = events["prepared"], events["ready"]
    selection, leases, fences, finished = events["selection"], events["lease"], events["fence"], events["succeeded"]

    replacements = {a["task_id"] for a in refill}
    producer_start = min(prepared[i]["start_us"] for i in replacements)
    producer_end = max(ready[i]["commit_us"] for i in replacements)
    worker_start = min(row["start_us"] for row in selection.values())
    worker_end = max(row["commit_us"] for row in finished.values())
    start, end = max(producer_start, worker_start), min(producer_end, worker_end)
    require(start < end, "No overlap between workers and admission")

    def during(rows):
        return sum(start <= row["commit_us"] <= end for row in rows)

    activation_locks = _first_locks(by_phase["activation_lock"])
    timings = defaultdict(list)
    waits = defaultdict(list)
    starts = defaultdict(int)
    intervals = []
    lease_intervals = []
    before_completion_lock = []
    for i, task in tasks.items():
        queued = ready[i]["commit_us"]
        chosen, lease, fence = selection[i], leases[i], fences[i]
        lock = locks[chosen["xid"]]
        claim = chosen["commit_us"]
        timings["claim_lock_call"].append(lock["end_us"] - lock["start_us"])
        timings["claim_lock_hold"].append(claim - lock["end_us"])
        timings["selection"].append(chosen["end_us"] - chosen["start_us"])
        timings["capacity_wait"].append(chosen["capacity_wait_us"])
        timings["lease_update"].append(lease["end_us"] - chosen["end_us"])
        timings["execution_fence"].append(fence["end_us"] - fence["start_us"])
        intervals.append((queued, claim))
        done = finished[i]
        lease_intervals.append((claim, done["commit_us"]))
        completion_lock = locks.get(done.get("xid"))
        if completion_lock is not None and claim < done["commit_us"]:
            require(claim <= completion_lock["start_us"] <= completion_lock["end_us"]
                    <= completion_lock["commit_us"] == done["commit_us"], "Invalid completion lock timing")
            before_completion_lock.append(completion_lock["start_us"] - claim)
        if i in replacements:
            group = f'{prepared[i]["kind"]}_p{task["principal_index"]}'
            waits[group].append(claim - queued)
            starts[group] += start <= claim <= end
    for i in replacements:
        for name, event, lookup in (("admission", prepared[i], locks), ("activation", ready[i], activation_locks)):
            lock = _transition_lock(event, lookup, name)
            timings[name + "_lock_call"].append(lock["end_us"] - lock["start_us"])
            timings[name + "_lock_hold"].append(lock["commit_us"] - lock["end_us"])
        require(prepared[i]["commit_us"] <= ready[i]["start_us"], "Invalid activation window")
        timings["ready"].append(ready[i]["commit_us"] - prepared[i]["commit_us"])
        timings["pre_activation"].append(ready[i]["start_us"] - prepared[i]["commit_us"])
        timings["activation"].append(ready[i]["commit_us"] - ready[i]["start_us"])

    completions = during(finished.values())
    arrivals = during(ready[i] for i in replacements)
    require(completions and arrivals, "No committed work in overlap")
    # Only ordinary work is submitted here. Without worker identities, adjacent
    # finish/claim commits measure an idle gap only when no leases overlap.
    peak = queue_summary(lease_intervals, worker_start, worker_end)["peak"]
    gaps = []
    if peak == 1 and all(claim < done for claim, done in lease_intervals):
        gaps = [claim - done for (_, done), (claim, _) in pairwise(sorted(lease_intervals))]
    return {
        "paired_per_s": rate(len(replacements), max(worker_end, producer_end) - min(worker_start, producer_start)),
        "worker_us": worker_end - worker_start,
        "worker_timing": {
            "peak_ordinary_leases": peak,
            "unfinished_after_last_ready": sum(done > producer_end for _, done in lease_intervals),
            "drain_us": worker_end - producer_end,
            "claim_to_completion_lock": (_duration_summary(before_completion_lock)
                                         if len(before_completion_lock) == len(tasks) else None),
            "completion_to_next_claim": _duration_summary(gaps),
        },
        "refill_us": producer_end - producer_start,
        "refill_offset_us": producer_start - worker_start,
        "pending_protection": queue_summary(
            ((prepared[i]["commit_us"], ready[i]["commit_us"]) for i in replacements),
            producer_start, producer_end),
        "seed_unfinished_at_refill": sum(finished[a["task_id"]]["commit_us"] > producer_start for a in seed),
        "completion_per_s": rate(len(tasks), worker_end - worker_start),
        "ready_per_s": rate(len(refill), producer_end - producer_start),
        "overlap": {"us": end - start, "completions": completions, "replacements": arrivals,
                    "completion_per_s": rate(completions, end - start),
                    "ready_per_s": rate(arrivals, end - start),
                    "purged": during(by_phase["purged"]), "retired": during(by_phase["retired"]),
                    "claim": claim_occupancy(by_phase["selection"], locks, start, end),
                    "retention_lock": retention_lock_summary(marks, start, end),
                    "queue": queue_summary(intervals, start, end)},
        "p95_us": {name: percentile(values, 95) for name, values in {**timings, **reads}.items()},
        "reads": {name: len(values) for name, values in reads.items()},
        "fresh_http_p95_ms": percentile([a["admission_ms"] for a in refill], 95),
        "retries_503": sum(a["unavailable_attempts"] for a in admissions),
        "duplicate_checks": sum(a["duplicate_ms"] is not None for a in admissions),
        "conflict_checks": sum(a["conflict_ms"] is not None for a in admissions),
        "claim": claim_occupancy(by_phase["selection"], locks, worker_start, worker_end),
        "refill_fairness": {key: {"starts": len(values), "overlap_starts": starts[key],
                                  "wait_p95_us": percentile(values, 95), "wait_max_us": max(values)}
                            for key, values in sorted(waits.items())},
    }


def _wave_inputs(root, cleanup):
    """Join the observer to successful, distinct admissions without counting HTTP retries."""
    initial = read_json(root / "admission.json")
    target = initial["requested"]
    require(1 <= target <= 10_000 and initial["origins"] in (1, 2) and initial["cohort"] == cleanup["cohort"],
            "Mismatched initial cohort")

    def identities(report, expected):
        rows = report["admissions"]
        ids = {row["task_identity"] for row in rows}
        require(len(ids) == len(rows) == expected == report["requested"] == report["completed"]
                and not report["failures"] and report["origins"] == initial["origins"]
                and all(isinstance(key, str) and key for key in ids), "Invalid admission evidence")
        return ids

    original = identities(initial, target)
    arrivals = {}
    retries = 0
    require("refill_timings" in cleanup, "This run lacks producer registration timestamps")
    timings = {row["pass"]: row["registered_at_ms"] for row in cleanup["refill_timings"]}
    require(len(timings) == len(cleanup["refill_timings"]), "Repeated producer registration")
    previous = cleanup["steady_started_ms"]
    for decision in cleanup["refill_decisions"]:
        number, count = decision["pass"], decision["requested"]
        require(type(number) is int and number >= 0 and number in timings and 1 <= count <= 1000
                and decision["registered_tasks"] == target + len(arrivals)
                and decision["observed_receipts"] + count <= decision["target"] == target
                and decision["registered_tasks"] + count <= 60_000, "Invalid refill decision")
        report = read_json(root / "cleanup-processes" / f"refill-{number}.json")
        entered, registered = report.get("producer_entered_ms", decision["at_ms"]), timings.pop(number)
        require(previous <= decision["at_ms"] <= entered <= registered, "Invalid producer timing")
        previous = registered
        batch = identities(report, count)
        require(batch.isdisjoint(original) and batch.isdisjoint(arrivals), "Repeated receipt generation")
        # The producer never reports individual arrival times. Registration is
        # rounded down, and an earlier terminal clock also proves admission.
        for key in batch:
            terminal = cleanup["raw_lifetimes"].get(key, {}).get("terminal_at_ms")
            upper = registered if terminal is None else min(terminal, registered)
            require(entered <= upper, "Terminal clock predates producer")
            arrivals[key] = (entered, upper + 1)
        retries += sum(row["unavailable_attempts"] for row in report["admissions"])
    require(not timings and len(original) + len(arrivals) == cleanup["count"]
            and original | arrivals.keys() == cleanup["raw_lifetimes"].keys(), "Incomplete cohort")
    return original, arrivals, retries, initial


def _wave_bounds(events, samples, target, cuts):
    """Bound cumulative physical admissions and retirements strictly before each cut."""
    earliest = [sorted(lo for lo, _ in group) for group in events]
    latest = [sorted(hi for _, hi in group) for group in events]
    lower = {t: [bisect_right(times, t) for times in latest] for t in cuts}
    upper = {t: [bisect_left(times, t) for times in earliest] for t in cuts}
    previous = cuts[0]
    for sample in samples:
        start, end = sample["started_ms"], sample["completed_ms"]
        count, registered = sample["receipts"], sample["registered_tasks"]
        require(previous <= start + 1 <= end and sample["target"] == target
                and 0 <= count <= target <= registered <= target + len(events[0]),
                "Invalid physical occupancy sample")
        previous = end
        # At a snapshot, all admissions including the seed equal physical
        # receipts plus retirements. During a refill there can also be
        # unregistered admissions. Never place a straddling query on one side.
        low = max(registered, target + bisect_right(latest[0], start),
                  count + bisect_right(latest[1], start))
        high = min(target + bisect_left(earliest[0], end), count + bisect_left(earliest[1], end))
        if not sample["producer_pending"]:
            high = min(high, registered)
        require(low <= high, "Physical receipt count contradicts admission or expiry evidence")
        for cut in cuts:
            for i, offset in enumerate((target, count)):
                if end <= cut:
                    lower[cut][i] = max(lower[cut][i], low - offset)
                elif start >= cut:
                    upper[cut][i] = min(upper[cut][i], high - offset)
    require(all(lower[t][i] <= upper[t][i] for t in cuts for i in (0, 1)), "Inconsistent wave bounds")

    def between(start, end):
        result = {}
        for i, name in enumerate(("fresh", "retired")):
            certain = sum(start <= lo and hi <= end for lo, hi in events[i])
            result[name] = {"lower": max(certain, lower[end][i] - upper[start][i]),
                            "upper": upper[end][i] - lower[start][i]}
            require(result[name]["lower"] <= result[name]["upper"], "Inconsistent flow bounds")
        return result
    return between


def _wave_population(points, target, start, end):
    # The left-held mean is an estimate, never a count at a window boundary.
    spans = [(n, min(end, right) - max(start, left))
             for (left, n), (right, _) in zip(points, points[1:])
             if min(end, right) > max(start, left)]
    mean = sum(n * dt for n, dt in spans) / (end - start)
    return {"mean_receipts": round(mean, 2), "mean_pct": round(100 * mean / target, 3),
            "minimum": min(n for n, _ in spans), "largest_gap_ms": max(dt for _, dt in spans)}


_EXPIRY_FIELDS = (("detail", "details_expires_at_ms", "detail_removal_observed_ms"),
                  ("receipt", "receipt_expires_at_ms", "receipt_retirement_observed_ms"))


def _expiry_backlog(rows, start, cut):
    """Sample every whole second through the cut, including deadlines from earlier windows."""
    samples = range(start + 1000, cut + 1, 1000)
    result = {}
    for name, deadline, verified in _EXPIRY_FIELDS:
        # Record two changes per interval instead of rereading all tasks for
        # each sample. A task contributes exactly while due < sample < observed.
        absence = [0] * (len(samples) + 1)
        verification = [0] * (len(samples) + 1)
        oldest = None
        unknown = 0
        for row in rows:
            due = row[deadline]
            if due is None:
                unknown += not _nonterminal_through(row, cut)
                continue
            if due >= cut:
                continue
            # Observation times are upper bounds. Older observations may
            # only record verification, which also proves absence.
            confirmed = row[verified]
            absent = row.get(f"first_{name}_absence_ms")
            if absent is not None:
                require(due <= absent and (confirmed is None or absent <= confirmed),
                        "Inconsistent expiry observation order")
            first = bisect_right(samples, due)
            for changes, observed in ((absence, confirmed if absent is None else absent),
                                      (verification, confirmed)):
                stop = len(samples) if observed is None else bisect_left(samples, observed)
                if first < stop:
                    changes[first] += 1
                    changes[stop] -= 1
            if confirmed is None or confirmed > cut:
                oldest = max(oldest or 0, cut - due)
        missing = list(accumulate(absence[:-1]))
        unverified = list(accumulate(verification[:-1]))
        result[name] = {"awaiting_absence": missing[-1], "awaiting_verification": unverified[-1],
                        "peak_awaiting_absence": max(missing), "peak_awaiting_verification": max(unverified),
                        "oldest_unverified_ms": oldest, "unknown_deadlines": unknown}
    return result


def _wave_expiry(rows, start, end, *, inclusive=False):
    result = {}
    for name, deadline, verified in _EXPIRY_FIELDS:
        lags = []
        unknown = censored = 0
        for row in rows:
            due = row[deadline]
            if due is None:
                unknown += not _nonterminal_through(row, end)
            elif start <= due < end or (inclusive and due == end):
                if row[verified] is None:
                    censored += 1
                else:
                    require(row[verified] >= due, "Verified removal predates expiry")
                    lags.append(row[verified] - due)
        result[name] = {"eligible": len(lags) + censored, "unknown_deadlines": unknown, "censored": censored,
                        "p95_ms": percentile(lags, 95) if lags and not (unknown or censored) else None}
    return result


def _nonterminal_through(row, end):
    last = row["last_observed_nonterminal_ms"]
    return row["terminal_at_ms"] is None and last is not None and last >= end and last == row["last_observed_ms"]


def _refill_refusals(root, origins, base, retries):
    """Use completion clocks only when both API logs reconcile with native retries."""
    events = []
    for index in range(origins):
        path = root / f"application-{index}.log"
        if not path.is_file():
            return None
        with path.open("r", encoding="utf-8") as source:
            for line in source:
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if (not isinstance(row, dict) or row.get("status") != 503 or row.get("method") != "POST"
                        or row.get("path") != "/api/v1/imports"):
                    continue
                try:
                    at = datetime.fromisoformat(row["time"])
                    ms = (at - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(milliseconds=1)
                except (KeyError, TypeError, ValueError):
                    return None
                if ms >= base:
                    events.append(ms)
    return events if len(events) == retries else None


def _shared_marks(root, count, drained):
    """Reject a missing or incomplete trace instead of reporting zero lock use."""
    path = root / "marks.json"
    resources = root / "resources.json"
    if not path.is_file():
        require(not resources.is_file() or not read_json(resources).get("task_probe_sha256"),
                "Missing retention lock trace")
        return None
    marks = read_json(path)
    locked = {m["xid"] for m in _retention_locks(marks)}
    require(all(m["xid"] in locked for m in marks if m["phase"] not in ("ready", "activation_lock")),
            "Missing retention lock for worker or receipt transaction")
    tasks = set()
    for phases in (("prepared",), ("lease",), ("succeeded", "failed", "partially_succeeded", "cancelled")):
        rows = [m for m in marks if m["phase"] in phases]
        ids = {m["task"] for m in rows}
        if "prepared" in phases:
            require(len(rows) == len(ids) == count and None not in ids, "Incomplete admission trace")
            tasks = ids
        else:
            require(ids <= tasks and (not drained or ids == tasks), "Incomplete worker trace")
    return marks


def _shared_worker_times(marks, count):
    """Match one activation, lease and successful commit per task after a full drain."""
    times = {"ready": {}, "lease": {}, "succeeded": {}}
    for row in marks:
        if row["phase"] not in times:
            continue
        events = times[row["phase"]]
        if row["task"] in events:
            return None  # A repeated lease cannot be timed as a single execution.
        events[row["task"]] = row["commit_us"]
    ready, leased, done = times["ready"], times["lease"], times["succeeded"]
    if not ready or len(done) != count:
        return None  # Older probes and mixed outcomes lack a complete success cohort.
    require(ready.keys() == leased.keys() == done.keys(), "Incomplete ready-to-completion trace")
    intervals = [(ready[i], leased[i], done[i]) for i in ready]
    require(all(type(t) is int for interval in intervals for t in interval)
            and all(start <= claim <= end for start, claim, end in intervals), "Invalid worker commit order")
    return intervals


def _shared_worker_queue(intervals, start, end):
    # Queue depth includes carry-in. Follow every task that became ready
    # in this window through its actual completion, even after the cutoff.
    cohort = [(r, c, t) for r, c, t in intervals if start <= r < end]
    return {"backlog": queue_summary(((r, c) for r, c, _ in intervals), start, end),
            "ready_to_lease": _duration_summary([c - r for r, c, _ in cohort]),
            "lease_to_success": _duration_summary([t - c for _, c, t in cohort]),
            "ready_to_success": _duration_summary([t - r for r, _, t in cohort])}


def _shared_poll_clocks(marks, intervals):
    if not marks or not any("worker_slot" in row for row in marks):
        return None  # Legacy probe.
    for row in marks:
        slot = row.get("worker_slot")
        if row["phase"] == "selection":
            require(type(slot) is int and slot > 0, "Missing or invalid worker slot")
        else:
            require(slot is None, "Unexpected worker slot outside selection")
    if not intervals:
        return None
    return sorted(r for r, _, _ in intervals), sorted(c for _, c, _ in intervals)


_BURST_GAP_US = 10_000


def _ready_bursts(ready):
    # Group before clipping so a boundary never splits a burst into small ones.
    first = 0
    for i in range(1, len(ready) + 1):
        if i == len(ready) or ready[i] - ready[i - 1] > _BURST_GAP_US:
            yield ready[first], ready[i - 1] + _BURST_GAP_US, i - first
            first = i


def _worker_poll_summary(attempts, ready, leased, start, end):
    """Count starts in complete bursts and whole empty polls by commit.

    The committed queue includes carry-in and work another worker may be
    claiming. Its depth does not establish what the scheduler could select.
    """
    def has_ready(at):
        return bisect_right(ready, at) > bisect_right(leased, at)

    empty = {key: {"count": 0, "hold_us": 0, "pre_selection_us": 0}
             for key in ("already_empty", "drained_before_selection", "ready_at_selection")}
    starts = []
    for lock, poll in attempts:
        began, selected = lock["start_us"], poll["start_us"]
        starts.append((began, poll["worker_slot"], poll["task"] is None))
        if poll["task"] is not None or not start <= poll["commit_us"] < end:
            continue
        if has_ready(selected):
            kind = "ready_at_selection"
        elif has_ready(began):
            kind = "drained_before_selection"
        else:
            kind = "already_empty"
        empty[kind]["count"] += 1
        empty[kind]["hold_us"] += poll["commit_us"] - lock["end_us"]
        empty[kind]["pre_selection_us"] += selected - lock["end_us"]

    starts.sort()
    bursts = {key: {"bursts": 0, "ready": 0, "attempts": 0, "empty_attempts": 0,
                    "distinct_slots_total": 0, "max_slots": 0}
              for key in ("one_or_two", "three_or_more")}
    for first, stop, count in _ready_bursts(ready):
        if first < start or stop > end:
            continue
        group = starts[bisect_left(starts, (first,)):bisect_left(starts, (stop,))]
        slots = len({slot for _, slot, _ in group})
        bucket = bursts["one_or_two" if count <= 2 else "three_or_more"]
        bucket["bursts"] += 1
        bucket["ready"] += count
        bucket["attempts"] += len(group)
        bucket["empty_attempts"] += sum(idle for _, _, idle in group)
        bucket["distinct_slots_total"] += slots
        bucket["max_slots"] = max(bucket["max_slots"], slots)
    return {"burst_gap_us": _BURST_GAP_US, "ready_bursts": bursts, "empty_by_queue": empty}


def shared_waves(root):
    """Analyze an isolated run-N directory with aligned database, producer and observer clocks.

    Windows include the start and exclude the end. UUIDs are used only for local
    joins. A missing expiry clock never implies that a receipt stayed resident.
    """
    cleanup = read_json(root / "cleanup.json")
    base = cleanup["steady_started_ms"]
    cuts = [base + offset for offset in (0, 120_000, 240_000, 360_000)]
    samples = cleanup["physical_occupancy"]
    require(cleanup["phase"] == "steady_refill_and_drain" and cleanup["steady_seconds"] == 360
            and cleanup["steady_until_ms"] == cuts[-1] and samples, "Expected 360 seconds of physical samples")
    original, arrivals, retries, initial = _wave_inputs(root, cleanup)
    refusals = _refill_refusals(root, initial["origins"], base, retries)
    target = len(original)
    lifetimes = cleanup["raw_lifetimes"]
    rows = lifetimes.values()
    require(type(cleanup["completed"]) is bool and (not cleanup["completed"] or all(
        row["detail_removal_observed_ms"] is not None and row["receipt_retirement_observed_ms"] is not None
        for row in rows)), "Inconsistent drain evidence")
    # Expiry permits retirement, and first physical absence proves that it
    # happened. A later administrator verification can only widen this gap.
    retired = []
    for key, row in lifetimes.items():
        earliest = row["receipt_expires_at_ms"]
        if earliest is None:
            # Without a deadline an initial receipt could have disappeared
            # before the observer started. A refill must at least have begun.
            earliest = arrivals[key][0] if key in arrivals else 0
        latest = row["first_receipt_absence_ms"] or row["receipt_retirement_observed_ms"] or float("inf")
        require(earliest < latest, "Physical absence before receipt expiry")
        retired.append((earliest, latest))
    bounds = _wave_bounds((arrivals.values(), retired), samples, target, cuts)
    points = [(base, target)] + [(s["completed_ms"], s["receipts"]) for s in samples]
    points.append((cuts[-1], 0))
    marks = _shared_marks(root, len(lifetimes), cleanup["completed"])
    transactions = _retention_transactions(marks) if marks is not None else None
    worker_times = _shared_worker_times(marks, len(lifetimes)) if marks and cleanup["completed"] else None
    poll_clocks = _shared_poll_clocks(marks, worker_times)
    windows = {}
    for a, b in ((0, 1), (1, 2), (2, 3), (1, 3), (0, 3)):
        start, end = cuts[a], cuts[b]
        completed = outstanding = unknown = 0
        for key in original:
            row = lifetimes[key]
            terminal = row["terminal_at_ms"]
            if terminal is not None:
                completed += start <= terminal < end
                outstanding += terminal >= end
            elif _nonterminal_through(row, end):
                outstanding += 1
            else:
                unknown += 1
        refill_completed = refill_unknown = 0
        for key, (entered, _) in arrivals.items():
            if entered >= end:
                continue
            row = lifetimes[key]
            terminal = row["terminal_at_ms"]
            if terminal is not None:
                refill_completed += start <= terminal < end
            elif not _nonterminal_through(row, end):
                refill_unknown += 1
        window = windows[f"{120 * a}-{120 * b}"] = {
            **_wave_population(points, target, start, end), **bounds(start, end),
            "refill_503_responses": None if refusals is None else sum(start <= t < end for t in refusals),
            "original_completed": completed, "original_outstanding": outstanding,
            "original_unknown": unknown, "refill_completed": refill_completed, "refill_unknown": refill_unknown,
            "expiry": _wave_expiry(rows, start, end)}
        if worker_times:
            window["worker_queue"] = _shared_worker_queue(worker_times, start * 1000, end * 1000)
        if transactions is not None:
            try:
                window["retention_lock"], attempts = _retention_lock_window(transactions, start * 1000, end * 1000)
            except _ReversedLockClock as error:
                # Refuse the entire affected window. Preserve independent
                # windows, observer counts and drain verification.
                window["retention_lock"] = {"unavailable": str(error)}
            else:
                if poll_clocks:
                    window["worker_polls"] = _worker_poll_summary(attempts, *poll_clocks, start * 1000, end * 1000)
    # The production observer includes deadlines exactly on the steady cutoff.
    return {"format_version": 1, "origins": initial["origins"], "initial": target, "admitted": len(lifetimes),
            "refill_retries_503": retries, "full_drain": cleanup["completed"],
            "initial_stages": admission_stages(initial, root / "metrics"),
            "admission_stages": refill_stages(root, cleanup),
            "admission_sessions": admission_sessions(root, cleanup),
            "expiry_backlog_at_s": {str(i * 120): _expiry_backlog(rows, start, cut)
                                    for i, (start, cut) in enumerate(pairwise(cuts), 1)},
            "steady_expiry": _wave_expiry(rows, base, cuts[-1], inclusive=True), "windows": windows}
