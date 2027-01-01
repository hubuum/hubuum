"""Opt-in session sampling for two APIs and a declared number of worker processes."""

from collections import Counter
from contextlib import closing
from datetime import UTC, datetime, timedelta
from http.client import HTTPConnection
import json
import threading
import time
from urllib.parse import urlsplit

from integration.corpus import read_json, require, write_json
from integration.scheduling_benchmark import percentile
from support.admission_stages import FILE_OPERATIONS, SERIES, counter_delta, counter_totals, read_counters, validate_histograms


API_ROLES = ("api-0", "api-1")
WORKER_PROCESS_COUNTS = (1, 2, 4, 8)
DEFAULT_WORKER_PROCESSES = 2
FILE = "admission-sessions.json"
INTERVAL_MS = 3000
MAX_ROUNDS = 140  # Cover the 360 s observation and startup, without following a long drain.
FIELDS = tuple(key for key in dict.fromkeys(SERIES.values())
               if not isinstance(key, tuple) or key[0] not in FILE_OPERATIONS)
COLUMNS = ["started_ms", "completed_ms", *(".".join(k) if isinstance(k, tuple) else k for k in FIELDS)]


def _target(origin):
    url = urlsplit(origin)
    require(url.scheme == "http" and url.hostname and url.username is None and url.password is None
            and url.path in ("", "/") and not url.query and not url.fragment, "Expected a bare HTTP origin")
    return url.hostname, url.port or 80


def _fetch(target):
    # Connect directly to the fixture. Never follow a redirect or send a token.
    with closing(HTTPConnection(*target, timeout=5)) as connection:
        connection.request("GET", "/metrics")
        with connection.getresponse() as response:
            require(response.status == 200, "Metrics endpoint unavailable")
            return read_counters(response)


def _worker_roles(processes):
    require(type(processes) is int and processes in WORKER_PROCESS_COUNTS, "Invalid worker process count")
    return tuple(f"worker-{i}" for i in range(processes))


class SessionSampler:
    def __init__(self, origins, root, worker_processes=DEFAULT_WORKER_PROCESSES):
        roles = API_ROLES + _worker_roles(worker_processes)
        require(set(origins) == set(roles), "Expected two API origins and all declared workers")
        self.targets = {role: _target(origins[role]) for role in roles}
        require(len(set(self.targets.values())) == len(roles), "Repeated session sampling origin")
        self.path = root / FILE
        self.samples = {role: [] for role in roles}
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._sample, daemon=True)
        self.error = None

    def _sample(self):
        previous = {}
        for _ in range(MAX_ROUNDS):
            for role, target in self.targets.items():
                start = time.time_ns() // 1_000_000
                try:
                    sample = _fetch(target)
                except Exception as error:
                    self.error = f"Session scrape failed for {role} ({type(error).__name__})"
                    return
                end = time.time_ns() // 1_000_000 + 1
                try:
                    counter_delta(previous.get(role), sample)
                    rows = self.samples[role]
                    require(start < end and (not rows or rows[-1][1] <= start), "Invalid scrape clock")
                except ValueError as error:
                    self.error = f"{role} {error}"
                    return
                previous[role] = sample
                rows.append([start, end, *(sample.get(k) for k in FIELDS)])
                # Each scrape refreshes database gauges. Stagger them and never
                # catch up with a burst when a response is slow.
                if self.stop.wait(INTERVAL_MS / 1000 / len(self.targets)):
                    return

    def __enter__(self):
        require(not self.path.exists(), "Session evidence already exists")
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join(timeout=10)
        if self.thread.is_alive():
            self.error = "Session sampling did not stop"
        evidence = ({"error": self.error} if self.error else
                    {"columns": COLUMNS, "roles": self.samples, "minimum_interval_ms": INTERVAL_MS})
        write_json(self.path, evidence, compact=True)
        if self.error:
            raise RuntimeError(self.error)


def _intervals(rows):
    require(2 <= len(rows) <= MAX_ROUNDS, "Missing or excessive session samples")
    previous = None
    for start, end, *values in rows:
        require(type(start) is type(end) is int and start < end, "Invalid scrape clock")
        sample = {k: v for k, v in zip(FIELDS, values, strict=True) if v is not None}
        validate_histograms(sample)
        delta = counter_delta(previous, sample)
        if previous is not None:
            require(last_end <= start, "Overlapping session scrapes")
            yield last_start, last_end, start, end, delta
        previous, last_start, last_end = sample, start, end


def _window(intervals, base, left, right):
    # Only use deltas for which both entire scrapes fall inside the window.
    # Timers accrue at completion. A hold may itself cross a boundary.
    complete = [i for i in intervals if left <= i[0] and i[3] <= right]
    require(complete, "Insufficient session coverage in the requested window")
    first_start, first_end = complete[0][:2]
    last_start, last_end = complete[-1][2:4]
    return {"complete_intervals": len(complete), "start_ms": first_start - base, "end_ms": last_end - base,
            "min_coverage_ms": last_start - first_end, "max_coverage_ms": last_end - first_start,
            **counter_totals([i[4] for i in complete], "prometheus")}


_SWEEP_PHASES = ("open_us", "select_us", "initial_us", "activate_us",
                 "prepare_us", "protect_us", "purge_us", "complete_us")
_SWEEP_WORK = ("admissions", "expirations", "manifests", "removed", "rows", "bytes")


def _log_events(root, roles, messages, name, *, offset=0):
    # The shared deployment starts both APIs before any workers.
    for index, role in enumerate(roles, offset):
        path = root / f"application-{index}.log"
        if not path.is_file():
            continue
        with path.open("r", encoding="utf-8") as source:
            for line in source:
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    # Entrypoint messages are plain text.
                    require(not any(message in line for message in messages), f"Malformed {name} event")
                    continue
                if not isinstance(record, dict) or record.get("message") not in messages:
                    continue
                try:
                    at = datetime.fromisoformat(record["time"])
                    ms = (at - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(milliseconds=1)
                except (KeyError, TypeError, ValueError) as exc:
                    raise ValueError(f"Missing {name} completion clock") from exc
                yield ms, role, record


def _counters(record, fields, name):
    values = {key: record.get(key) for key in fields}
    require(all(type(v) is int and 0 <= v < 2 ** 64 for v in values.values()), f"Invalid {name} counters")
    return values


def _worker_sweeps(root, workers):
    # Older images have no sweep events. Never infer zero-duration holds from them.
    sweeps = []
    for ms, role, record in _log_events(root, workers, ("Task retention sweep completed",), "worker sweep",
                                        offset=len(API_ROLES)):
        values = _counters(record, ("hold_us", *_SWEEP_PHASES, *_SWEEP_WORK), "worker sweep")
        require(sum(values[k] for k in _SWEEP_PHASES) == values["hold_us"]
                and values["removed"] <= values["manifests"], "Inconsistent worker sweep")
        sweeps.append((ms, role, values))
    if sweeps:
        require({role for _, role, _ in sweeps} == set(workers), "Incomplete worker sweep evidence")
    return sweeps


def _sweep_totals(rows):
    holds = [row["hold_us"] for row in rows]
    slow = [row for row in rows if row["hold_us"] > 1_000_000]
    return {
        "completed": len(holds),
        "hold_us": sum(holds),
        "p50_us": percentile(holds, 50) if holds else None,
        "p95_us": percentile(holds, 95) if holds else None,
        "max_us": max(holds, default=None),
        "phase_totals": {key: sum(row[key] for row in rows) for key in _SWEEP_PHASES},
        "work": {key: sum(row[key] for row in rows) for key in _SWEEP_WORK},
        "over_one_second": len(slow),
        "over_one_second_phase_totals": {key: sum(row[key] for row in slow) for key in _SWEEP_PHASES},
    }


def _sweep_summary(sweeps, start, end, workers):
    # Attribute the full hold, including any part before start, on completion.
    selected = [(role, row) for at, role, row in sweeps if start <= at < end]
    # Pending work includes previously protected batches and may exceed removals.
    pending = {}
    for _, row in selected:
        pending.setdefault(row["manifests"], []).append(row)
    return {
        **_sweep_totals([row for _, row in selected]),
        "by_worker": {worker: sum(role == worker for role, _ in selected) for worker in workers},
        "by_pending_manifests": {str(n): _sweep_totals(rows) for n, rows in sorted(pending.items())},
    }


_API_MESSAGES = {
    "Task admission session completed": "sessions",
    "Task admission group completed": "groups",
    "PostgreSQL task activation completed": "activations",
    "PostgreSQL checkpoint capture completed": "captures",
}
_API_TIMINGS = {
    "sessions": ("hold_us", "open_us", "select_us", "covered_us", "capture_us",
                 "publish_us", "published_us", "close_us"),
    "groups": ("total_us", "setup_us", "first_us", "last_us", "slowest_us", "ticket_total_us"),
    "activations": ("total_us", "slot_us", "pool_us", "begin_us", "lock_us", "validate_us",
                    "activate_us", "events_us", "finish_us"),
    "captures": ("total_us", "setup_us", "query_us", "decode_us", "finish_us"),
}
_API_COUNTS = {
    "sessions": ("selected", "covered", "published"),
    "groups": ("tickets", "activated", "already_active", "details_expired", "failed"),
    "activations": (),
    "captures": ("bytes",),
}
_SOURCES = ("covered", "published")


def _admission_event(kind, record):
    timings, counts = _API_TIMINGS[kind], _API_COUNTS[kind]
    row = _counters(record, (*timings, *counts), f"API {kind}")
    if kind == "groups":
        # Ticket futures overlap. Only the last completion extends the group.
        n = row["tickets"]
        require(record.get("source") in _SOURCES and 1 <= n <= 32
                and sum(row[k] for k in counts[1:]) == n
                and row["setup_us"] + row["last_us"] == row["total_us"]
                and max(row["first_us"], row["slowest_us"]) <= row["last_us"]
                and (n > 1 or row["first_us"] == row["last_us"])
                and row["slowest_us"] <= row["ticket_total_us"] <= n * row["slowest_us"],
                "Inconsistent API admission group")
        row["source"] = record["source"]
        row["spread_us"] = row["last_us"] - row["first_us"]
        return row
    total, *phases = timings
    require(sum(row[k] for k in phases) == row[total], f"Inconsistent API {kind} timings")
    if kind == "sessions":
        # Remaining waiters may have disconnected during an earlier activation.
        require(0 < row["covered"] + row["published"] <= row["selected"] <= 32
                and (row["published"] or not (row["capture_us"] or row["publish_us"] or row["published_us"])),
                "Inconsistent API admission session")
    if kind == "activations":
        outcome = record.get("outcome")
        require(outcome in ("activated", "already_active", "details_expired")
                and (outcome == "activated" or row["events_us"] == 0)
                and (outcome != "details_expired" or row["activate_us"] == 0),
                "Inconsistent API activation outcome")
        row["outcome"] = outcome
    return row


def _api_admissions(root):
    events = {kind: [] for kind in _API_MESSAGES.values()}
    for ms, role, record in _log_events(root, API_ROLES, tuple(_API_MESSAGES), "API admission"):
        kind = _API_MESSAGES[record["message"]]
        events[kind].append((ms, role, _admission_event(kind, record)))
    if not any(events.values()):
        return None  # Older images have no admission events.
    for kind, rows in events.items():
        require(len({role for _, role, _ in rows}) == 2, f"Incomplete API {kind} evidence")
    return events


def _distribution(values):
    return {"total": sum(values), "p50": percentile(values, 50) if values else None,
            "p95": percentile(values, 95) if values else None, "max": max(values, default=None)}


def _api_totals(kind, rows):
    timings = _API_TIMINGS[kind] + (("spread_us",) if kind == "groups" else ())
    result = {
        "completed": len(rows),
        "by_api": {api: sum(role == api for role, _ in rows) for api in API_ROLES},
        "timings": {key: _distribution([row[key] for _, row in rows]) for key in timings},
        "totals": {key: sum(row[key] for _, row in rows) for key in _API_COUNTS[kind]},
    }
    if kind == "activations":
        result["by_outcome"] = dict(Counter(row["outcome"] for _, row in rows))
    if kind == "groups":
        result["by_tickets"] = dict(Counter(str(row["tickets"]) for _, row in rows))
    return result


def _api_summary(events, start, end):
    # These nested clocks are attributed independently by completion. A group
    # can cross a window boundary or finish before its session fails to publish.
    result = {}
    for kind, events_by_kind in events.items():
        rows = [(role, row) for at, role, row in events_by_kind if start <= at < end]
        result[kind] = _api_totals(kind, rows)
        if kind == "groups":
            result[kind]["by_source"] = {
                source: _api_totals(kind, [(role, row) for role, row in rows if row["source"] == source])
                for source in _SOURCES
            }
    return result


def admission_sessions(root, cleanup):
    """Summarize completed intervals for each role relative to steady_started_ms."""
    path = root / FILE
    if not path.is_file():
        return None
    evidence = read_json(path)
    # Older runs always launched two workers. Never infer the count from
    # the samples, since a missing replica would then appear complete.
    resources = root / "resources.json"
    settings = read_json(resources) if resources.is_file() else {}
    workers = _worker_roles(settings.get("worker_processes", DEFAULT_WORKER_PROCESSES))
    require("error" not in evidence and evidence["columns"] == COLUMNS
            and set(evidence["roles"]) == set(API_ROLES + workers), "Invalid session sampling evidence")
    base = cleanup["steady_started_ms"]
    intervals = {k: list(_intervals(v)) for k, v in evidence["roles"].items()}
    sweeps = _worker_sweeps(root, workers)
    admissions = _api_admissions(root)
    windows = {}
    periods = [(120, 240), (120, 360)]
    if admissions:
        periods.append((240, 360))
    for start, end in periods:
        left, right = base + start * 1000, base + end * 1000
        roles = {k: _window(v, base, left, right) for k, v in intervals.items()}
        window = {"roles": roles}
        if sweeps:
            window["worker_sweeps"] = _sweep_summary(sweeps, left, right, workers)
        if admissions:
            window["api_admissions"] = _api_summary(admissions, left, right)
        windows[f"{start}-{end}"] = window
    return {"minimum_interval_ms": evidence["minimum_interval_ms"], "windows": windows}
