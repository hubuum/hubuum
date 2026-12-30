"""Opt-in session sampling for a disposable two-API, two-worker deployment."""

from contextlib import closing
from http.client import HTTPConnection
import threading
import time
from urllib.parse import urlsplit

from integration.corpus import read_json, require, write_json
from support.admission_stages import SERIES, counter_delta, counter_totals, read_counters, validate_histograms


ROLES = ("api-0", "api-1", "worker-0", "worker-1")
FILE = "admission-sessions.json"
INTERVAL_MS = 3000
MAX_ROUNDS = 140  # Cover the 360 s observation and startup, without following a long drain.
FIELDS = tuple(dict.fromkeys(SERIES.values()))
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


class SessionSampler:
    def __init__(self, origins, root):
        require(set(origins) == set(ROLES), "Expected two API and two worker origins")
        self.targets = {role: _target(origins[role]) for role in ROLES}
        require(len(set(self.targets.values())) == len(ROLES), "Repeated session sampling origin")
        self.path = root / FILE
        self.samples = {role: [] for role in ROLES}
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
                if self.stop.wait(INTERVAL_MS / 1000 / len(ROLES)):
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


def admission_sessions(root, cleanup):
    """Summarize completed intervals for each role relative to steady_started_ms."""
    path = root / FILE
    if not path.is_file():
        return None
    evidence = read_json(path)
    require("error" not in evidence and evidence["columns"] == COLUMNS
            and set(evidence["roles"]) == set(ROLES), "Invalid session sampling evidence")
    base = cleanup["steady_started_ms"]
    intervals = {k: list(_intervals(v)) for k, v in evidence["roles"].items()}
    windows = {}
    for end in (240, 360):
        roles = {k: _window(v, base, base + 120_000, base + end * 1000) for k, v in intervals.items()}
        windows[f"120-{end}"] = {"roles": roles}
    return {"minimum_interval_ms": evidence["minimum_interval_ms"], "windows": windows}
