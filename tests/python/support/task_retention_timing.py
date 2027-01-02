"""Optional per-session evidence for the disposable task retention deployment."""

from collections import defaultdict
from contextlib import contextmanager
import json
import math
import subprocess
import threading


# Keep one observer connection. Never collect query text, bind values, user
# names or connection strings. A blocker can be idle in a transaction.
SAMPLE = """
SELECT json_build_object(
  'at_us', (extract(epoch FROM clock_timestamp()) * 1000000)::bigint,
  'wal', (SELECT json_build_object('writes', sum(writes), 'write_ms', sum(write_time),
                                    'fsyncs', sum(fsyncs), 'fsync_ms', sum(fsync_time))
          FROM pg_stat_io WHERE object = 'wal'),
  'activity', (SELECT coalesce(json_agg(json_build_object(
      'pid', pid, 'client', host(client_addr), 'state', state,
      'wait_type', wait_event_type, 'wait', wait_event,
      'blockers', CASE WHEN wait_event_type = 'Lock' THEN pg_blocking_pids(pid)
                       ELSE ARRAY[]::integer[] END)), '[]')
    FROM pg_stat_activity WHERE datname = current_database()
      AND pid <> pg_backend_pid() AND state IS DISTINCT FROM 'idle')
);
"""


@contextmanager
def postgres_samples(deployment, root):
    """Sample alongside the workload without delaying the 20 ms resource monitor."""
    if not deployment.checkpoint_timing:
        yield
        return
    command = ["docker", "exec", "-i", deployment.name + "-db"]
    if deployment.affinity:
        command.extend(["taskset", "-c", deployment.cpu_plan["administrator"]])
    command.extend(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-U", "corpus", "-d", "source"])
    stop = threading.Event()
    with (root / "postgres-timing.jsonl").open("x", encoding="utf-8") as output, \
            subprocess.Popen(command, stdin=subprocess.PIPE, stdout=output, text=True) as client:
        def sample():
            try:
                while not stop.is_set():
                    client.stdin.write(SAMPLE)
                    client.stdin.flush()
                    stop.wait(1)
            except BrokenPipeError:
                # The exit status is checked after the workload, including SQL errors.
                pass

        thread = threading.Thread(target=sample)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join(timeout=3)
            if thread.is_alive():
                client.kill()
                thread.join()
            try:
                client.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                client.kill()
                client.wait()
                raise RuntimeError("PostgreSQL timing sampler did not stop") from None
    if client.returncode or (root / "postgres-timing.jsonl").stat().st_size == 0:
        raise RuntimeError("PostgreSQL timing sampler failed")


PHASES = {"authenticate_us", "publish_us", "capture_us", "activation_us", "selection_us",
          "prepare_us", "expiry_us", "purge_us", "publications", "tickets", "activated"}
DETAILS = {"hold_us", "fsync_file_us", "fsync_directory_us", "encode_us"}
ROLES = ("api-0", "api-1", "worker-0", "worker-1", "all-0", "all-2", "all-3", "all-4", "admin")
MAX_ADMISSION_BATCH = 32


def timing_events(lines, role):
    """Only forward known fixture roles, fixed enums and nonnegative numbers from logs."""
    if role not in ROLES:
        raise ValueError("Unexpected checkpoint timing role")
    for line in lines:
        if not line.startswith('{"checkpoint_timing":'):
            continue
        sample = json.loads(line)["checkpoint_timing"]
        if (not isinstance(sample, dict)
                or sample.get("owner") not in ("admission", "sweep", "other", "status")
                or sample.get("outcome") not in ("acquired", "busy", "timeout")):
            raise ValueError("Unexpected checkpoint timing category")
        values = {key: sample.get(key) for key in ("at_us", "wait_us")}
        if sample["outcome"] == "acquired":
            phases = sample.get("phases")
            if not isinstance(phases, dict):
                raise ValueError("Missing checkpoint timing phases")
            values.update({key: phases.get(key) for key in PHASES})
            values.update({key: sample.get(key) for key in DETAILS})
        if any(type(value) is not int or value < 0 for value in values.values()):
            raise ValueError("Invalid checkpoint timing value")
        if sample["outcome"] == "acquired" and (
                values["activated"] > values["tickets"]
                or sample["owner"] == "admission" and values["tickets"] > MAX_ADMISSION_BATCH):
            raise ValueError("Inconsistent checkpoint activation counts")
        yield {"role": role, "owner": sample["owner"], "outcome": sample["outcome"], **values}


def distribution(values):
    ordered = sorted(values)
    return {f"p{p}": ordered[math.ceil(len(ordered) * p / 100) - 1] for p in (50, 95, 99)}


def summarize(events, start, end):
    """Group complete intervals by acquisition or refusal time, with half-open bounds."""
    groups = defaultdict(list)
    for event in events:
        if start <= event["at_us"] < end:
            groups[event["role"], event["owner"], event["outcome"]].append(event)
    rows = []
    for (role, owner, outcome), group in sorted(groups.items()):
        row = {"role": role, "owner": owner, "outcome": outcome, "count": len(group),
               "wait_us": distribution([event["wait_us"] for event in group])}
        if outcome == "acquired":
            row["hold_us"] = distribution([event["hold_us"] for event in group])
            row["totals"] = {key: sum(event[key] for event in group) for key in sorted(PHASES | DETAILS)}
        rows.append(row)
    return rows


def correlate_timeouts(events):
    """Distinguish sustained ownership from repeated acquisition during each failed wait."""
    recent = []
    for event in events:
        end = event["at_us"]
        if event["outcome"] == "acquired":
            recent.append(event)
        elif event["outcome"] == "timeout" and event["owner"] == "admission":
            start = end - event["wait_us"]
            # Keep all holds for prior long waits too. Completion order can differ
            # from start order across the two API replicas.
            event["overlaps"] = []
            for hold in reversed(recent):
                overlap = min(end, hold["at_us"] + hold["hold_us"]) - max(start, hold["at_us"])
                if overlap > 0:
                    event["overlaps"].append({"role": hold["role"], "owner": hold["owner"],
                                              "at_us": hold["at_us"], "overlap_us": overlap})
                elif hold["at_us"] < start:
                    break


def write_timing_report(root, roles):
    events = []
    for index, role in enumerate(roles):
        with (root / f"application-{index}.log").open(encoding="utf-8") as log:
            events.extend(timing_events(log, role))
    for path in (root / "cleanup-processes").glob("pass-*.json"):
        result = json.loads(path.read_text(encoding="utf-8"))["result"]
        if "Ok" in result:
            events.extend(timing_events(result["Ok"]["stderr"].splitlines(), "admin"))
    events.sort(key=lambda event: event["at_us"])
    if not any(event["role"] != "admin" for event in events):
        raise RuntimeError("No application checkpoint timing records found. Verify the measured image.")
    correlate_timeouts(events)
    report = {"format_version": 1, "events": events}
    cleanup = root / "cleanup.json"
    if cleanup.exists():
        run = json.loads(cleanup.read_text(encoding="utf-8"))
        start, end = run["steady_started_ms"], run["steady_until_ms"]
        if type(start) is not int or type(end) is not int or not 0 <= start <= end:
            raise ValueError("Invalid checkpoint timing interval")
        start, end = start * 1000, end * 1000
        report["steady_started_us"] = start
        report["steady_until_us"] = end
        report["steady"] = summarize(events, start, end)
        report["last_240_seconds"] = summarize(events, max(start, end - 240_000_000), end)
    (root / "checkpoint-timing.json").write_text(json.dumps(report, sort_keys=True) + "\n", encoding="utf-8")
    if cleanup.exists() and not any(event["role"] == "admin" and event["owner"] == "status" for event in events):
        raise RuntimeError("No status timing records found. Verify the native administrator binary.")
