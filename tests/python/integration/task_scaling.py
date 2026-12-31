"""Compare protected task admission and worker scaling on fresh Docker deployments."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import time

from integration.corpus import POSTGRES_IMAGE, digest, read_json, require, wait_for, write_json
from integration.task_retention import (
    TASK_PROBE, ProbedRetentionDeployment, configure_api_request_policy, enable_checkpoint_logging,
    run_native, workload_principals,
)
from support import ROOT
from support.admission_stages import admission_stages
from support.task_scaling import checkpoint_deltas, comparison, shared_waves, summarize, worker_drain


RECIPE = ROOT / "scale-benchmarks/lifecycle/task-retention-v1.json"
CAPACITY = "/api/v1/admin/task-capacity"
WORKLOADS = ("small", "mixed", "large", "replay")
SEED_CONCURRENCY = 8
DRAIN_CONCURRENCY = 32
DRAIN_SEEDS = {"small": 4000, "large": 400}


class ScalingDeployment(ProbedRetentionDeployment):
    def __init__(self, image, root, slots, *, drain=False):
        super().__init__(image, root, profile="shared" if drain else "diagnostic")
        self.slots = slots
        self.drain = drain

    @property
    def worker_count(self):
        return self.slots

    def environment(self, database):
        return [*super().environment(database), "--env", "HUBUUM_TASK_POLL_INTERVAL_MS=250"]

    def start_drain_workers(self, processes):
        # Register teardown and resolve role-specific arguments on one thread.
        # Waiting for readiness serially lets early workers drain the queue
        # while later workers retry the recovery startup gate.
        workers = [self._worker_command(index) for index in range(processes)]
        with ThreadPoolExecutor(max_workers=processes) as pool:
            return list(pool.map(self._launch_worker, workers))

    def prepare(self):
        self.admin("source", "--migrate")
        self.admin("source", "--control-checkpoint", "/control", "--control-checkpoint-key",
                   "/control.key", "--initialize-control-checkpoint")
        self.admin("source", "--task-retention", "set-policy", "--task-retention-deduplication-seconds",
                   "3600" if self.drain else "2", "--task-retention-details-seconds", "1800" if self.drain else "1")
        preview = json.loads(self.admin("source", "--task-retention", "preview"))
        self.admin("source", "--task-retention", "enable", "--task-retention-confirmation",
                   preview["preview"]["confirmation"])
        self.install_probe()
        if self.drain:
            # A lease comes from a worker's own connection. Resolve its Docker
            # address to a process ordinal before saving any diagnostic data.
            self.sql("ALTER TABLE task_probe.marks ADD COLUMN peer inet DEFAULT inet_client_addr()")
        origin, container = self.start_measured_api()
        api = self.login(origin, "source", "admin")
        current = api.get(CAPACITY)["policy"]
        policy = copy.deepcopy(current["policy"])
        policy["scheduling"]["execution_slots"] = 64 if self.drain else self.slots
        policy["principal"]["outstanding"] = 5000
        for kind in policy["kinds"]:
            if kind["kind"] in ("import", "export"):
                kind["principal_outstanding"] = 5000
        api.request("PUT", CAPACITY, {"expected_revision": current["revision"], "policy": policy})
        require(api.get(CAPACITY)["policy"]["policy"] == policy, "Capacity policy readback changed")
        configure_api_request_policy(api, DRAIN_CONCURRENCY if self.drain else SEED_CONCURRENCY,
                                     self.root.parent / "api-request-policy.json")
        if self.drain:
            enable_checkpoint_logging(api)
            write_json(self.root.parent / "capacity-policy.json", policy)
        return api, container


def recipe(name, count, concurrency):
    workload = read_json(RECIPE)
    workload.update(count=count, concurrency=concurrency, duplicate_every=10, conflict_every=10)
    if name == "large":
        workload["body"]["graph"]["collections"] = [
            {"name": "${cohort}-${sequence}-" + str(i), "description": "x" * 512} for i in range(128)]
    elif name == "mixed":
        # The imports create collections. Exporting classes keeps the export
        # output independent of how far the imports have progressed.
        workload["interleave"] = {"every": 3, "endpoint": "/api/v1/exports",
                                   "body": {"scope": {"kind": "classes"}},
                                   "conflict_body": {"scope": {"kind": "collections"}}}
        for key in ("body", "conflict_body"):
            workload[key]["dry_run"] = False
    elif name == "replay":
        workload.update(duplicate_every=1, conflict_every=2)
    else:
        require(name == "small", "Unknown task scaling workload")
    return workload


def submit(deployment, binary, origin, tokens, output, cohort, workload):
    spec = output / f"{cohort}-workload.json"
    report = output / f"{cohort}.json"
    write_json(spec, workload)
    command = [binary, "task-retention", "--origins", origin, "--token-file", tokens,
               "--database-url", deployment.host_url, "--workload-spec", spec,
               "--cohort", cohort, "--output", report]
    if cohort == "refill":
        # Discard the full scrapes with the temporary credentials at teardown.
        command.extend(["--metric-directory", deployment.root])
    run_native(deployment, command, timeout=600)
    result = read_json(report)
    require(result["completed"] == workload["count"] and not result["failures"]
            and [a["sequence"] for a in result["admissions"]] == list(range(workload["count"])),
            "Incomplete HTTP workload")
    return result


def check_outcomes(deployment, worker, root, marks):
    """Retain a worker's failure reason locally even after detail cleanup."""
    failed = [m for m in marks if m["phase"] in ("failed", "partially_succeeded", "cancelled")]
    if not failed:
        return
    logs = deployment.docker("logs", worker, check=False)
    diagnostics = []
    for line in (logs.stdout + "\n" + logs.stderr).splitlines():
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(record, dict):
            continue
        if record.get("message") == "Claimed task failed":
            diagnostics.append({key: record.get(key) for key in ("task_kind", "error")})
        elif record.get("message") == "Artifact operation refused":
            # Independent events can interleave across tasks. Do not attach a
            # refusal to an individual failure based on the log order.
            diagnostics.append({"artifact_refusal": record.get("reason")})
    write_json(root / "worker-failures.json", diagnostics)
    raise ValueError(f"{len(failed)} unsuccessful tasks, see marks.json and worker-failures.json")


def measure(args, root, slots, submitters):
    root.mkdir(mode=0o700)
    # Keep the checkpoint key, tokens and repository out of the evidence directory.
    with tempfile.TemporaryDirectory(dir=root) as temporary, ScalingDeployment(
            args.image, Path(temporary), slots) as deployment:
        deployment.startup_poll_seconds = args.startup_poll_ms / 1000
        api, server = deployment.prepare()
        tokens = deployment.root / "tokens.json"
        write_json(tokens, workload_principals(api, 3))
        tokens.chmod(0o600)
        seed = submit(deployment, args.scale_binary, api.base, tokens, root, "seed",
                      recipe(args.workload, args.seed, SEED_CONCURRENCY))["admissions"]
        containers = {"postgres": deployment.name + "-db", "api": server}
        before = {role: deployment.resources(name)["usage_us"] for role, name in containers.items()}
        wal = deployment.sql("SELECT pg_current_wal_insert_lsn()")
        containers["worker"] = deployment.start_worker()
        samples = {"discovery": [], "capacity": []}
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(submit, deployment, args.scale_binary, api.base, tokens, root,
                                  "refill", recipe(args.workload, args.count, submitters))
            while not pending.done():
                for name, path in (("discovery", "/api/v1/tasks?status=queued&limit=10"),
                                   ("capacity", CAPACITY)):
                    started = time.monotonic_ns()
                    api.get(path)
                    samples[name].append((time.monotonic_ns() - started) // 1000)
                time.sleep(0.2)
            refill_report = pending.result()
            refill = refill_report["admissions"]
        wait_for("terminal commits", lambda: int(deployment.sql(
            "SELECT count(*) FROM task_probe.marks WHERE phase IN "
            "('succeeded','failed','partially_succeeded','cancelled')")) >= len(seed) + len(refill),
            timeout=180)
        wal_bytes = int(deployment.sql(f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '{wal}')"))
        resources = {}
        for role, container in containers.items():
            sample = deployment.resources(container)
            sample["usage_us"] -= before.get(role, 0)
            resources[role] = sample
        scheduling = api.get(CAPACITY)["scheduling"]
        deployment.save_marks(root)
        marks = read_json(root / "marks.json")
        write_json(root / "reads.json", samples)
        check_outcomes(deployment, containers["worker"], root, marks)
        require(scheduling["eligible_slots"] == slots, "Worker registration mismatch")
        require(scheduling["successful_claims"] == len(seed) + len(refill), "Claim count mismatch")
        return {"slots": slots, "submitters": submitters, "wal_bytes": wal_bytes,
                "resources": resources, "scheduling": scheduling,
                "api_checkpoint": checkpoint_deltas(refill_report),
                "admission_stages": admission_stages(refill_report, deployment.root),
                **summarize(seed, refill, marks, samples)}


def _registered_at(deployment, expected):
    # Both startup checks and every slot's first scheduler registration
    # must precede the measurement, including the last process to start.
    sample = None

    def registered():
        nonlocal sample
        sample = deployment.sql(
            "SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint "
            "FROM hubuum_control.task_workers JOIN hubuum_control.task_policy USING (generation) "
            f"WHERE expires_at > clock_timestamp() HAVING count(*) = {expected}")
        return bool(sample)

    wait_for("worker registrations", registered, timeout=60, interval=0.1)
    return int(sample)


def measure_workers(args, root, slots, processes):
    """Drain an already admitted queue on independent worker containers."""
    root.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(dir=root) as temporary, ScalingDeployment(
            args.image, Path(temporary), slots, drain=True) as deployment:
        deployment.startup_poll_seconds = args.startup_poll_ms / 1000
        api, server = deployment.prepare()
        tokens = deployment.root / "tokens.json"
        write_json(tokens, workload_principals(api, DRAIN_CONCURRENCY))
        tokens.chmod(0o600)
        seed = submit(deployment, args.scale_binary, api.base, tokens, root, "seed",
                      recipe(args.workload, args.seed, DRAIN_CONCURRENCY))["admissions"]
        workers = deployment.start_drain_workers(processes)
        registered_us = _registered_at(deployment, processes * slots)
        startup = [read_json(deployment.root / f"startup-worker-{i}.json") for i in range(processes)]
        write_json(root / "registration.json", {"registered_us": registered_us, "startup": startup})
        wait_for("worker drain", lambda: int(deployment.sql(
            "SELECT count(*) FROM task_probe.marks WHERE phase IN "
            "('succeeded','failed','partially_succeeded','cancelled')")) >= len(seed), timeout=600)
        schedule = api.get(CAPACITY)["scheduling"]
        require(schedule["eligible_slots"] == processes * slots, "Worker registration mismatch")
        require(schedule["successful_claims"] == len(seed), "Claim count mismatch")
        peers = {deployment.network_address(worker, "IPAddress"): i for i, worker in enumerate(workers)}
        claims = json.loads(deployment.sql(
            "SELECT json_object_agg(task, host(peer)) FROM task_probe.marks WHERE phase='lease'"))
        deployment.save_marks(root)
        marks = read_json(root / "marks.json")
        for mark in marks:
            if mark["phase"] == "lease":
                mark["process"] = peers[claims[str(mark["task"])]]
        write_json(root / "marks.json", marks)
        containers = {"postgres": deployment.name + "-db", "api": server,
                      **{f"worker-{i}": w for i, w in enumerate(workers)}}
        resources = {role: deployment.resources(name) for role, name in containers.items()}
        write_json(root / "resources.json", resources)
        for i, worker in enumerate(workers):
            log = deployment.docker("logs", worker)
            sweeps = [line for line in (log.stdout + "\n" + log.stderr).splitlines()
                      if "Task retention sweep completed" in line]
            (root / f"sweeps-{i}.log").write_text("\n".join(sweeps) + "\n", encoding="utf-8")
        return {"processes": processes, "slots_per_process": slots, "resources": resources,
                **worker_drain(seed, marks, registered_us, processes, slots)}


def measurement_cases(args):
    """Reverse process or submitter order on alternate fresh deployments."""
    for run in range(1, args.runs + 1):
        if args.worker_processes:
            cases = [(slots, n) for slots in args.slots for n in args.worker_processes]
            for slots, n in (cases if run % 2 else reversed(cases)):
                yield run, f"run-{run}-workers-{n}-slots-{slots}", slots, n
        else:
            for slots in args.slots:
                for clients in ([1, 2] if run % 2 else [2, 1]):
                    yield run, f"run-{run}-slots-{slots}-clients-{clients}", slots, clients


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--image")
    source.add_argument("--retention-run", type=Path, nargs="+", metavar="RUN",
                        help="Analyze existing 360-second run directories without starting Docker")
    parser.add_argument("--baseline", type=Path, help="Compare matched runs with an earlier report.json")
    parser.add_argument("--workload", choices=WORKLOADS)
    parser.add_argument("--scale-binary", type=Path, default=ROOT / "target/release/hubuum-scale-benchmark")
    parser.add_argument("--output-directory", type=Path, required=True)
    parser.add_argument("--slots", type=int, choices=(1, 2, 4, 8), nargs="+",
                        help="Execution slots per process (default 2 for worker drains)")
    parser.add_argument("--worker-processes", type=int, choices=(1, 2, 4, 8), nargs="+",
                        help="Drain a preloaded queue with these numbers of independent worker containers")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--count", type=int)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--startup-poll-ms", type=int, default=10, choices=(10, 500),
                        help="Readiness retry interval before refill, independent of worker polling")
    args = parser.parse_args(argv)
    drain = args.worker_processes is not None
    args.workload = args.workload or ("small" if drain else "mixed")
    if drain:
        if args.retention_run or args.baseline or args.count is not None or args.workload not in DRAIN_SEEDS:
            parser.error("--worker-processes requires --image and small or large imports without refill")
        if len(set(args.worker_processes)) != len(args.worker_processes):
            parser.error("use --runs to repeat a process count")
    args.slots = args.slots or ([2] if drain else [1, 2, 4, 8])
    if args.seed is None:
        args.seed = DRAIN_SEEDS[args.workload] if drain else 60
    if args.count is None:
        args.count = 0 if drain else 180
    if args.retention_run:
        if args.baseline:
            parser.error("--baseline compares short matrices only")
        waves = [shared_waves(run) for run in args.retention_run]
        args.output_directory.mkdir(mode=0o700)
        write_json(args.output_directory / "waves.json", {"runs": waves})
        for index, report in enumerate(waves, 1):
            print(f"Run {index}, seconds 120–240", json.dumps(report["windows"]["120-240"]))
        return
    if drain and not (1 <= args.runs <= 5 and 100 <= args.seed <= 5000):
        parser.error("worker drains require 1..5 runs and 100..5000 seed tasks")
    if not drain and not (1 <= args.runs <= 5 and 1 <= args.seed <= 1000 and 1 <= args.count <= 3000):
        parser.error("expected 1..5 runs, 1..1000 seed tasks and 1..3000 replacements")
    if len(set(args.slots)) != len(args.slots):
        parser.error("use --runs to repeat a slot count")
    args.scale_binary = args.scale_binary.resolve(strict=True)
    args.image = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", args.image], text=True, timeout=30).strip()
    args.output_directory.mkdir(mode=0o700)
    spec = recipe(args.workload, args.seed, DRAIN_CONCURRENCY) if drain else recipe(args.workload, args.count, 1)
    template = json.dumps(spec, sort_keys=True).encode()
    report = {"format_version": 1, "postgres_image": POSTGRES_IMAGE, "image": args.image,
              "workload": args.workload, "recipe_sha256": hashlib.sha256(template).hexdigest(),
              "scale_sha256": digest(args.scale_binary), "probe_sha256": digest(TASK_PROBE),
              "startup_poll_ms": args.startup_poll_ms, "slots": args.slots,
              "runs": args.runs, "seed": args.seed, "count": args.count, "results": []}
    if drain:
        report["worker_processes"] = args.worker_processes
        report["worker_start"] = "parallel"
    failures = []
    measure_case = measure_workers if drain else measure
    for run, name, slots, concurrency in measurement_cases(args):
        print(name, flush=True)
        try:
            result = measure_case(args, args.output_directory / name, slots, concurrency)
            report["results"].append({"run": run, **result})
            if drain:
                print(result["completed_per_s"], "tasks/s", flush=True)
            else:
                print(json.dumps(result["overlap"]), flush=True)
                if not result["overlap"]["retired"] or not result["overlap"]["purged"]:
                    raise ValueError(f"{name} did not overlap both cleanup paths")
        except Exception as error:
            failures.append(error)
            report.setdefault("failed", []).append(name)
            print(f"{name} failed: {error}", flush=True)
        finally:
            write_json(args.output_directory / "report.json", report)
    if failures:
        raise ExceptionGroup("Incomplete task scaling comparison", failures)
    if args.baseline:
        write_json(args.output_directory / "comparison.json", comparison(read_json(args.baseline), report))
