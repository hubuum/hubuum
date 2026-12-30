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
    RetentionDeployment, configure_api_request_policy, run_native, workload_principals,
)
from support import ROOT
from support.admission_stages import admission_stages
from support.task_scaling import checkpoint_deltas, comparison, shared_waves, summarize


PROBE = ROOT / "crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql"
RECIPE = ROOT / "scale-benchmarks/lifecycle/task-retention-v1.json"
CAPACITY = "/api/v1/admin/task-capacity"
WORKLOADS = ("small", "mixed", "large", "replay")
SEED_CONCURRENCY = 8


class ScalingDeployment(RetentionDeployment):
    postgres_options = ("-c", "track_commit_timestamp=on")

    def __init__(self, image, root, slots):
        super().__init__(image, root)
        self.slots = slots

    @property
    def worker_count(self):
        return self.slots

    def environment(self, database):
        return [*super().environment(database), "--env", "HUBUUM_TASK_POLL_INTERVAL_MS=250"]

    def sql(self, statement):
        return self.docker("exec", self.name + "-db", "psql", "-XAtq", "-U", "corpus",
                           "-d", "source", "-v", "ON_ERROR_STOP=1", "-c", statement).stdout.strip()

    def prepare(self):
        self.admin("source", "--migrate")
        self.admin("source", "--control-checkpoint", "/control", "--control-checkpoint-key",
                   "/control.key", "--initialize-control-checkpoint")
        self.admin("source", "--task-retention", "set-policy", "--task-retention-deduplication-seconds",
                   "2", "--task-retention-details-seconds", "1")
        preview = json.loads(self.admin("source", "--task-retention", "preview"))
        self.admin("source", "--task-retention", "enable", "--task-retention-confirmation",
                   preview["preview"]["confirmation"])
        self.sql(PROBE.read_text(encoding="utf-8"))
        origin, container = self.start_measured_api()
        api = self.login(origin, "source", "admin")
        current = api.get(CAPACITY)["policy"]
        policy = copy.deepcopy(current["policy"])
        policy["scheduling"]["execution_slots"] = self.slots
        policy["principal"]["outstanding"] = 5000
        for kind in policy["kinds"]:
            if kind["kind"] in ("import", "export"):
                kind["principal_outstanding"] = 5000
        api.request("PUT", CAPACITY, {"expected_revision": current["revision"], "policy": policy})
        require(api.get(CAPACITY)["policy"]["policy"] == policy, "Capacity policy readback changed")
        configure_api_request_policy(api, SEED_CONCURRENCY, self.root.parent / "api-request-policy.json")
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
        rows = deployment.sql("SELECT row_to_json(t) FROM task_probe.timeline t")
        marks = [json.loads(line) for line in rows.splitlines()]
        write_json(root / "marks.json", marks, compact=True)
        write_json(root / "reads.json", samples)
        check_outcomes(deployment, containers["worker"], root, marks)
        require(scheduling["eligible_slots"] == slots, "Worker registration mismatch")
        require(scheduling["successful_claims"] == len(seed) + len(refill), "Claim count mismatch")
        return {"slots": slots, "submitters": submitters, "wal_bytes": wal_bytes,
                "resources": resources, "scheduling": scheduling,
                "api_checkpoint": checkpoint_deltas(refill_report),
                "admission_stages": admission_stages(refill_report, deployment.root),
                **summarize(seed, refill, marks, samples)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--image")
    source.add_argument("--retention-run", type=Path, nargs="+", metavar="RUN",
                        help="Analyze existing 360-second run directories without starting Docker")
    parser.add_argument("--baseline", type=Path, help="Compare matched runs with an earlier report.json")
    parser.add_argument("--workload", choices=WORKLOADS, default="mixed")
    parser.add_argument("--scale-binary", type=Path, default=ROOT / "target/release/hubuum-scale-benchmark")
    parser.add_argument("--output-directory", type=Path, required=True)
    parser.add_argument("--slots", type=int, choices=(1, 2, 4, 8), nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--seed", type=int, default=60)
    parser.add_argument("--count", type=int, default=180)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--startup-poll-ms", type=int, default=10, choices=(10, 500),
                        help="Readiness retry interval before refill, independent of worker polling")
    args = parser.parse_args(argv)
    if args.retention_run:
        if args.baseline:
            parser.error("--baseline compares short matrices only")
        waves = [shared_waves(run) for run in args.retention_run]
        args.output_directory.mkdir(mode=0o700)
        write_json(args.output_directory / "waves.json", {"runs": waves})
        for index, report in enumerate(waves, 1):
            print(f"Run {index}, seconds 120–240", json.dumps(report["windows"]["120-240"]))
        return
    if not (1 <= args.runs <= 5 and 1 <= args.seed <= 1000 and 1 <= args.count <= 3000):
        parser.error("expected 1..5 runs, 1..1000 seed tasks and 1..3000 replacements")
    if len(set(args.slots)) != len(args.slots):
        parser.error("use --runs to repeat a slot count")
    args.scale_binary = args.scale_binary.resolve(strict=True)
    args.image = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", args.image], text=True, timeout=30).strip()
    args.output_directory.mkdir(mode=0o700)
    template = json.dumps(recipe(args.workload, args.count, 1), sort_keys=True).encode()
    report = {"format_version": 1, "postgres_image": POSTGRES_IMAGE, "image": args.image,
              "workload": args.workload, "recipe_sha256": hashlib.sha256(template).hexdigest(),
              "scale_sha256": digest(args.scale_binary), "probe_sha256": digest(PROBE),
              "startup_poll_ms": args.startup_poll_ms, "slots": args.slots,
              "runs": args.runs, "seed": args.seed, "count": args.count, "results": []}
    failures = []
    for run in range(args.runs):
        for slots in args.slots:
            for submitters in ([1, 2] if run % 2 == 0 else [2, 1]):
                name = f"run-{run + 1}-slots-{slots}-clients-{submitters}"
                print(name, flush=True)
                try:
                    result = measure(args, args.output_directory / name, slots, submitters)
                    report["results"].append({"run": run + 1, **result})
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
