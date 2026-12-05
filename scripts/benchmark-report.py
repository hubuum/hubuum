#!/usr/bin/env python3
"""Publish complete performance evidence after the source workflow terminates."""

import sys

if sys.version_info < (3, 11):
    sys.exit(
        "Hubuum tooling requires Python 3.11 or newer; found "
        + sys.version.split()[0]
        + ". Install Python 3.11+ and ensure python3 on PATH selects it."
    )

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime
import hashlib
import html
import io
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import zipfile

from benchmark_github import api, pages


MARKER = "<!-- hubuum-performance -->"
REPORT_MARKERS = (MARKER, "<!-- rust-pr-bench -->", "<!-- gungraun-bench -->", "<!-- criterion-bench -->")
SCOPES = {
    "micro": "Benchmarks (micro)", "postgres": "Benchmarks (postgres)",
    "runtime": "Runtime behavior validation", "resources": "Template and schema resource evidence",
}
LANE_FILES = {f"{prefix}-{backend}.{suffix}" for backend in ("criterion", "gungraun")
              for prefix, suffix in (("report", "md"), ("summary", "json"))}


def seconds(start, end):
    if not start or not end:
        return 0
    return max(0, (datetime.fromisoformat(end.replace("Z", "+00:00"))
                   - datetime.fromisoformat(start.replace("Z", "+00:00"))).total_seconds())


def escape(value):
    return html.escape(str(value)).replace("|", "&#124;").replace("\n", " ")


def label(value):
    # Artifact strings appear inline in the PR. Keep long names and Markdown
    # syntax literal; the downloadable evidence preserves the original values.
    plain = " ".join(str(value).split())
    return escape(plain if len(plain) <= 180 else plain[:179] + "…").translate(
        {ord(char): f"&#{ord(char)};" for char in "\\[]`*@~"})


def number(value):
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else 0


def read_evidence(data, *, lane_report=False):
    """Read bounded JSON evidence in memory; never extract or execute artifacts."""
    result = []
    if len(data) > 32 * 1024 * 1024:
        raise ValueError("Evidence archive exceeds 32 MiB")
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        if sum(item.file_size for item in archive.infolist()) > 64 * 1024 * 1024:
            raise ValueError("Expanded evidence exceeds 64 MiB")
        for item in archive.infolist():
            path = PurePosixPath(item.filename)
            if path.is_absolute() or ".." in path.parts:
                raise ValueError("Invalid evidence archive path")
            if lane_report:
                # Lane archives also contain copies of build telemetry. Read it
                # from the original evidence only.
                if item.filename not in LANE_FILES:
                    continue
                if path.suffix == ".md":
                    result.append((path.name, archive.read(item).decode("utf-8")))
                    continue
            if path.suffix not in {".json", ".jsonl"} or item.is_dir():
                continue
            text = archive.read(item).decode("utf-8")
            for line in text.splitlines() if path.suffix == ".jsonl" else [text]:
                try:
                    value = json.loads(line)
                except ValueError:
                    continue
                if isinstance(value, dict):
                    result.append((path.name, value))
    return result


def deduplicate(records):
    unique = {}
    for record in records:
        identity = record.get("operation_id") or hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()
        unique[identity] = record
    return list(unique.values())


def scope_status(jobs):
    if not jobs:
        return "unavailable"
    conclusions = {job.get("conclusion") for job in jobs}
    if conclusions & {"failure", "timed_out", "action_required", "startup_failure"}:
        return "failed"
    if "cancelled" in conclusions:
        return "cancelled"
    if any(job.get("status") != "completed" for job in jobs):
        return "pending"
    if conclusions <= {"skipped"}:
        return "skipped"
    return "passed" if conclusions <= {"success", "skipped", "neutral"} else "unavailable"


def selection_plan(evidence):
    selection = next((value for name, value in evidence if name == "selection.json" and "scopes" in value), None)
    targets = next((value for name, value in evidence if name == "target-selection.json"
                    and isinstance(value.get("include"), list)), None)
    resolved_scopes = set(selection["scopes"]) if selection else set(SCOPES)
    if targets is not None:
        resolved_scopes.difference_update(("micro", "postgres"))
        resolved_scopes.update(item["name"] for item in targets.get("include", []))
    return selection, targets, resolved_scopes


def render(run, jobs, evidence, artifacts, problems=()):
    selection, targets, resolved_scopes = selection_plan(evidence)
    records = deduplicate([value for name, value in evidence if name == "performance.jsonl" and value.get("kind") != "jobs"])
    rows = [MARKER, f"## Performance results — {escape(run.get('conclusion', 'unavailable'))}", "",
            f"[Workflow run and evidence]({run['html_url']}) · attempt {int(run.get('run_attempt', 1))}", ""]
    if selection:
        rows += [f"Scopes: {escape(', '.join(sorted(resolved_scopes)) or 'none')}. "
                 f"Tags: {escape(', '.join(selection.get('tags', [])) or 'none')}. "
                 f"Profile: **{escape(selection['profile'])}**.", ""]
        rows += [escape(reason) for reason in selection.get("reasons", [])]
    else:
        rows += ["Selection evidence unavailable; the selection job may have failed or been cancelled."]
    rows += ["", "| Scope | Status | Runner time |", "| --- | --- | ---: |"]
    selected = resolved_scopes
    discovered = {item["name"] for item in targets.get("include", [])} if targets else None
    for scope, prefix in SCOPES.items():
        group = [job for job in jobs if job.get("name", "").startswith(prefix)]
        status = scope_status(group) if scope in selected else "not selected"
        if discovered is not None and scope in {"micro", "postgres"} and scope not in discovered:
            status = "no selected targets"
        duration = sum(seconds(job.get("started_at"), job.get("completed_at")) for job in group)
        rows.append(f"| {scope} | {status} | {duration / 60:.2f} min |")
    completed = [job for job in jobs if job.get("started_at") and job.get("completed_at")]
    runner = sum(seconds(job["started_at"], job["completed_at"]) for job in completed)
    elapsed = seconds(min(job["started_at"] for job in completed), max(job["completed_at"] for job in completed)) if completed else 0
    latency = seconds(run.get("created_at"), max(job["completed_at"] for job in completed)) if completed else 0
    transfer = sum(seconds(step.get("started_at"), step.get("completed_at"))
                   for job in completed for step in job.get("steps", [])
                   if step["name"].startswith(("Upload ", "Download ", "Retain ")))
    rows += ["", f"All workflow jobs: **{runner / 60:.2f} runner minutes**; "
             f"first job start to last completion: **{elapsed / 60:.2f} minutes**; "
             f"run creation to last completion: **{latency / 60:.2f} minutes**.",
             f"Artifact transfer steps: {transfer:.1f}s, included in runner time. "
             "Elapsed spans include dependency waits and gaps. Queue time: unavailable; "
             "these timestamps cannot isolate per-job queueing. Publisher time is separate.", ""]
    if targets:
        rows += ["<details><summary>Selected benchmark targets</summary>", ""]
        for lane in targets["include"]:
            rows += [f"- {escape(target)}" for target in lane.get("selected_targets", [])]
        rows += ["", "</details>", ""]
    results = [value for name, value in evidence if name == "result.json"]
    if results:
        rows += ["| Benchmark | Backend | Profile and features | Change | Status |",
                 "| --- | --- | --- | ---: | --- |"]
        for result in results:
            failed = result.get("head_error") or result.get("base_error")
            missing = result.get("head_missing") or result.get("base_missing")
            status = "failed" if failed else "unavailable" if missing else "measured"
            delta = result.get("delta_pct")
            delta_text = f"{delta:+.2f}%" if isinstance(delta, (int, float)) and math.isfinite(delta) else "unavailable"
            rows.append(f"| {escape(result.get('benchmark_name', 'unknown'))} | "
                        f"{escape(result.get('backend', 'unknown'))} | {escape(result.get('feature_name', ''))} | {delta_text} | {status} |")
    if records:
        compilation = sum(number(record.get("compile_seconds")) for record in records)
        execution = sum(number(record.get("benchmark_command_seconds")) for record in records)
        setup = sum(number(record.get("setup_seconds")) + number(record.get("readiness_seconds"))
                    + number(record.get("teardown_seconds")) for record in records)
        rows += ["", f"Observed compilation: {compilation:.2f}s; benchmark commands: {execution:.2f}s; "
                 f"setup/readiness/teardown: {setup:.2f}s. Benchmark command time includes "
                 "compilation if Cargo fallback was required."]
        rows += ["", "<details><summary>Build and cache evidence</summary>", "",
                 "| Work | Restore | Save | Compile | Fresh / rebuilt | Executables reused |",
                 "| --- | --- | --- | ---: | ---: | ---: |"]
        for record in records:
            if record.get("kind") == "execution":
                continue
            rows.append(f"| {escape(record.get('label', record.get('kind', 'build')))} | "
                        f"{escape(record.get('restore', '—'))} | {escape(record.get('save', '—'))} | "
                        f"{number(record.get('compile_seconds')):.2f}s | "
                        f"{number(record.get('fresh'))} / {number(record.get('rebuilt'))} | "
                        f"{number(record.get('executables_reused'))} |")
        rows += ["", "Compilation and cache operations are components of runner time, not additional totals.", "", "</details>"]
    rows += ["", "Artifacts: " + ", ".join(
                 f"[{escape(item['name'])}]({run['html_url']}/artifacts/{int(item['id'])})" for item in artifacts),
             "Runtime and resource measurements remain in their named evidence artifacts. "
             "Opt-in scale runs have separate reports and totals."]
    if problems:
        rows += ["", "Unavailable evidence: " + "; ".join(escape(problem) for problem in problems)]
    return "\n".join(rows) + "\n"


@dataclass
class BackendReport:
    backend: str
    counts: dict
    threshold: float
    statuses: dict


def lane_results(files, head_sha):
    """Use the pinned action's verdict, including its approved exceptions."""
    results = []
    for backend in ("gungraun", "criterion"):
        summary = files.get(f"summary-{backend}.json", {})
        if not summary.get("count"):
            continue
        latest = summary["latest"]
        if latest["commit"] != head_sha:
            raise ValueError("Benchmark summary belongs to another revision")
        counts = {key: int(latest["summary"][key]) for key in ("improved", "regressions", "accepted_regressions")}
        # v1.4.1 publishes the threshold and individual verdicts in Markdown.
        # Only read its named benchmark tables, never the per-metric verdicts.
        markdown = files[f"report-{backend}.md"]
        threshold = re.search(r"^Regression threshold: \*\*([\d.]+)%\*\*$", markdown, re.M)
        statuses = {}
        for feature, table in re.findall(
                r"<details><summary><strong>([^\n]+)</strong></summary>\n\n"
                r"\| Benchmark \| Base \| Head \| Delta \| Status \|\n[^\n]+\n((?:\|[^\n]+\n)+)", markdown):
            for line in table.splitlines():
                bench, _, _, _, status = (cell.strip() for cell in line.strip("|").split("|"))
                statuses[backend, bench, feature] = status
        if not threshold or len(statuses) != summary["count"]:
            raise ValueError(f"Incomplete {backend} benchmark table")
        results.append(BackendReport(backend, counts, float(threshold[1]), statuses))
    return results


def job_footer(run, jobs):
    timed = [(seconds(job["started_at"], job["completed_at"]), job) for job in jobs
             if job.get("started_at") and job.get("completed_at")]
    if not timed:
        return f"[Workflow runner time unavailable]({run['html_url']}) · Slowest job unavailable"
    duration, slowest = max(timed, key=lambda pair: pair[0])
    # GitHub expands the whole build matrix into the job display name.
    name = slowest["name"].split(" / ")
    job_name = name[-1].split(" (")[0]
    if len(name) > 1:
        scope = re.fullmatch(r"Benchmarks \(([^()]+)\)", name[0])
        if scope:
            job_name = f"{scope[1].title()} {job_name}"
    side = re.search(r" \([a-f\d]+-(base|head),", name[-1])
    if side:
        job_name += f", {side[1]}"
    total = sum(duration for duration, _ in timed)
    return (f"[Workflow runner time **{duration_text(total)}**]({run['html_url']}) · "
            f"[Slowest job **{duration_text(duration)}** ({label(job_name)})]({slowest.get('html_url', run['html_url'])})")


def duration_text(value):
    return f"{value / 60:.0f} min" if value >= 60 else f"{value:.0f} s"


def comparison_table(raw, measured, statuses):
    rows = ["<details><summary>Benchmark comparisons</summary>", "",
            "| Benchmark | Backend | Features | Base | Head | Change | Status |",
            "| --- | --- | --- | ---: | ---: | ---: | --- |"]
    for key, item in sorted(raw.items()):
        values = [f"{v:,.2f}" if isinstance(v, (float, int)) and math.isfinite(v) else "—"
                  for v in (item.get("base_total"), item.get("head_total"))]
        delta = f"{measured[key]:+.2f}%" if key in measured else "—"
        backend, bench, feature = key
        cells = (bench, backend, feature, *values, delta, statuses.get(key, "unavailable"))
        rows.append("| " + " | ".join(label(cell) for cell in cells) + " |")
    rows += ["", "Per-metric breakdowns are in **Complete evidence**.", "", "</details>"]
    table = "\n".join(rows)
    # Leave room for the verdict, alerts and evidence link without cutting
    # Markdown tables or disclosure tags at GitHub's comment size limit.
    return table if len(table) <= 50000 else "All benchmark comparisons are in **Complete evidence**."


def compact_comment(run, jobs, evidence, lanes, problems):
    selection, targets, scopes = selection_plan(evidence)
    totals = defaultdict(Counter)
    thresholds = defaultdict(set)
    statuses = {}
    unique_lanes = {frozenset(lane.statuses): lane for lane in lanes}
    for lane in unique_lanes.values():
        totals[lane.backend].update(lane.counts)
        thresholds[lane.backend].add(lane.threshold)
        statuses.update(lane.statuses)

    raw = {(item.get("backend", "unknown"), item.get("benchmark_name", "unknown"), item.get("feature_name", "")): item
           for name, item in evidence if name == "result.json"}
    measured = {key: item["delta_pct"] for key, item in raw.items()
                if not any(item.get(field) for field in ("base_error", "head_error", "base_missing", "head_missing"))
                and isinstance(item.get("delta_pct"), (int, float)) and math.isfinite(item["delta_pct"])}
    expected = set()
    if targets is not None:
        for lane in targets["include"]:
            for target in lane["selected_targets"]:
                backend, manifest, bench = target.split(":", 2)
                expected.add((backend, str(PurePosixPath(manifest).parent / bench)))
    missing = expected - {key[:2] for key in raw}
    benchmark_scopes = scopes & {"micro", "postgres"}
    incomplete = (not selection or (benchmark_scopes and targets is None) or problems
                  or len(measured) != len(raw) or set(raw) != set(statuses)
                  or expected != {key[:2] for key in raw})
    scope_states = {scope: scope_status([job for job in jobs if job["name"].startswith(SCOPES[scope])])
                    for scope in SCOPES if scope in scopes}
    passed = sum(state == "passed" for state in scope_states.values())
    issues = [f"{scope} {state}" for scope, state in scope_states.items() if state != "passed"]
    counts = sum(totals.values(), Counter())
    unaccepted = counts["regressions"] - counts["accepted_regressions"]
    if incomplete:
        verdict = "Results incomplete"
    elif not expected:
        verdict = "No benchmarks selected"
    elif unaccepted:
        verdict = f"{unaccepted} unaccepted regression{'s' if unaccepted != 1 else ''}"
    elif counts["accepted_regressions"]:
        verdict = "All regressions accepted"
    elif issues or run.get("conclusion") != "success":
        verdict = "Performance checks incomplete"
    else:
        verdict = "0 regressions above threshold"
    rows = [MARKER, f"## Performance · {verdict}", ""]
    if issues or run.get("conclusion") != "success":
        rows += [" · ".join([f"**Workflow {escape(run.get('conclusion') or 'unavailable')}**", *issues]), ""]
    if missing or len(measured) != len(raw):
        unavailable = sorted({key[1] for key in missing} | {key[1] for key in raw.keys() - measured.keys()})
        rows += ["Missing measurements · " + short_list(unavailable), ""]
    if not selection or (benchmark_scopes and targets is None):
        rows += ["Benchmark selection evidence unavailable.", ""]
    elif set(raw) != set(statuses):
        rows += ["Benchmark verdicts and measurements could not be matched for every comparison.", ""]
    if problems:
        rows += ["Some evidence could not be read. See **Complete evidence** for the affected artifacts.", ""]
    for heading, state in (("Unaccepted regressions", "🔴 regression"), ("Accepted regressions", "🟠 accepted regression")):
        affected = [f"{key[1]} ({measured[key]:+.2f}%)" for key in sorted(measured, key=measured.get, reverse=True)
                    if statuses.get(key) == state]
        if affected:
            rows += [heading + " · " + short_list(affected), ""]
    if raw or expected or (scopes and selection):
        summary = []
        if raw or expected:
            summary.extend([f"{len(measured)} benchmarks measured", f"{counts['improved']} improved" if lanes else "verdicts unavailable"])
        if scope_states:
            summary.append(f"{passed}/{len(scope_states)} scopes passed")
        rows += [" · ".join([*summary, f"`{run['head_sha'][:7]}`"]), ""]
    if totals:
        rows += ["| Backend | Measured | Improved | Unaccepted | Accepted | Threshold |", "| --- | ---: | ---: | ---: | ---: | ---: |"]
        for backend in sorted(totals):
            count = totals[backend]
            limits = ", ".join(f"{value:g}%" for value in sorted(thresholds[backend]))
            rows.append(f"| {backend.title()} | {sum(key[0] == backend for key in measured)} | {count['improved']} | "
                        f"{count['regressions'] - count['accepted_regressions']} | {count['accepted_regressions']} | {limits} |")
        rows.append("")
    if measured and not unaccepted:
        changes = []
        slowest = max(measured, key=measured.get)
        if measured[slowest] > 0:
            changes.append(f"Largest slowdown {label(slowest[1])} **{measured[slowest]:+.2f}%**")
        fastest = min(measured, key=measured.get)
        if measured[fastest] < 0:
            changes.append(f"Largest improvement {label(fastest[1])} **{measured[fastest]:+.2f}%**")
        if changes:
            rows += [" · ".join(changes), ""]
    if raw:
        rows += [comparison_table(raw, measured, statuses), ""]
    return "\n".join([*rows, job_footer(run, jobs)])


def short_list(items):
    return ", ".join(label(item) for item in items[:3]) + (f" and {len(items) - 3} more" if len(items) > 3 else "")


def current_run(run, pr, runs):
    if pr["head"]["sha"] != run["head_sha"]:
        return False
    return not any(other["head_sha"] == run["head_sha"] and
                   (other["run_number"], other.get("run_attempt", 1)) > (run["run_number"], run.get("run_attempt", 1))
                   for other in runs)


def latest_participating_run(run, runs, jobs_for):
    """Ignored label events must neither replace reports nor fence useful work."""
    candidates = [candidate for candidate in runs if candidate["head_sha"] == run["head_sha"]]
    if not any(candidate["id"] == run["id"] for candidate in candidates):
        candidates.append(run)
    for candidate in sorted(candidates, key=lambda item: (item["run_number"], item.get("run_attempt", 1)), reverse=True):
        if candidate["status"] != "completed":
            return None
        if any(job.get("conclusion") != "skipped" for job in jobs_for(candidate)):
            return candidate
    return None


def report_comments(comments):
    matches = [comment for comment in comments if comment.get("user", {}).get("login") == "github-actions[bot]"
               and any(marker in comment.get("body", "") for marker in REPORT_MARKERS)]
    return sorted(matches, key=lambda comment: MARKER not in comment["body"])


def latest_run(base, run):
    recent = pages(f"{base}/actions/workflows/{run['workflow_id']}/runs?event=pull_request&head_sha={run['head_sha']}", "workflow_runs")
    return latest_participating_run(run, recent, lambda candidate: jobs_for(base, candidate))


def jobs_for(base, run):
    return pages(f"{base}/actions/runs/{run['id']}/jobs?filter=latest", "jobs")


def prepare(base, run_id, output, state):
    run = api(f"{base}/actions/runs/{run_id}")
    if (run["status"] != "completed" or run["event"] not in {"pull_request", "workflow_dispatch"}
            or run.get("path", "").split("@")[0] != ".github/workflows/benchmarks.yml"):
        return
    if run["event"] == "pull_request":
        run = latest_run(base, run)
        if run is None:
            return
    jobs = jobs_for(base, run)
    artifacts = pages(f"{base}/actions/runs/{run['id']}/artifacts", "artifacts")
    evidence, problems, lanes, breakdowns = [], [], [], []
    # Rerun artifact names are not always attempt-qualified. Only consume artifacts
    # created since this attempt started, including selection and failed-job evidence.
    for artifact in sorted(artifacts, key=lambda item: (item["created_at"], item["id"])):
        is_selection = artifact["name"].startswith("performance-selection") or artifact["name"].startswith("performance-target-selection")
        if (artifact.get("expired") or (not is_selection and artifact["created_at"] < run.get("run_started_at", run["created_at"]))
                or not artifact["name"].startswith(("performance-", "benchmark-selection-", "bench-result-", "bench-report-", "runtime-behavior", "template-schema-evidence"))):
            continue
        try:
            data = api(f"{base}/actions/artifacts/{artifact['id']}/zip", raw=True)
            if artifact["name"].startswith("bench-report-"):
                files = dict(read_evidence(data, lane_report=True))
                for result in lane_results(files, run["head_sha"]):
                    backend = result.backend
                    relative = Path("benchmark-details") / f"{int(artifact['id'])}-{backend}.md"
                    path = output.parent / relative
                    path.parent.mkdir(exist_ok=True)
                    path.write_text(files[f"report-{backend}.md"])
                    breakdowns.append(f"[{backend.title()} · {len(result.statuses)} comparisons]({relative.as_posix()})")
                    lanes.append(result)
                continue
            # Newest selection wins; a partial rerun may reuse its original plan.
            parsed = read_evidence(data)
            evidence = parsed + evidence if is_selection else evidence + parsed
        except (ValueError, KeyError, TypeError, OSError, subprocess.CalledProcessError, zipfile.BadZipFile) as error:
            problems.append(f"{artifact['name']}: {type(error).__name__}")
    body = render(run, jobs, evidence, artifacts, problems)
    if breakdowns:
        body += "\n## Benchmark metrics by lane\n\n" + "\n".join("- " + link for link in breakdowns) + "\n"
    output.write_text(body)
    if state and run["event"] == "pull_request":
        state.write_text(json.dumps({"run": run, "comment": compact_comment(run, jobs, evidence, lanes, problems)}))


def publish(base, state, evidence_url):
    run = state["run"]
    posted = state["comment"] + f" · [Complete evidence]({evidence_url})\n"
    prs = run.get("pull_requests", []) or pages(f"{base}/commits/{run['head_sha']}/pulls")
    for candidate in prs:
        pr = api(f"{base}/pulls/{int(candidate['number'])}")
        # Recheck after collecting evidence; a newer run may have started meanwhile.
        latest = latest_run(base, run)
        if (pr["state"] != "open" or latest is None or latest["id"] != run["id"]
                or latest.get("run_attempt", 1) != run.get("run_attempt", 1)
                or not current_run(run, pr, [latest])):
            continue
        comments = pages(f"{base}/issues/{pr['number']}/comments")
        previous_reports = report_comments(comments)
        previous = next(iter(previous_reports), None)
        if previous:
            api(f"{base}/issues/comments/{previous['id']}", method="PATCH", body={"body": posted})
        else:
            api(f"{base}/issues/{pr['number']}/comments", method="POST", body={"body": posted})
        for duplicate in previous_reports[1:]:
            api(f"{base}/issues/comments/{duplicate['id']}", method="DELETE")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--run-id", type=int)
    mode.add_argument("--publish", type=Path, metavar="STATE")
    parser.add_argument("--output", type=Path, default=Path("performance-report.md"))
    parser.add_argument("--comment-state", type=Path)
    parser.add_argument("--evidence-url")
    args = parser.parse_args()
    base = f"repos/{os.environ['GITHUB_REPOSITORY']}"
    if args.publish:
        if not args.evidence_url:
            parser.error("--publish requires --evidence-url from the report upload")
        publish(base, json.loads(args.publish.read_text()), args.evidence_url)
    else:
        prepare(base, args.run_id, args.output, args.comment_state)


if __name__ == "__main__":
    main()
