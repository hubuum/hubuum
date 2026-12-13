"""Run rollout and updater failure paths against a local Compose fixture."""

import json
import shutil
import subprocess
import sys

from support import ROOT
from support.installer import pin_fixture_scripts
from support.installer import InstallerFixture


ENGINE = r'''
import json
import os
from pathlib import Path
import sys

args = sys.argv[1:]
with open(os.environ["COMMAND_LOG"], "a") as log:
    log.write(json.dumps(args) + "\n")
path = Path(os.environ["ROLLOUT_STATE"])
state = json.loads(path.read_text())
profiles = []
if args[0] == "compose":
    args = args[1:]
    while args[0] in ("--env-file", "-f", "--profile"):
        if args[0] == "--profile":
            profiles.append(args[1])
        args = args[2:]
command = args[0]
if command == "run" and "hubuum-migrate" in args and state["provider"] == "podman" and "administration" not in profiles:
    sys.exit("missing services [hubuum-migrate]")
containers = state["containers"]
if command == "ps":
    if state.get("discovery_failure") == "ps":
        sys.exit(1)
    if "--help" in args:
        print("--all" if state["provider"] == "docker" else "--quiet")
    else:
        if state["provider"] == "podman" and "-a" in args:
            sys.exit("this podman-compose version does not support -a")
        for service, status in containers.items():
            if status == "running" or "-a" in args or state["provider"] == "podman":
                print("container-" + service)
elif command == "inspect":
    if state.get("discovery_failure") == "inspect":
        sys.exit(1)
    service = args[-1].removeprefix("container-")
    if "Config.Labels" in args[2]:
        print(service)
    elif ".State.Running" in args[2]:
        print("true" if containers[service] == "running" else "false")
    elif "NetworkSettings" in args[2]:
        print("Caddy IP: 172.30.42.50")
    elif ".Dependencies" not in args[2]:
        print("unhealthy" if service == state.get("unhealthy") else
              "healthy" if containers[service] == "running" else "exited")
elif command == "run" and args[-1] == "--migration-mode":
    print(state.get("mode", "rolling"))
    sys.exit(state.get("preflight_status", 0))
elif command == "run" and args[-1] == "--migrate":
    state["migrated"] = True
    path.write_text(json.dumps(state))
elif command == "port":
    print("443/tcp -> 0.0.0.0:443")
elif command in ("up", "stop"):
    services = [arg for arg in args[1:] if arg in (
        "caddy", "postgres", "valkey", "hubuum-api", "hubuum-api-standby", "hubuum-web", "hubuum-web-standby",
        "hubuum-restore-executor", "prometheus", "grafana")]
    if command == "up" and "prometheus" in services and state.get("monitoring_start_failure"):
        sys.exit(1)
    for service in services:
        containers[service] = "running" if command == "up" else "exited"
    path.write_text(json.dumps(state))
elif command == "exec" and "wget" in args:
    print(json.dumps([{"address": address, "fails": 0} for address in (
        "hubuum-api:8080", "hubuum-api-standby:8080", "hubuum-web:3000", "hubuum-web-standby:3000")]))
'''


PROBE_CURL = r'''
import json
import os
from pathlib import Path
import sys

args = sys.argv[1:]
if "--resolve" not in args:
    os.execv(Path(__file__).with_name("download"), sys.argv)
with open(os.environ["COMMAND_LOG"], "a") as log:
    log.write(json.dumps(["curl", *args]) + "\n")
state = json.loads(Path(os.environ["ROLLOUT_STATE"]).read_text())
url = args[-1]
phase = "after" if state.get("migrated") else "before"
scheme = url.split(":")[0]
reply = state.get(phase, {}).get(scheme)
if reply is None:
    if scheme == "http":
        reply = "308 " + url.replace("http:", "https:", 1)
    else:
        reply = "200 " if url.endswith("/healthz") else "307 /login"
if isinstance(reply, int):
    sys.exit(reply)
print(reply)
'''


class RolloutTests(InstallerFixture):
    def setUp(self):
        super().setUp()
        self.state = self.root / "rollout-state.json"
        self.environment["ROLLOUT_STATE"] = str(self.state)
        self.environment.pop("HUBUUM_ROLLOUT_REQUIRE_PREFLIGHT", None)
        self.environment.update({
            "INSTALL_MODE": "backend", "DATABASE_MANAGED": "false",
            "MONITORING_ENABLED": "false", "HUBUUM_ROLLOUT_HEALTH_TIMEOUT_SECONDS": "1",
            "HUBUUM_ROLLOUT_CADDY_TIMEOUT_SECONDS": "1",
        })
        self.engine = self.root / "bin/docker"
        self.engine.write_text(f"#!{sys.executable}\n" + ENGINE)
        shutil.copy(self.engine, self.root / "bin/podman")
        shutil.copy(ROOT / "scripts/single-host-rollout.sh", self.scripts)
        pin_fixture_scripts(self.scripts)
        curl = self.root / "bin/curl"
        curl.rename(curl.with_name("download"))
        curl.write_text(f"#!{sys.executable}\n" + PROBE_CURL)
        curl.chmod(0o755)

    def configure(self, provider="docker", status="exited", monitoring=False, **settings):
        containers = {} if status == "missing" else {
            service: status for service in (
                "caddy", "hubuum-api", "hubuum-api-standby", "hubuum-restore-executor")
        }
        if monitoring:
            containers.update({"prometheus": "running", "grafana": "running"})
        self.state.write_text(json.dumps({
            "provider": provider, "containers": containers, **settings,
        }))
        self.commands.write_text("")

    def rollout(self, **environment):
        return subprocess.run(
            ["bash", "-euo", "pipefail", "-c", '''
ENGINE_PATH="$1"
COMPOSE_CMD=("$ENGINE_PATH" compose)
source "$2"
hubuum_rollout
''', "rollout-test", str(self.engine), str(ROOT / "scripts/single-host-rollout.sh")],
            env=self.environment | environment, text=True, capture_output=True, timeout=15,
        )

    def recorded_commands(self):
        return [json.loads(line) for line in self.commands.read_text().splitlines()]

    def test_updater_probes_published_ports_around_rollout(self):
        for mode, host, path in (("all", "web.example.invalid", "/"),
                                 ("backend", "api.example.invalid", "/healthz")):
            with self.subTest(mode=mode):
                self.seed_legacy_installation()
                env = self.installation / ".env"
                env.write_text(env.read_text().replace("INSTALL_MODE=all", f"INSTALL_MODE={mode}"))
                self.configure(status="running")
                self.update()
                commands = self.recorded_commands()
                probes = [c for c in commands if c[0] == "curl"]
                self.assertEqual([c[-1] for c in probes], [f"http://{host}{path}", f"https://{host}{path}"] * 2)
                for c in probes:
                    port = 443 if c[-1].startswith("https:") else 80
                    self.assertEqual(c[c.index("--resolve") + 1], f"{host}:{port}:127.0.0.1")
                    self.assertEqual(c[c.index("--noproxy") + 1], "*")
                    self.assertEqual(c[1], "--disable")
                    self.assertNotIn("--insecure", c)
                    self.assertNotIn("-k", c)
                milestones = [c[-1] for c in commands if c[0] == "curl" or c[-1] in ("--migrate", "--migration-mode")]
                self.assertEqual(milestones[2:4], ["--migration-mode", "--migrate"])

    def test_broken_publication_blocks_update_before_migration(self):
        for fault in ({"http": 7}, {"http": "308 https://another.invalid/"},
                      {"https": 60}, {"https": "503 "}):
            with self.subTest(fault=fault):
                self.seed_legacy_installation()
                self.configure(status="running", before=fault)
                # The active frontend makes a 503 an error even before rollout.
                state = json.loads(self.state.read_text())
                state["containers"]["hubuum-web"] = "running"
                self.state.write_text(json.dumps(state))
                result = self.run_script("update-single-host.sh", success=False)
                self.assertIn("failed before rollout", result.stderr)
                self.assertIn("172.30.42.50", result.stderr)
                self.assertIn("0.0.0.0:443", result.stderr)
                self.assertFalse(any(c[-1] == "--migration-mode" for c in self.recorded_commands()))

    def test_stopped_stack_must_pass_post_update_probe(self):
        self.seed_legacy_installation()
        self.configure(provider="podman", status="exited", mode="offline", after={"https": "502 "})
        result = self.run_script("update-single-host.sh", "--engine", "podman", success=False)
        self.assertNotIn("before rollout", result.stdout)
        self.assertIn("failed after rollout", result.stderr)
        self.assertNotIn("Hubuum rolled via", result.stdout)

    def test_gateway_error_allows_recovery_when_replicas_are_stopped(self):
        self.seed_legacy_installation()
        self.configure(status="exited", mode="offline", before={"https": "503 "})
        state = json.loads(self.state.read_text())
        state["containers"]["caddy"] = "running"
        self.state.write_text(json.dumps(state))
        result = self.run_script("update-single-host.sh")
        self.assertIn("continuing recovery of hubuum-web", result.stdout)
        self.assertIn("after rollout", result.stdout)

    def assert_preflight_only(self):
        commands = self.recorded_commands()
        self.assertEqual(sum(command[-1] == "--migration-mode" for command in commands), 1)
        mutations = [command for command in commands
                     if any(verb in command for verb in ("run", "up", "start", "stop", "rm"))]
        self.assertEqual(len(mutations), 1, mutations)
        self.assertEqual(mutations[0][-1], "--migration-mode")

    def test_stopped_deployment_rejects_failed_or_invalid_preflight(self):
        for provider in ("docker", "podman"):
            for settings in ({"preflight_status": 1}, {"mode": "invalid"}):
                with self.subTest(provider=provider, settings=settings):
                    self.configure(provider, **settings)
                    result = self.rollout()
                    self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assert_preflight_only()

    def test_stopped_deployment_recovers_after_successful_preflight(self):
        for provider in ("docker", "podman"):
            for mode in ("rolling", "offline"):
                with self.subTest(provider=provider, mode=mode):
                    self.configure(provider, mode=mode)
                    result = self.rollout()
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    commands = self.recorded_commands()
                    self.assertEqual(sum(c[-1] == "--migration-mode" for c in commands), 1)
                    preflight = next(i for i, c in enumerate(commands) if c[-1] == "--migration-mode")
                    stop = next(i for i, c in enumerate(commands) if "stop" in c)
                    migrate = next(i for i, c in enumerate(commands) if c[-1] == "--migrate")
                    self.assertLess(preflight, stop)
                    self.assertLess(stop, migrate)
                    self.assertTrue(all(status == "running" for status in
                                        json.loads(self.state.read_text())["containers"].values()))

    def test_container_discovery_errors_block_rollout(self):
        for failure in ("ps", "inspect"):
            with self.subTest(failure=failure):
                self.configure(discovery_failure=failure)
                self.assertNotEqual(self.rollout().returncode, 0)
                self.assertFalse(any(verb in command for command in self.recorded_commands()
                                     for verb in ("run", "up", "stop")))

    def test_podman_rollout_reconciles_split_roles_with_profiled_migrator(self):
        self.configure(provider="podman", status="running")
        result = self.rollout(DATABASE_MANAGED="true", DATABASE_ROLE_MODE="split")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        commands = self.recorded_commands()
        self.assertTrue(any(command[-1] == "--database-role-setup-sql" for command in commands))

    def test_updater_requires_preflight_after_containers_are_removed(self):
        for provider in ("docker", "podman"):
            with self.subTest(provider=provider):
                self.seed_legacy_installation()
                self.configure(provider, status="missing", preflight_status=1)
                result = self.run_script("update-single-host.sh", "--engine", provider, success=False)
                self.assertIn("migration preflight failed", result.stderr)
                changes = [c for c in self.recorded_commands()
                           if any(verb in c for verb in ("run", "up", "start", "stop", "rm"))]
                self.assertEqual([c[-1] for c in changes], ["postgres", "--migration-mode"])
                self.assertIn("--no-recreate", changes[0])

    def test_reinstall_reads_retained_database_before_starting_application(self):
        for provider in ("docker", "podman"):
            for status in ("missing", "exited"):
                with self.subTest(provider=provider, status=status):
                    self.seed_legacy_installation()
                    self.configure(provider, status="missing")
                    if status == "exited":
                        state = json.loads(self.state.read_text())
                        state["containers"]["postgres"] = status
                        self.state.write_text(json.dumps(state))
                    self.run_script("install-single-host.sh", "--engine", provider, "--no-pull", "--no-systemd")
                    commands = self.recorded_commands()
                    startup = next(i for i, c in enumerate(commands) if "up" in c and c[-1] == "postgres")
                    preflight = next(i for i, c in enumerate(commands) if c[-1] == "--migration-mode")
                    migrate = next(i for i, c in enumerate(commands) if c[-1] == "--migrate")
                    self.assertLess(startup, preflight)
                    self.assertLess(preflight, migrate)

    def test_fresh_install_can_bootstrap_before_migrator_roles_exist(self):
        self.configure(status="missing", preflight_status=1)
        result = self.rollout()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(any(command[-1] == "--migrate" for command in self.recorded_commands()))
        self.assertFalse(any(command[-1] == "--migration-mode" for command in self.recorded_commands()))

    def test_monitoring_failures_abort_initial_and_offline_startup(self):
        for status in ("missing", "exited"):
            for failure in ({"monitoring_start_failure": True},
                            {"unhealthy": "prometheus"}, {"unhealthy": "grafana"}):
                with self.subTest(status=status, failure=failure):
                    self.configure(status=status, mode="offline", monitoring=True, **failure)
                    result = self.rollout(MONITORING_ENABLED="true")
                    self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertFalse(any("up" in command and command[-1] == "caddy"
                                         for command in self.recorded_commands()))
