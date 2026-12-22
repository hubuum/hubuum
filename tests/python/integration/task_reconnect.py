"""Read a queued export and collection archive result after logout and API restart."""

import argparse
import base64
from datetime import UTC, datetime, timedelta
import hashlib
import json
import secrets
import time
from urllib.request import Request
from uuid import UUID

from integration.corpus import Api, Deployment, POSTGRES_IMAGE, require, wait_for


class ReconnectDeployment(Deployment):
    role = "api"

    def environment(self, database):
        return [*super().environment(database),
                "--env", f"HUBUUM_RUNTIME_ROLE={self.role}",
                "--env", "HUBUUM_ARCHIVE_RESULT_RETENTION_SECONDS=172800",
                "--env", "HUBUUM_EXPORT_OUTPUT_RETENTION_HOURS=48"]

    def run_worker(self):
        self.role = "worker"
        name = self.name + "-worker"
        self.containers.append(name)
        self.docker("run", "--detach", "--name", name, "--network", self.name,
                    *self.environment("source"), self.image)
        self.role = "api"
        return name

    def task_succeeded(self, task_id):
        # Only observe the disposable database, while no API process is running.
        require(type(task_id) is int and task_id > 0, "Invalid task reference")
        status = self.docker(
            "exec", self.name + "-db", "psql", "-XAt", "-U", "corpus", "-d", "source",
            "-c", f"SELECT status FROM tasks WHERE id = {task_id}",
        ).stdout.strip()
        require(status in {"queued", "running", "validating", "succeeded"},
                f"Task entered unexpected status {status!r}")
        return status == "succeeded"


def sign_in(origin, name, password):
    reader = Api(origin)
    credentials = reader.post("/api/v1/auth/login", {
        "client_id": "reconnect-test", "name": name, "password": password,
    }, expected=(200,))
    reader.token = credentials["access_token"]
    return reader, credentials["session_id"]


def submit_archive(owner, collection):
    capabilities = owner.get("/api/v1/config/lifecycle")["archive_queries"]
    require(all(capabilities[mode] == "available" for mode in ("exact_version", "as_of")),
            "Collection archive reads are unavailable on the packaged listener")
    query = {"collection_id": collection["id"],
             "point": {"kind": "as_of", "at": datetime.now(UTC).isoformat()}}
    route = "/api/v1/archive-queries"
    owner.request("POST", route, query, expected=(400,))
    key = {"Idempotency-Key": "reconnect-archive-query"}
    reference, headers = owner.request("POST", route, query, (202,), key)
    identity = str(UUID(reference["task_identity"]))
    require(headers["Location"] == f"/api/v1/tasks/{reference['id']}"
            and f"</api/v1/archive-queries/{identity}/output>" in headers["Link"],
            "Archive submission did not return its status and download URLs")
    replay, _ = owner.request("POST", route, query, (202,), key)
    require(replay == reference, "An archive retry changed the task identity")
    return reference


def read_archive(reader, reference, collection):
    tasks = reader.get("/api/v1/tasks?kind=archive_query&status=succeeded&output_state=available&limit=10")
    found = [task for task in tasks if task["task_identity"] == reference["task_identity"]]
    require(len(found) == 1 and found[0]["id"] == reference["id"],
            "Fresh-session discovery lost the original archive task")
    path = found[0]["links"]["archive_output"]
    request = Request(reader.base + path, headers={
        "Authorization": "Bearer " + reader.token, "Accept-Encoding": "gzip",
    })
    with reader.opener.open(request, timeout=30) as response:
        body = response.read()
        headers = response.headers
        digest = base64.b64encode(hashlib.sha256(body).digest()).decode("ascii")
        require(response.status == 200 and headers["Content-Digest"] == f"sha-256=:{digest}:"
                and int(headers["Content-Length"]) == len(body)
                and headers["Content-Encoding"] == "identity", "Archive wire digest or size mismatch")
        ready = datetime.fromisoformat(headers["X-Hubuum-Result-Ready-At"])
        expires = datetime.fromisoformat(headers["X-Hubuum-Result-Expires-At"])
        require(ready <= datetime.now(UTC) < expires and expires - ready >= timedelta(hours=48),
                "Archive result lost its configured availability window")
    document = json.loads(body)
    require(document["coverage"] == "complete" and document["capture_id"] == reference["task_identity"]
            and document["catalog_generation"] >= 0 and document["row"]["collection"]["id"] == collection["id"],
            "Download did not return the original collection capture")
    return path


def verify(deployment, next_day=False):
    deployment.admin("source", "--migrate")
    api = deployment.start_api("source")
    admin = deployment.login(api, "source", "admin")
    password = secrets.token_urlsafe(24)
    name = "reconnect-owner"
    user = admin.create_user({"name": name, "password": password,
                              "email": f"{name}@example.invalid", "proper_name": name})
    other_name = "reconnect-outsider"
    other_password = secrets.token_urlsafe(24)
    admin.create_user({"name": other_name, "password": other_password,
                       "email": f"{other_name}@example.invalid", "proper_name": other_name})
    group = admin.post("/api/v1/iam/groups", {"groupname": "export-owners",
                                               "description": "Reconnect fixture"})
    admin.post(f"/api/v1/iam/groups/{group['id']}/members/{user['id']}")
    collection = admin.post("/api/v1/collections", {
        "name": "reconnect-collection", "group_id": group["id"], "description": "Retained marker",
    })
    admin.post("/api/v1/auth/logout", {}, expected=(200,))

    owner, first_session = sign_in(api.base, name, password)
    task = owner.post("/api/v1/exports", {"scope": {"kind": "collections"}}, expected=(202,))
    require(task["status"] == "queued", "Export must still be queued before logout")
    archive = submit_archive(owner, collection)
    owner.post("/api/v1/auth/logout", {}, expected=(200,))
    owner.request("GET", task["links"]["task"], expected=(401,))

    # Both runtime processes serving the next request are created after submission.
    previous = deployment.api_container
    deployment.stop_api()
    deployment.docker("rm", previous)
    worker = deployment.run_worker()
    wait_for("background export completion without a login", lambda: deployment.task_succeeded(task["id"]))
    wait_for("background archive completion without a login", lambda: deployment.task_succeeded(archive["id"]))
    deployment.docker("stop", worker)
    if next_day:
        print("Warm result ready. Waiting 25 hours before a fresh login. "
              f"Started {datetime.now(UTC).isoformat()}.", flush=True)
        time.sleep(timedelta(hours=25).total_seconds())
    restarted = deployment.start_api("source")
    reader, new_session = sign_in(restarted.base, name, password)
    require(new_session != first_session, "Expected an independent login")
    discovered = reader.get("/api/v1/tasks?kind=export&status=succeeded&limit=10")
    identity = str(UUID(task["task_identity"]))
    require(any(item["task_identity"] == identity for item in discovered), "Completed export is missing")
    identity_query = f"/api/v1/tasks?task_identity={identity}&include_total=true"
    exact = reader.get(identity_query)
    require([(item["id"], item["task_identity"]) for item in exact] == [(task["id"], identity)],
            "Stable lookup returned a different task after login")
    details = reader.get(task["links"]["task"])
    require(details["task_identity"] == identity and details["status"] == "succeeded", "Wrong durable task")
    finished = datetime.fromisoformat(details["finished_at"])
    readable_until = datetime.fromisoformat(details["details"]["export"]["output_expires_at"])
    require(readable_until - finished > timedelta(hours=24), "Output lacks its next-day window")
    if next_day:
        observed = datetime.now(UTC)
        require(finished.replace(tzinfo=UTC) + timedelta(hours=24) < observed
                < readable_until.replace(tzinfo=UTC),
                "Fresh-session read must occur after 24 hours and before the original expiry")
    result = reader.get(details["links"]["export_output"])
    require(any(item["id"] == collection["id"] and item["name"] == collection["name"]
                for item in result["items"]), "Export lost its collection across sessions")
    archive_output = read_archive(reader, archive, collection)

    outsider, _ = sign_in(restarted.base, other_name, other_password)
    visible = outsider.get("/api/v1/tasks?kind=export&status=succeeded&limit=10")
    require(outsider.get(identity_query) == [], "Stable lookup exposed another principal's task")
    require(all(item["id"] != task["id"] for item in visible), "Another owner discovered the task")
    outsider.request("GET", details["links"]["export_output"], expected=(403, 404))
    outsider.request("GET", archive_output, expected=(404,))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="hubuum-server:verify")
    parser.add_argument("--postgres-image", default=POSTGRES_IMAGE)
    parser.add_argument("--next-day", action="store_true",
                        help="Wait 25 real hours after completion before restarting the API and signing in")
    args = parser.parse_args(argv)
    with ReconnectDeployment(args.image, args.postgres_image) as deployment:
        verify(deployment, args.next_day)
    print("A fresh login discovered and read the export and archive result completed while the API was stopped.")
