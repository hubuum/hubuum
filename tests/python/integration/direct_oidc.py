"""Prepare a direct OIDC candidate on a disposable, otherwise unconfigured Hubuum server."""
import argparse
import getpass
import http.client
import json
from pathlib import Path
import re
import ssl
import time
from urllib.parse import urlsplit
from uuid import UUID

CANDIDATES = "/api/v1/admin/runtime-settings/security-candidates"
INTERACTIONS = "/api/v1/auth/interactions"
CLIENT = "oidc-qa"


def candidate(provider, client_id, credential, retain):
    apple = provider == "apple"
    return {
        "group": "authentication", "expected_revision": 1,
        "providers": [{
            "name": provider, "kind": "oidc", "enabled": True, "source": "runtime",
            "configuration": {
                "issuer": "https://appleid.apple.com" if apple else "https://accounts.google.com",
                "client_id": client_id,
                "client_authentication": "client_secret_post" if apple else "client_secret_basic",
                "scopes": ["openid", "email", "name" if apple else "profile"],
                "signing_algorithms": ["RS256"],
                "membership": {"mode": "local_only", "refresh_interval_seconds": 300, "max_stale_seconds": 900},
                "admission": {"mode": "provision_without_grants"},
                "retain_refresh_tokens": retain,
                "credential": {"action": "replace", "value": credential},
            },
        }],
    }


def client_credential(options):
    with options.credential_file.open(encoding="utf-8") as source:
        value = source.read(16385).strip()
    if not value or len(value.encode()) > 16384:
        raise ValueError("Expected a nonempty credential of at most 16 KiB")
    if options.provider == "google":
        if "PRIVATE KEY" in value or value.startswith("{"):
            raise ValueError("Use only the Google web client's secret value")
        return value
    if not all(re.fullmatch("[A-Z0-9]{10}", field or "") for field in (options.team_id, options.key_id)):
        raise ValueError("Apple requires ten-character --team-id and --key-id values")
    if not value.startswith("-----BEGIN PRIVATE KEY-----"):
        raise ValueError("Expected an Apple PKCS#8 .p8 signing key")
    return json.dumps({"team_id": options.team_id, "key_id": options.key_id, "private_key": value})


class Qualification:
    def __init__(self, origin, ca):
        url = urlsplit(origin)
        if (url.scheme != "https" or not url.hostname or url.username is not None
                or url.path not in ("", "/") or url.query or url.fragment):
            raise ValueError("Use the HTTPS origin of a disposable Hubuum instance")
        self.origin = "https://" + url.netloc
        self.context = ssl.create_default_context(cafile=ca)

    def request(self, path, body=None, authorization=None, approval=None):
        headers = {"Content-Type": "application/json"}
        if authorization:
            headers["Authorization"] = authorization
        if approval:
            headers["X-Hubuum-Credential-Approval"] = approval
        connection = http.client.HTTPSConnection(urlsplit(self.origin).netloc, timeout=40, context=self.context)
        try:
            connection.request("GET" if body is None else "POST", path,
                               None if body is None else json.dumps(body).encode(), headers)
            response = connection.getresponse()
            if response.status == 429 and path.endswith("/status"):
                return {"state": "pending", "backoff": int(response.getheader("Retry-After", "5"))}
            if response.status not in (200, 201, 204):
                raise RuntimeError(f"Hubuum returned HTTP {response.status} for {path}")
            return json.loads(response.read(1024 * 1024) or b"{}")
        finally:
            connection.close()

    def verify(self, admin, candidate_id, provider_id):
        interaction = self.request(INTERACTIONS, {
            "client_id": CLIENT, "provider_id": provider_id, "purpose": "provider_verification",
            "delivery": "poll", "candidate_id": candidate_id,
        }, admin)
        next_step = interaction["next"]
        if next_step["verification_uri"] != self.origin + INTERACTIONS + "/browser":
            raise RuntimeError("Browser origin or verification path differs from the target server")
        print("Open", next_step["verification_uri"], "and enter", next_step["user_code"], flush=True)
        path = INTERACTIONS + "/" + str(UUID(interaction["id"]))
        authorization = "Hubuum-Interaction " + interaction["redemption_secret"]
        interval = max(1, interaction["interval_seconds"])
        deadline = time.monotonic() + 300
        while time.monotonic() + interval < deadline:
            time.sleep(interval)
            status = self.request(path + "/status", {"client_id": CLIENT}, authorization)
            if status["state"] == "ready":
                result = self.request(path + "/complete", {"client_id": CLIENT}, authorization)
                if "access_token" in result or result["candidate"]["state"] != "verified":
                    raise RuntimeError("Expected a verified candidate without a user session")
                return result["candidate"]["verification_receipt"]
            if status["state"] != "pending":
                raise RuntimeError("Sign-in was denied or expired")
            interval = max(interval, status.get("backoff", 0))
        raise RuntimeError("Verification timed out")

    def run(self, document, activate):
        methods = self.request("/api/v1/auth/methods")["methods"]
        if [item["provider_id"] for item in methods] != ["local"]:
            raise RuntimeError("Use a fresh test server with only local authentication")
        password = getpass.getpass("Disposable Hubuum admin password: ")
        admin = "Bearer " + self.request("/api/v1/auth/login", {
            "name": "admin", "password": password, "client_id": CLIENT,
        })["access_token"]
        try:
            created = self.request(CANDIDATES, document, admin)
            provider_id = str(UUID(created["providers"][0]["provider_id"]))
            candidate_id = str(UUID(created["id"]))
            print("Register this exact callback", self.origin + "/api/v1/auth/callbacks/" + provider_id)
            input("Press Enter once the registration is saved. ")
            receipt = self.verify(admin, candidate_id, provider_id)
            print("Verified the candidate without issuing a login session.")
            if not activate:
                return
            if input("Type ACTIVATE to enable this provider on the disposable server. ") != "ACTIVATE":
                return
            operation = {"kind": "activate_security_candidate", "candidate_id": candidate_id,
                         "group": "authentication", "expected_revision": 1}
            approval = self.request("/api/v1/iam/credential-approvals",
                                    {"password": password, "operation": operation}, admin)
            self.request(f"{CANDIDATES}/{candidate_id}/activate",
                         {"expected_revision": 1, "verification_receipt": receipt}, admin, approval["approval"])
            methods = self.request("/api/v1/auth/methods")["methods"]
            if not any(item["provider_id"] == provider_id and item["kind"] == "oidc"
                       and item["fresh_authentication"] is False for item in methods):
                raise RuntimeError("Unexpected authentication capabilities after activation")
            print("Activated for web and CLI tests. Provider UUID", provider_id)
        finally:
            self.request("/api/v1/auth/logout", {}, admin)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("provider", choices=("google", "apple"))
    parser.add_argument("--client-id", required=True)
    parser.add_argument("--team-id")
    parser.add_argument("--key-id")
    parser.add_argument("--credential-file", type=Path)
    parser.add_argument("--origin")
    parser.add_argument("--ca-file", type=Path)
    parser.add_argument("--retain-refresh-tokens", action="store_true")
    parser.add_argument("--activate", action="store_true")
    parser.add_argument("--plan", action="store_true", help="Print a redacted candidate without reading credentials or contacting a server")
    options = parser.parse_args(argv)
    if options.plan:
        print(json.dumps(candidate(options.provider, options.client_id, "<redacted>", options.retain_refresh_tokens), indent=2))
        return
    if not options.origin or not options.credential_file:
        parser.error("Live checks require --origin and --credential-file")
    qualification = Qualification(options.origin, options.ca_file)
    document = candidate(options.provider, options.client_id, client_credential(options), options.retain_refresh_tokens)
    qualification.run(document, options.activate)
