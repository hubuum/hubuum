"""Operator handoff, polling and redaction tests for direct OIDC qualification."""
from contextlib import redirect_stdout
from io import StringIO
import json
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from integration import direct_oidc as oidc


class DirectOidcTests(unittest.TestCase):
    def test_plan_reads_no_credentials_and_never_contacts_a_server(self):
        for provider, method in (("apple", "client_secret_post"), ("google", "client_secret_basic")):
            with self.subTest(provider=provider), redirect_stdout(StringIO()) as output:
                oidc.main([provider, "--plan", "--client-id", "fixture", "--credential-file", "/absent"])
                config = json.loads(output.getvalue())["providers"][0]["configuration"]
                self.assertEqual(config["credential"]["value"], "<redacted>")
                self.assertEqual(config["client_authentication"], method)
                self.assertEqual(config["membership"]["mode"], "local_only")

    def test_reject_insecure_or_ambiguous_server_address(self):
        for url in ("http://localhost", "https://user@example.org", "https://example.org/admin",
                    "https://example.org/?redirect=x", "https://example.org/#fragment"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                oidc.Qualification(url, None)

    def test_polling_respects_backoff_without_disclosing_redemption_secret(self):
        fixture = oidc.Qualification("https://test.example", None)
        fixture.request = Mock(side_effect=[
            {"id": str(uuid4()), "interval_seconds": 3, "redemption_secret": "never-print",
             "next": {"user_code": "ABCD", "verification_uri": fixture.origin + oidc.INTERACTIONS + "/browser"}},
            {"state": "pending", "backoff": 17}, {"state": "ready"},
            {"candidate": {"state": "verified", "verification_receipt": "protected-receipt"}},
        ])
        with patch.object(oidc.time, "sleep") as sleep, redirect_stdout(StringIO()) as output:
            self.assertEqual(fixture.verify("admin", "candidate", "provider"), "protected-receipt")
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [3, 17])
        self.assertNotIn("never-print", output.getvalue())
        self.assertNotIn("protected-receipt", output.getvalue())

    def test_default_run_stops_after_verification_and_logs_out(self):
        fixture = oidc.Qualification("https://test.example", None)
        fixture.request = Mock(side_effect=[
            {"methods": [{"provider_id": "local"}]}, {"access_token": "secret"},
            {"providers": [{"provider_id": str(uuid4())}], "id": str(uuid4())}, {},
        ])
        with patch.object(oidc.getpass, "getpass", return_value="password"), patch("builtins.input"), \
                patch.object(fixture, "verify", return_value="receipt"), redirect_stdout(StringIO()):
            fixture.run({}, False)
        self.assertEqual([call.args[0] for call in fixture.request.call_args_list],
                         ["/api/v1/auth/methods", "/api/v1/auth/login", oidc.CANDIDATES, "/api/v1/auth/logout"])

    def test_refuse_existing_provider_before_requesting_credentials(self):
        fixture = oidc.Qualification("https://test.example", None)
        fixture.request = Mock(return_value={"methods": [{"provider_id": str(uuid4())}]})
        with self.assertRaises(RuntimeError):
            fixture.run({}, True)
        fixture.request.assert_called_once_with("/api/v1/auth/methods")

    def test_activation_requires_confirmation_and_uses_only_the_verified_candidate(self):
        provider, candidate = str(uuid4()), str(uuid4())
        for reply in ("", "ACTIVATE"):
            fixture = oidc.Qualification("https://test.example", None)
            replies = [
                {"methods": [{"provider_id": "local"}]}, {"access_token": "admin-token"},
                {"providers": [{"provider_id": provider}], "id": candidate},
            ]
            if reply:
                replies.extend([{"approval": "approval-key"}, {}, {
                    "methods": [{"provider_id": provider, "kind": "oidc", "fresh_authentication": False}],
                }])
            fixture.request = Mock(side_effect=[*replies, {}])
            with self.subTest(reply=reply), patch.object(oidc.getpass, "getpass", return_value="password"), \
                    patch("builtins.input", side_effect=["", reply]), redirect_stdout(StringIO()) as output, \
                    patch.object(fixture, "verify", return_value="verification-secret") as verify:
                fixture.run({}, True)
                verify.assert_called_once_with("Bearer admin-token", candidate, provider)
                calls = fixture.request.call_args_list
                self.assertEqual(calls[-1].args[0], "/api/v1/auth/logout")
                if reply:
                    self.assertEqual(calls[3].args[1]["operation"]["candidate_id"], candidate)
                    self.assertEqual(calls[4].args, (
                        f"{oidc.CANDIDATES}/{candidate}/activate",
                        {"expected_revision": 1, "verification_receipt": "verification-secret"},
                        "Bearer admin-token", "approval-key",
                    ))
                else:
                    self.assertEqual(len(calls), 4)
                for secret in ("password", "admin-token", "verification-secret", "approval-key"):
                    self.assertNotIn(secret, output.getvalue())
