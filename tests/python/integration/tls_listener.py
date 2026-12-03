"""Verify both packaged HTTPS listeners with a certificate-checked hybrid handshake."""

import argparse
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


def verify(server, backend, directory, client):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]

    env = dict(os.environ, HUBUUM_BIND_IP="127.0.0.1", HUBUUM_BIND_PORT=str(port),
               HUBUUM_TLS_BACKEND=backend, HUBUUM_TLS_CERT_PATH=str(directory / "cert.pem"),
               HUBUUM_TLS_KEY_PATH=str(directory / "key.pem"),
               HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF="tls-test",
               HUBUUM_RUNTIME_SETTINGS_KEY_TLS_TEST="0123456789abcdef0123456789abcdef")
    with subprocess.Popen([server], env=env) as process:
        try:
            deadline = time.monotonic() + 30
            while process.poll() is None and time.monotonic() < deadline:
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except OSError:
                    time.sleep(0.2)
            else:
                raise RuntimeError(f"{backend} listener failed to start")
            # Offering exactly one group makes a successful fallback impossible.
            result = subprocess.run(
                [*client, "s_client", "-connect", f"127.0.0.1:{port}", "-servername", "localhost",
                 "-verify_hostname", "localhost", "-verify_return_error", "-CAfile", "cert.pem",
                 "-tls1_3", "-groups", "X25519MLKEM768", "-brief"],
                input="", text=True, cwd=directory, capture_output=True, timeout=20,
            )
            report = result.stdout + result.stderr
            if result.returncode or "TLSv1.3" not in report or "X25519MLKEM768" not in report:
                raise RuntimeError(f"{backend} hybrid negotiation failed:\n{report}")
            print(f"{backend}: {report}", flush=True)
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--openssl-image", help="Run the OpenSSL 3.5+ probe in a host-network container")
    args = parser.parse_args(argv)
    if not os.environ.get("HUBUUM_DATABASE_URL"):
        parser.error("set HUBUUM_DATABASE_URL to a migrated disposable database")
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp).resolve()
        subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
             "-out", "cert.pem", "-keyout", "key.pem"],
            cwd=directory, check=True, capture_output=True,
        )
        client = ["openssl"]
        if args.openssl_image:
            client = ["docker", "run", "--rm", "-i", "--network", "host", "-w", "/tls",
                      "-v", f"{directory}/cert.pem:/tls/cert.pem:ro",
                      "--entrypoint", "openssl", args.openssl_image]
        for backend in ("openssl", "rustls"):
            verify(args.server.resolve(), backend, directory, client)
    return 0
