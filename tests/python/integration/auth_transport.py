"""Record a certificate-verified TLS handshake from this machine to a named peer."""

import argparse
import ipaddress
import json
from pathlib import Path
import re
import subprocess


def verify_peer(host, port, *, cafile=None, starttls=None):
    try:
        ipaddress.ip_address(host)
    except ValueError:
        identity = ["-servername", host, "-verify_hostname", host]
    else:
        identity = ["-verify_ip", host]
    address = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    args = ["openssl", "s_client", "-connect", address, *identity, "-verify_return_error", "-showcerts"]
    if cafile:
        args.extend(["-CAfile", str(cafile)])
    if starttls:
        args.extend(["-starttls", starttls])
    handshake = subprocess.run(args, input="", text=True, capture_output=True, timeout=15)
    # The full s_client transcript may contain session secrets. Emit only the fields below.
    if handshake.returncode:
        raise RuntimeError(f"Verified TLS handshake to {address} failed")
    transcript = handshake.stdout + handshake.stderr
    leaf = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", transcript, re.S)
    negotiated = re.search(r"^(?:New|Reused), (TLSv[\d.]+), Cipher is (\S+)", transcript, re.M)
    group = re.search(r"^(?:Negotiated TLS1\.3 group|(?:Server|Peer) Temp Key): (.+)$", transcript, re.M)
    if not leaf or not negotiated:
        raise RuntimeError(f"OpenSSL omitted the certificate or negotiated protocol for {address}")
    cert = subprocess.run(["openssl", "x509", "-noout", "-text"], input=leaf[0],
                          capture_output=True, text=True, check=True, timeout=5)
    signature = re.search(r"^\s*Signature Algorithm: (\S+)", cert.stdout, re.M)
    if not signature:
        raise RuntimeError(f"OpenSSL omitted the certificate signature for {address}")
    return {"host": host, "port": port, "protocol": negotiated[1], "cipher": negotiated[2],
            "group": group[1].strip() if group else None, "leaf_certificate_signature": signature[1]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("--port", type=int, default=443)
    parser.add_argument("--cafile", type=Path)
    parser.add_argument("--starttls", choices=("postgres", "ldap"))
    args = parser.parse_args(argv)
    print(json.dumps(verify_peer(args.host, args.port, cafile=args.cafile, starttls=args.starttls), indent=2))
    return 0
