"""Loopback TLS transport for Rust's scripted, version-specific S3 responses."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import re
import ssl
import threading
from urllib.parse import parse_qs, unquote, urlsplit


@contextmanager
def scripted_endpoint(directory, certs):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def exchange(self):
            url = urlsplit(self.path)
            bucket, _, key = url.path.lstrip("/").partition("/")
            if not re.fullmatch(r"fixture-[0-9a-f-]{36}", bucket):
                self.send_error(404)
                return
            scenario = directory / bucket
            plan = scenario / "responses.json"
            if not plan.is_file():
                self.send_error(404)
                return
            size = int(self.headers.get("Content-Length", 0))
            if not 0 <= size <= 8192:
                self.send_error(413)
                return
            request = {
                "method": self.command, "key": unquote(key),
                "query": parse_qs(url.query, keep_blank_values=True),
                "signed": self.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 "),
                "body": self.rfile.read(size).decode(),
            }
            index = self.server.positions.get(bucket, 0)
            self.server.positions[bucket] = index + 1
            with (scenario / "requests.jsonl").open("a") as log:
                print(json.dumps(request), file=log)
            responses = json.loads(plan.read_text())
            if index >= len(responses):
                self.send_error(400, "Unexpected request after the response script finished")
                return
            reply = responses[index]
            if reply.get("drop_reply"):
                self.close_connection = True
                return
            body = reply.get("body", "").encode()
            self.send_response(reply.get("status", 200))
            headers = {"Content-Length": str(len(body)), **reply.get("headers", {})}
            for name, value in headers.items():
                self.send_header(name, str(value))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        do_HEAD = do_POST = do_GET = exchange

    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(certs / "public.crt", certs / "private.key")
    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.positions = {}
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"https://localhost:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()
