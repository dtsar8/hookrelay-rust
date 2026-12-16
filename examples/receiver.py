#!/usr/bin/env python3
"""Demo webhook receiver: verifies the rusthook HMAC signature, prints the event.

Usage:
    WEBHOOK_SECRET=demo-secret-123456 python3 examples/receiver.py [port]

Run it, register http://127.0.0.1:<port>/hook as an endpoint with the same
secret, then POST an event. Localhost targets need ALLOW_PRIVATE_ENDPOINTS=1
on the rusthook side. Stdlib only.
"""

import hmac
import hashlib
import os
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

SECRET = os.environ.get("WEBHOOK_SECRET", "demo-secret-123456").encode()
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 9000


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        ts = self.headers.get("X-Timestamp", "")
        sig = self.headers.get("X-Signature", "")
        expected = "v1=" + hmac.new(SECRET, f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
        ok = hmac.compare_digest(sig, expected)
        print(f"[{self.path}] event-type={self.headers.get('X-Event-Type')} "
              f"attempt={self.headers.get('X-Attempt')} signature_ok={ok}", flush=True)
        print(f"  body: {body.decode(errors='replace')}", flush=True)
        self.send_response(200 if ok else 401)
        self.end_headers()
        self.wfile.write(b"ok\n")

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print(f"listening on 127.0.0.1:{PORT}/hook (secret from WEBHOOK_SECRET)", flush=True)
    HTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
