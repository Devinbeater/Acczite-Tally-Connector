#!/usr/bin/env python3
"""Fake Acczite sign-in API: any identifier with password 'correct' signs in as an admin."""
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ORG_ID = "65f0000000000000000000aa"


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def do_POST(self):
        if "chunked" in (self.headers.get("Transfer-Encoding") or "").lower():
            raw = b""
            while True:
                size = int(self.rfile.readline().strip().split(b";")[0], 16)
                if size == 0:
                    self.rfile.readline()
                    break
                raw += self.rfile.read(size)
                self.rfile.readline()
        else:
            raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        body = json.loads(raw or b"{}")
        if self.path == "/api/user/signin" and body.get("password") == "correct":
            resp = {"success": True, "token": "aaa.bbb.ccc",
                    "user": {"id": "65f000000000000000000001", "username": "Test User", "email": body.get("identifier"),
                             "authority": "admin", "permissions": [],
                             "organization": {"id": ORG_ID, "name": "Demo Org", "isTrialExpired": False}}}
            code = 200
        else:
            resp, code = {"success": False, "message": "Invalid credentials"}, 401
        data = json.dumps(resp).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.send_response(404)
        self.end_headers()


if __name__ == "__main__":
    port = int(sys.argv[1])
    print(f"FAKE_API_READY {port}", flush=True)
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
