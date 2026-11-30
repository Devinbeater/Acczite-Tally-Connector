#!/usr/bin/env python3
"""
Stand-in for the Acczite server's sign-in and licence endpoints, for development and testing
of the engine and the Electron UI before the real backend exists. Never deploy it.

It answers:
  POST /api/user/signin               any identifier; password "correct" signs in
  GET  /api/tally-connector/license   the answer described in docs/LICENSING-CONTRACT.md,
                                      signed with a throwaway key it creates on first run

Usage:
  python3 server.py --port 47940 --state-dir /some/temp/folder
Then start a Debug build of the engine with:
  ApiBaseUrl=http://127.0.0.1:47940
  LICENSE_TEST_PUBLIC_KEY_FILE=<state-dir>/server.pub.pem
  LICENSE_ENFORCEMENT_ENABLED=true        (optional; to see blocked states)

Switch behaviour while it runs by writing one word into <state-dir>/mode:
  active | active_short (12-second offline limit) | expiring | expired | revoked | none |
  device_limit | down (HTTP 503) | badsig (signed by another key) | wrongdev | malformed
Optional: <state-dir>/packages.json holds the "packages" list to return (default: none).
Set SIGNIN_EXPIRED=1 in the environment to make sign-in report the account as expired.

Requires: Python 3.9+ and the "cryptography" package. The keys stay in the state folder,
outside the repository.
"""
import argparse, base64, json, os, tempfile, time, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

ORG = "65f0000000000000000000aa"
TOKEN = "stand-in.jwt.token"

parser = argparse.ArgumentParser()
parser.add_argument("--port", type=int, default=47940)
parser.add_argument("--state-dir", default=os.path.join(tempfile.gettempdir(), "acczite-licence-stand-in"))
args = parser.parse_args()
STATE = os.path.abspath(args.state_dir)
os.makedirs(STATE, exist_ok=True)


def load_key(name):
    path = os.path.join(STATE, name + ".pem")
    if not os.path.exists(path):
        key = ec.generate_private_key(ec.SECP256R1())
        with open(path, "wb") as f:
            f.write(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    key = serialization.load_pem_private_key(open(path, "rb").read(), None)
    if name == "server":
        with open(os.path.join(STATE, "server.pub.pem"), "wb") as f:
            f.write(key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo))
    return key


SERVER, FORGER = load_key("server"), load_key("forger")


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def sign(payload, key=SERVER, kid="test"):
    header = b64(json.dumps({"alg": "ES256", "typ": "JWT", "kid": kid}).encode())
    body = b64(json.dumps(payload).encode())
    r, s = decode_dss_signature(key.sign(f"{header}.{body}".encode(), ec.ECDSA(hashes.SHA256())))
    return f"{header}.{body}.{b64(r.to_bytes(32, 'big') + s.to_bytes(32, 'big'))}"


def mode():
    try:
        return open(os.path.join(STATE, "mode")).read().strip() or "active"
    except FileNotFoundError:
        return "active"


def packages():
    try:
        return json.load(open(os.path.join(STATE, "packages.json")))
    except (FileNotFoundError, ValueError):
        return []


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send(self, code, obj=None, raw=None):
        body = raw if raw is not None else json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_body(self):
        # .NET's HttpClient sends JSON bodies with chunked transfer encoding and no Content-Length.
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            body = b""
            while True:
                size = int(self.rfile.readline().split(b";")[0].strip() or b"0", 16)
                if size == 0:
                    self.rfile.readline()
                    return body
                body += self.rfile.read(size)
                self.rfile.readline()
        return self.rfile.read(int(self.headers.get("Content-Length", 0) or 0))

    def do_POST(self):
        try:
            data = json.loads(self.read_body() or b"{}")
        except ValueError:
            data = {}
        if self.path != "/api/user/signin":
            return self.send(404, {})
        if data.get("password") != "correct":
            return self.send(401, {"success": False, "message": "Invalid credentials"})
        ident = data.get("identifier", "user@example.in")
        return self.send(200, {"success": True, "token": TOKEN, "user": {
            "id": "65f000000000000000000001", "username": "Stand-in User", "email": ident,
            "authority": "viewer" if ident.startswith("viewer") else "admin", "permissions": [],
            "organization": {"id": ORG, "name": "Demo Traders Pvt Ltd", "isTrialExpired": os.environ.get("SIGNIN_EXPIRED") == "1"}}})

    def do_GET(self):
        if self.path != "/api/tally-connector/license":
            return self.send(404, {})
        if self.headers.get("Authorization") != f"Bearer {TOKEN}":
            return self.send(401, {"error": "Not signed in"})
        m = mode()
        if m == "down":
            return self.send(503, {"error": "Service unavailable"})
        if m == "malformed":
            return self.send(200, raw=b"<html>proxy sign-in page</html>")

        device = self.headers.get("X-Acczite-Device-Id", "")
        now = int(time.time())
        # An expired licence ended in the past; an expiring one is inside the 15-day renewal window.
        days_left = 10 if m == "expiring" else -5 if m == "expired" else 100
        status = m if m in ("expired", "revoked", "none", "device_limit") else "active"
        payload = {
            "iss": "acczite-licensing", "aud": "acczite-tally-connector", "sub": ORG,
            "dev": "another-computer" if m == "wrongdev" else device, "plan": "Annual",
            "iat": now, "exp": now + (12 if m == "active_short" else 24 * 3600),
            "lic_exp": now + days_left * 86400, "jti": str(uuid.uuid4()),
        }
        reasons = {"revoked": "The payment for this licence was refunded.",
                   "device_limit": "This licence is in use on 2 of 2 computers."}
        self.send(200, {
            "licence": {
                "status": status, "planName": None if status == "none" else "Annual",
                "expiresAt": None if status == "none" else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now + days_left * 86400)),
                "reason": reasons.get(status), "deviceLimit": 2, "devicesUsed": 2 if status == "device_limit" else 1,
                "renewalWindowDays": 15,
            },
            "authorization": (sign(payload, FORGER) if m == "badsig" else sign(payload)) if status == "active" else None,
            "packages": packages(),
            "renewUrl": "https://example.invalid/renew",
        })


print(f"Licence stand-in on http://127.0.0.1:{args.port}  state: {STATE}", flush=True)
ThreadingHTTPServer(("127.0.0.1", args.port), Handler).serve_forever()
