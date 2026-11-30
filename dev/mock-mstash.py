#!/usr/bin/env python3
"""Minimal local mock of m-stash for standalone m-dash Docker Compose testing."""

import hashlib
import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def resolve_identity(app_pk: str, token: str):
    role = "user"
    raw_user = token
    if token.startswith("admin:"):
        role = "admin"
        raw_user = token.split(":", 1)[1] or "admin"
    elif token.startswith("user:"):
        raw_user = token.split(":", 1)[1] or "player"
    elif token == "dev-admin":
        role = "admin"
        raw_user = "admin"

    app_id = hashlib.sha256(app_pk.encode()).hexdigest()[:24]
    uid = hashlib.sha256(f"{app_pk}:{raw_user}".encode()).hexdigest()[:24]
    slug = "".join(ch for ch in raw_user.lower() if ch.isalnum() or ch in "-_")[:24] or "player"
    return app_id, uid, role, slug, raw_user


class MockMStashHandler(BaseHTTPRequestHandler):
    def _send_json(self, status: int, body: dict):
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        if self.path == "/healthz":
            self._send_json(200, {"ok": True, "mock": True})
            return

        app_pk = self.headers.get("X-M-Stash-App", "")
        auth = self.headers.get("Authorization", "")
        token = auth[7:].strip() if auth.startswith("Bearer ") else ""

        if not app_pk.startswith("pk_") or not token:
            self._send_json(401, {"error": "Missing X-M-Stash-App or Bearer token"})
            return

        app_id, uid, role, slug, display = resolve_identity(app_pk, token)
        now = int(time.time())

        if self.path == "/v1/auth/verify":
            self._send_json(
                200,
                {
                    "active": True,
                    "claims": {
                        "sub": uid,
                        "uid": uid,
                        "appId": app_id,
                        "role": role,
                        "iss": "m-stash-mock",
                        "aud": ["m-stash"],
                        "issuedAt": now,
                        "expiresAt": now + 3600,
                    },
                },
            )
            return

        if self.path == "/v1/me/namespace":
            self._send_json(
                200,
                {
                    "data": {
                        "slug": slug,
                        "displayName": display,
                        "avatarURL": None,
                    }
                },
            )
            return

        self._send_json(404, {"error": "Not found"})

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    port = int(os.environ.get("MOCK_MSTASH_PORT", "4000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), MockMStashHandler)
    print(f"mock-mstash listening on :{port}", flush=True)
    server.serve_forever()
