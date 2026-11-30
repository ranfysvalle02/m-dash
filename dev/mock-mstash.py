#!/usr/bin/env python3
"""Minimal local mock of m-stash (player + builder control plane) for standalone m-dash testing."""

import hashlib
import json
import os
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOCK = threading.Lock()
APPS_BY_ID = {}
OWNERS_BY_APP = {}


def hex24(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()[:24]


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

    with LOCK:
        matched_app_id = next(
            (aid for aid, rec in APPS_BY_ID.items() if rec["publishableKey"] == app_pk),
            None,
        )
    app_id = matched_app_id or hex24(app_pk)
    uid = hex24(f"{app_pk}:{raw_user}")
    slug = "".join(ch for ch in raw_user.lower() if ch.isalnum() or ch in "-_")[:24] or "player"
    return app_id, uid, role, slug, raw_user


class MockMStashHandler(BaseHTTPRequestHandler):
    def _cors_headers(self):
        origin = self.headers.get("Origin")
        self.send_header("Access-Control-Allow-Origin", origin or "*")
        if origin:
            self.send_header("Access-Control-Allow-Credentials", "true")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
        self.send_header(
            "Access-Control-Allow-Headers",
            "Content-Type, Authorization, X-CSRF-Token, X-M-Stash-App",
        )

    def _send_json(self, status: int, body: dict):
        payload = json.dumps(body).encode()
        self.send_response(status)
        self._cors_headers()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode()) if raw else {}

    def _bearer(self) -> str:
        auth = self.headers.get("Authorization", "")
        return auth[7:].strip() if auth.startswith("Bearer ") else ""

    def do_OPTIONS(self):
        self.send_response(200)
        self._cors_headers()
        self.end_headers()

    def do_GET(self):
        path = self.path.split("?", 1)[0]

        if path == "/healthz":
            self._send_json(200, {"ok": True, "mock": True})
            return

        if path == "/.well-known/m-stash.json":
            self._send_json(
                200,
                {
                    "apiVersion": "v1",
                    "service": "m-stash-mock",
                    "capabilities": {
                        "builderSignup": {"enabled": True, "endpoint": "/v1/builder/auth/signup"},
                        "trySandbox": {"enabled": False, "endpoint": "/v1/try"},
                    },
                },
            )
            return

        if path == "/v1/builder/me":
            token = self._bearer()
            if not token.startswith("builder:"):
                self._send_json(401, {"error": "Builder credentials required"})
                return
            email = token.split(":", 1)[1]
            self._send_json(200, {"builder": {"id": hex24(email), "email": email, "plan": "free"}})
            return

        if path == "/v1/builder/apps":
            token = self._bearer()
            if not token.startswith("builder:"):
                self._send_json(401, {"error": "Builder credentials required"})
                return
            owner_id = hex24(token.split(":", 1)[1])
            with LOCK:
                owned = [rec for rec in APPS_BY_ID.values() if rec.get("_ownerId") == owner_id]
            self._send_json(200, {"data": [{k: v for k, v in r.items() if k != "_ownerId"} for r in owned]})
            return

        if path.startswith("/v1/builder/apps/"):
            token = self._bearer()
            if not token.startswith("builder:"):
                self._send_json(401, {"error": "Builder credentials required"})
                return
            owner_id = hex24(token.split(":", 1)[1])
            parts = path[len("/v1/builder/apps/"):].strip("/").split("/")
            app_id = parts[0]
            with LOCK:
                rec = APPS_BY_ID.get(app_id)
                if not rec or rec.get("_ownerId") != owner_id:
                    self._send_json(404, {"error": "Application not found"})
                    return
                owners = list(OWNERS_BY_APP.get(app_id, []))
            if len(parts) == 2 and parts[1] == "usage":
                self._send_json(
                    200,
                    {
                        "data": {
                            "users": 1,
                            "records": 0,
                            "limits": {"maxUsers": 1000, "maxRecords": 2000, "maxRecordBytes": 65536},
                        }
                    },
                )
                return
            if len(parts) == 2 and parts[1] == "owner":
                self._send_json(200, {"data": {"emails": owners}})
                return

        app_pk = self.headers.get("X-M-Stash-App", "")
        token = self._bearer()

        if not app_pk.startswith("pk_") or not token:
            self._send_json(401, {"error": "Missing X-M-Stash-App or Bearer token"})
            return

        app_id, uid, role, slug, display = resolve_identity(app_pk, token)
        now = int(time.time())

        if path == "/v1/auth/verify":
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

        if path == "/v1/me/namespace":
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

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        body = self._read_json()

        if path in ("/v1/builder/auth/signup", "/v1/builder/auth/login"):
            email = (body.get("email") or "").strip().lower()
            password = body.get("password") or ""
            if not email or len(password) < 12:
                self._send_json(400, {"error": "Valid email and 12+ char password required"})
                return
            self._send_json(
                201 if path.endswith("signup") else 200,
                {
                    "token": f"builder:{email}",
                    "builder": {"id": hex24(email), "email": email, "plan": "free", "operator": False},
                },
            )
            return

        if path == "/v1/builder/apps":
            token = self._bearer()
            if not token.startswith("builder:"):
                self._send_json(401, {"error": "Builder credentials required"})
                return
            owner_id = hex24(token.split(":", 1)[1])
            slug = (body.get("slug") or "game").strip().lower()
            display_name = (body.get("displayName") or slug).strip()
            app_id = hex24(f"{owner_id}:{slug}")
            pk = f"pk_mock_{secrets.token_urlsafe(12)}"
            sk = f"sk_mock_{secrets.token_urlsafe(18)}"
            now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            rec = {
                "id": app_id,
                "slug": slug,
                "displayName": display_name,
                "publishableKey": pk,
                "active": True,
                "allowedOrigins": body.get("allowedOrigins") or [],
                "createdAt": now_iso,
                "updatedAt": now_iso,
                "_ownerId": owner_id,
            }
            with LOCK:
                APPS_BY_ID[app_id] = rec
            public_rec = {k: v for k, v in rec.items() if k != "_ownerId"}
            self._send_json(201, {"data": public_rec, "secretKey": sk, "admin": None})
            return

        if path.startswith("/v1/builder/apps/") and path.endswith("/rotate-secret"):
            token = self._bearer()
            if not token.startswith("builder:"):
                self._send_json(401, {"error": "Builder credentials required"})
                return
            owner_id = hex24(token.split(":", 1)[1])
            app_id = path[len("/v1/builder/apps/"):].split("/")[0]
            with LOCK:
                rec = APPS_BY_ID.get(app_id)
                if not rec or rec.get("_ownerId") != owner_id:
                    self._send_json(404, {"error": "Application not found"})
                    return
                public_rec = {k: v for k, v in rec.items() if k != "_ownerId"}
            self._send_json(201, {"data": public_rec, "secretKey": f"sk_mock_{secrets.token_urlsafe(18)}"})
            return

        if path in ("/v1/auth/signup", "/v1/auth/login"):
            app_pk = self.headers.get("X-M-Stash-App", "")
            if not app_pk.startswith("pk_"):
                self._send_json(400, {"error": "Missing X-M-Stash-App"})
                return
            username = (body.get("username") or body.get("email", "player").split("@")[0]).strip().lower()
            token = f"user:{username}"
            _, uid, _, slug, _ = resolve_identity(app_pk, token)
            self._send_json(
                201 if path.endswith("signup") else 200,
                {
                    "token": token,
                    "user": {"id": uid, "email": body.get("email", f"{slug}@example.com"), "role": "user"},
                    "namespace": {"slug": slug, "displayName": slug},
                },
            )
            return

        self._send_json(404, {"error": "Not found"})

    def do_PATCH(self):
        path = self.path.split("?", 1)[0]
        if path.startswith("/v1/builder/apps/"):
            token = self._bearer()
            if not token.startswith("builder:"):
                self._send_json(401, {"error": "Builder credentials required"})
                return
            owner_id = hex24(token.split(":", 1)[1])
            app_id = path[len("/v1/builder/apps/"):].strip("/")
            body = self._read_json()
            with LOCK:
                rec = APPS_BY_ID.get(app_id)
                if not rec or rec.get("_ownerId") != owner_id:
                    self._send_json(404, {"error": "Application not found"})
                    return
                if "allowedOrigins" in body and body["allowedOrigins"] is not None:
                    rec["allowedOrigins"] = body["allowedOrigins"]
                if "displayName" in body and body["displayName"]:
                    rec["displayName"] = body["displayName"]
                if "active" in body and body["active"] is not None:
                    rec["active"] = bool(body["active"])
                public_rec = {k: v for k, v in rec.items() if k != "_ownerId"}
            self._send_json(200, {"data": public_rec})
            return
        self._send_json(404, {"error": "Not found"})

    def do_PUT(self):
        path = self.path.split("?", 1)[0]
        if path.startswith("/v1/builder/apps/") and path.endswith("/owner"):
            token = self._bearer()
            if not token.startswith("builder:"):
                self._send_json(401, {"error": "Builder credentials required"})
                return
            owner_id = hex24(token.split(":", 1)[1])
            app_id = path[len("/v1/builder/apps/"):].split("/")[0]
            body = self._read_json()
            email = (body.get("email") or "").strip().lower()
            with LOCK:
                rec = APPS_BY_ID.get(app_id)
                if not rec or rec.get("_ownerId") != owner_id:
                    self._send_json(404, {"error": "Application not found"})
                    return
                OWNERS_BY_APP[app_id] = [email]
            self._send_json(200, {"data": {"email": email}})
            return
        self._send_json(404, {"error": "Not found"})

    def do_DELETE(self):
        path = self.path.split("?", 1)[0]
        if path.startswith("/v1/builder/apps/"):
            token = self._bearer()
            if not token.startswith("builder:"):
                self._send_json(401, {"error": "Builder credentials required"})
                return
            owner_id = hex24(token.split(":", 1)[1])
            app_id = path[len("/v1/builder/apps/"):].strip("/")
            with LOCK:
                rec = APPS_BY_ID.get(app_id)
                if not rec or rec.get("_ownerId") != owner_id:
                    self._send_json(404, {"error": "Application not found"})
                    return
                del APPS_BY_ID[app_id]
            self._send_json(200, {"ok": True})
            return
        self._send_json(404, {"error": "Not found"})

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    port = int(os.environ.get("MOCK_MSTASH_PORT", "4000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), MockMStashHandler)
    print(f"mock-mstash listening on :{port}", flush=True)
    server.serve_forever()
