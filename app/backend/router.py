"""Routeur HTTP modulaire servant les endpoints REST et les fichiers statiques du frontend."""

import json
import mimetypes
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from app.backend.config import FRONTEND_DIR
from app.backend.store import PlatformStore

STORE = PlatformStore()


class AppRequestHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _send_json(self, payload, status=HTTPStatus.OK):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_static(self, rel_path: str):
        clean_rel = rel_path.lstrip("/") or "index.html"
        target = (FRONTEND_DIR / clean_rel).resolve()
        if not str(target).startswith(str(FRONTEND_DIR.resolve())) or not target.is_file():
            self.send_error(HTTPStatus.NOT_FOUND, "Ressource statique introuvable")
            return
        mime, _ = mimetypes.guess_type(str(target))
        data = target.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8" if (mime or "").startswith("text/") or mime == "application/javascript" else (mime or "application/octet-stream"))
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)

        if parsed.path == "/api/overview":
            self._send_json(STORE.get_overview(qs.get("city", ["ALL"])[0], qs.get("mode", ["CONSOLIDATED"])[0]))
            return
        if parsed.path == "/api/restaurants":
            self._send_json(STORE.get_restaurants(qs.get("city", ["ALL"])[0], qs.get("category", ["ALL"])[0], qs.get("q", [""])[0]))
            return
        if parsed.path == "/api/graph":
            self._send_json(STORE.get_graph(qs.get("tenant", ["ALL"])[0]))
            return
        if parsed.path == "/api/alerts":
            self._send_json({"alerts": STORE.state["alerts"]})
            return
        if parsed.path == "/api/logs":
            self._send_json({"logs": STORE.state["logs"]})
            return
        if parsed.path == "/api/pipeline/health":
            self._send_json(STORE.get_pipeline_health())
            return

        if parsed.path == "/":
            self._send_static("index.html")
            return
        self._send_static(parsed.path)

    def do_POST(self):
        parsed = urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            self._send_json({"error": "JSON invalide"}, status=HTTPStatus.BAD_REQUEST)
            return

        if parsed.path == "/api/alerts/decision":
            try:
                alert = STORE.apply_alert_decision(
                    alert_id=body["alert_id"],
                    action=body.get("action", "BLOCK"),
                    actor=body.get("actor", "Opérateur SaaS"),
                    note=body.get("note", ""),
                )
                self._send_json({"ok": True, "alert": alert})
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return

        if parsed.path == "/api/simulations/order":
            res = STORE.simulate_orders(
                city=body.get("city", "Casablanca"),
                count=body.get("count", 1),
                status=body.get("status", "MIXED"),
                restaurant_id=body.get("restaurant_id", "AUTO"),
                actor=body.get("actor", "Opérateur SaaS"),
            )
            self._send_json({"ok": True, **res})
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Route POST inconnue")
