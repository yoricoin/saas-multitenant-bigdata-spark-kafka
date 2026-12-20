"""Tests d'intégration de l'API REST OrderMesh SaaS."""

import json
import sys
import threading
import unittest
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.backend.config import STATE_FILE  # noqa: E402
from app.backend.router import AppRequestHandler, STORE  # noqa: E402

NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class TestOrderMeshApi(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.orig_state = STATE_FILE.read_text(encoding="utf-8") if STATE_FILE.exists() else None
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), AppRequestHandler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        if cls.orig_state is not None:
            STATE_FILE.write_text(cls.orig_state, encoding="utf-8")
            STORE._load_or_init_state()

    def get_json(self, path: str) -> dict:
        with NO_PROXY.open(f"http://127.0.0.1:{self.port}{path}", timeout=5) as r:
            self.assertEqual(r.status, 200)
            return json.loads(r.read().decode("utf-8"))

    def post_json(self, path: str, payload: dict) -> dict:
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with NO_PROXY.open(req, timeout=5) as r:
            self.assertEqual(r.status, 200)
            return json.loads(r.read().decode("utf-8"))

    def test_overview_and_timeline(self):
        ov = self.get_json("/api/overview")
        self.assertEqual(ov["kpis"]["restaurants_total"], 200)
        self.assertEqual(ov["kpis"]["batch_total_events"], 50000)
        self.assertGreaterEqual(len(ov["timeline"]), 10)
        self.assertEqual(len(ov["priorities"]), 6)

    def test_restaurants_filter(self):
        data = self.get_json("/api/restaurants?city=Casablanca")
        self.assertGreater(data["count"], 0)
        self.assertTrue(all(r["city"] == "Casablanca" for r in data["items"]))

    def test_graph_rbac_isolation(self):
        gr = self.get_json("/api/graph?tenant=T-ATLAS")
        ids = {v["id"] for v in gr["vertices"]}
        self.assertIn("T-MEDINA:RES-BILLING", ids)

    def test_simulation_and_alert_decision(self):
        sim = self.post_json("/api/simulations/order", {"city": "Rabat", "count": 5, "status": "DELIVERED", "actor": "UnitTest"})
        self.assertTrue(sim["ok"])
        self.assertEqual(sim["injected"], 5)

        dec = self.post_json("/api/alerts/decision", {"alert_id": "ALT-001", "action": "BLOCK", "actor": "UnitTest"})
        self.assertEqual(dec["alert"]["status"], "MITIGATED")

        reopen = self.post_json("/api/alerts/decision", {"alert_id": "ALT-001", "action": "REOPEN", "actor": "UnitTest"})
        self.assertEqual(reopen["alert"]["status"], "OPEN")


if __name__ == "__main__":
    unittest.main(verbosity=2)
