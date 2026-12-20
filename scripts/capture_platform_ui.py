#!/usr/bin/env python3
"""
Démarre temporairement `platform/server.py`, teste les endpoints REST et génère
les captures PNG réelles de toutes les vues de `platform/index.html` dans
`captures_platform/` via Edge headless.
"""

import importlib.util
import json
import os
import subprocess
import threading
import time
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("saas_platform_server", ROOT / "platform" / "server.py")
srv_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(srv_mod)
Handler = srv_mod.Handler

EDGE_PATH = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
OUT_DIR = ROOT / "captures_platform"
OUT_DIR.mkdir(exist_ok=True)
NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def shot(url: str, out_png: Path, width: int = 1366, height: int = 840) -> None:
    env = {k: v for k, v in os.environ.items() if "PROXY" not in k.upper()}
    subprocess.run(
        [
            EDGE_PATH,
            "--headless=new",
            "--disable-gpu",
            "--no-proxy-server",
            "--host-resolver-rules=MAP fonts.googleapis.com 127.0.0.1, MAP fonts.gstatic.com 127.0.0.1",
            "--virtual-time-budget=2500",
            f"--window-size={width},{height}",
            f"--screenshot={out_png}",
            url,
        ],
        check=True,
        timeout=25,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    print(f"[OK] {out_png.name} ({out_png.stat().st_size // 1024} Ko)", flush=True)


def main():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    time.sleep(0.4)

    try:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/simulations/order",
            data=json.dumps({"city": "Casablanca", "count": 15, "status": "MIXED", "actor": "KAJJAJ Taha (Démo)"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with NO_PROXY.open(req, timeout=5) as resp:
            sim = json.loads(resp.read().decode("utf-8"))
        print(f"[SIM OK] +{sim['injected']} commandes injectées ({sim['delivered_ca_added_mad']} MAD) sur port {port}", flush=True)

        views = [
            (f"http://127.0.0.1:{port}/", OUT_DIR / "01_platform_login.png"),
            (f"http://127.0.0.1:{port}/?direct=1&tab=overview", OUT_DIR / "02_platform_overview.png"),
            (f"http://127.0.0.1:{port}/?direct=1&tab=restaurants", OUT_DIR / "03_platform_restaurants.png"),
            (f"http://127.0.0.1:{port}/?direct=1&tab=alerts", OUT_DIR / "04_platform_alerts.png"),
            (f"http://127.0.0.1:{port}/?direct=1&tab=graph", OUT_DIR / "05_platform_graph_rbac.png"),
            (f"http://127.0.0.1:{port}/?direct=1&tab=operations", OUT_DIR / "06_platform_operations.png"),
            (f"http://127.0.0.1:{port}/?direct=1&tab=health", OUT_DIR / "07_platform_health.png"),
            (f"http://127.0.0.1:{port}/?direct=1&soutenance=1", OUT_DIR / "08_platform_soutenance.png"),
        ]
        for url, png in views:
            shot(url, png)
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
