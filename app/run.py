#!/usr/bin/env python3
"""Point d'entrée unique pour lancer la plateforme web OrderMesh SaaS."""

import argparse
import sys
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.backend.config import DEFAULT_HOST, DEFAULT_PORT  # noqa: E402
from app.backend.router import AppRequestHandler  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description="Serveur OrderMesh SaaS Multi-Tenant")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), AppRequestHandler)
    print(f"[OrderMesh SaaS] Plateforme prête sur http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nArrêt du serveur OrderMesh SaaS.")
        server.server_close()


if __name__ == "__main__":
    main()
