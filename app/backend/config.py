"""Configuration centralisée et chemins du projet SaaS Multi-Tenant."""

from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
APP_DIR = ROOT_DIR / "app"
FRONTEND_DIR = APP_DIR / "frontend"
DATA_DIR = ROOT_DIR / "data"
RESULTS_DIR = ROOT_DIR / "results"
LAKE_DIR = ROOT_DIR / "lake"

STATE_FILE = APP_DIR / "live_state.json"
LIVE_ORDERS_FILE = LAKE_DIR / "bronze" / "live_platform_orders.jsonl"

CITIES = ["Casablanca", "Rabat", "Marrakech", "Fès", "Tanger", "Agadir"]
TENANTS = ["T-ATLAS", "T-MEDINA", "T-OCEAN"]

RBAC_THRESHOLDS = {
    "max_roles_per_user": 3,
    "max_roles_per_high_resource": 3,
    "cross_tenant_allowed": 0,
}

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8050
