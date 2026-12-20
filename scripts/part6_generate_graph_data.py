#!/usr/bin/env python3
"""
Partie 6 (Étape 1) : Générateur de données de graphe SaaS Multi-Tenant
Génère les sommets (`users`, `roles`, `resources`) et les arêtes (`HAS_ROLE`, `CAN_ACCESS`, `ACCESSED`)
pour plusieurs entreprises clientes (`tenants`) avec :
  - Identifiants préfixés par tenant (`{tenant_id}:{entity_id}`) pour exclure toute collision.
  - Un `vertex_id` numérique unique (Long) déterministe pour GraphX (Scala).
  - Des anomalies contrôlées pour valider les règles de détection :
      1. Cumul excessif de rôles sur un utilisateur (`T-ATLAS:U-001` avec 5 rôles).
      2. Ressource critique trop largement accessible (`T-MEDINA:RES-EXPORTS`).
      3. 1 lien inter-tenant non autorisé (`T-ATLAS:U-007` -> `T-MEDINA:RES-BILLING`) pour tester l'alerte d'isolation.

Sorties :
  - `lake/silver/graph_input/vertices/` (Parquet)
  - `lake/silver/graph_input/edges/` (Parquet)
  - `data/graph/vertices.jsonl` et `data/graph/edges.jsonl`
"""

import json
import os
import random
import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
if os.name == "nt" and os.path.exists(r"C:\hadoop\bin"):
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

TENANTS = ["T-ATLAS", "T-MEDINA", "T-OCEAN"]

ROLE_CATALOG = [
    ("R-VIEWER", "Viewer"),
    ("R-ANALYST", "Analyst"),
    ("R-DISPATCHER", "Dispatcher"),
    ("R-FINANCE", "Finance"),
    ("R-ADMIN", "TenantAdmin"),
]

RESOURCE_CATALOG = [
    ("RES-DASHBOARD", "Dashboard_KPI", "low"),
    ("RES-ORDERS", "Orders_API", "medium"),
    ("RES-COURIERS", "Couriers_GPS", "medium"),
    ("RES-BILLING", "Billing_Ledger", "high"),
    ("RES-EXPORTS", "Bulk_Exports", "high"),
    ("RES-IAM", "IAM_Settings", "critical"),
]

# Matrice nominale rôle -> ressources autorisées
ROLE_TO_RESOURCES = {
    "R-VIEWER": ["RES-DASHBOARD"],
    "R-ANALYST": ["RES-DASHBOARD", "RES-ORDERS", "RES-EXPORTS"],
    "R-DISPATCHER": ["RES-ORDERS", "RES-COURIERS"],
    "R-FINANCE": ["RES-DASHBOARD", "RES-BILLING"],
    "R-ADMIN": ["RES-DASHBOARD", "RES-ORDERS", "RES-COURIERS", "RES-BILLING", "RES-EXPORTS", "RES-IAM"],
}


def generate_graph_datasets(users_per_tenant: int = 20, seed: int = 42):
    rng = random.Random(seed)
    vertices = []
    edges = []
    vid_counter = 1

    def add_vertex(vid_str, tenant_id, vtype, label, sensitivity="standard"):
        nonlocal vid_counter
        vertices.append({
            "id": vid_str,
            "vertex_id": vid_counter,
            "tenant_id": tenant_id,
            "type": vtype,
            "label": label,
            "sensitivity": sensitivity,
        })
        vid_counter += 1

    for tenant in TENANTS:
        # 1. Rôles
        for role_code, role_label in ROLE_CATALOG:
            add_vertex(f"{tenant}:{role_code}", tenant, "role", role_label)

        # 2. Ressources
        for res_code, res_label, sens in RESOURCE_CATALOG:
            add_vertex(f"{tenant}:{res_code}", tenant, "resource", res_label, sensitivity=sens)

        # Arêtes rôle -> ressource (CAN_ACCESS)
        for role_code, res_list in ROLE_TO_RESOURCES.items():
            for res_code in res_list:
                edges.append({
                    "src": f"{tenant}:{role_code}",
                    "dst": f"{tenant}:{res_code}",
                    "rel": "CAN_ACCESS",
                    "tenant_id": tenant,
                })

        # Anomalie contrôlée #2 : dans T-MEDINA, RES-EXPORTS est accessible par tous les rôles (sur-exposition)
        if tenant == "T-MEDINA":
            for role_code, _ in ROLE_CATALOG:
                if "RES-EXPORTS" not in ROLE_TO_RESOURCES[role_code]:
                    edges.append({
                        "src": f"{tenant}:{role_code}",
                        "dst": f"{tenant}:RES-EXPORTS",
                        "rel": "CAN_ACCESS",
                        "tenant_id": tenant,
                    })

        # 3. Utilisateurs + arêtes HAS_ROLE et ACCESSED
        for i in range(1, users_per_tenant + 1):
            uid = f"{tenant}:U-{i:03d}"
            add_vertex(uid, tenant, "user", f"User_{tenant}_{i:03d}")

            # Anomalie contrôlée #1 : cumul excessif de 5 rôles pour T-ATLAS:U-001
            if tenant == "T-ATLAS" and i == 1:
                assigned_roles = [r[0] for r in ROLE_CATALOG]
            elif tenant == "T-OCEAN" and i == 2:
                assigned_roles = ["R-ANALYST", "R-DISPATCHER", "R-FINANCE", "R-ADMIN"]
            else:
                nb_roles = 1 if rng.random() < 0.78 else 2
                pool = ["R-VIEWER", "R-ANALYST", "R-DISPATCHER", "R-FINANCE"]
                if i == 3:
                    assigned_roles = ["R-ADMIN"]
                else:
                    assigned_roles = rng.sample(pool, k=nb_roles)

            for role_code in assigned_roles:
                edges.append({
                    "src": uid,
                    "dst": f"{tenant}:{role_code}",
                    "rel": "HAS_ROLE",
                    "tenant_id": tenant,
                })

            # Quelques accès directs enregistrés (ACCESSED)
            reachable = set()
            for role_code in assigned_roles:
                reachable.update(ROLE_TO_RESOURCES[role_code])
            for res_code in rng.sample(sorted(reachable), k=min(2, len(reachable))):
                edges.append({
                    "src": uid,
                    "dst": f"{tenant}:{res_code}",
                    "rel": "ACCESSED",
                    "tenant_id": tenant,
                })

    # Anomalie contrôlée #3 : 1 lien inter-tenant non autorisé pour tester le contrôle d'isolation
    edges.append({
        "src": "T-ATLAS:U-007",
        "dst": "T-MEDINA:RES-BILLING",
        "rel": "ACCESSED",
        "tenant_id": "T-ATLAS",
    })

    return vertices, edges


def main():
    vertices, edges = generate_graph_datasets()
    os.makedirs(os.path.join("data", "graph"), exist_ok=True)

    with open(os.path.join("data", "graph", "vertices.jsonl"), "w", encoding="utf-8") as fv:
        for v in vertices:
            fv.write(json.dumps(v, ensure_ascii=False) + "\n")

    with open(os.path.join("data", "graph", "edges.jsonl"), "w", encoding="utf-8") as fe:
        for e in edges:
            fe.write(json.dumps(e, ensure_ascii=False) + "\n")

    spark = (
        SparkSession.builder
        .appName("SaaS_MultiTenant_Partie6_GenerateGraph")
        .master(os.environ.get("SPARK_MASTER_URL", "local[*]"))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    v_schema = StructType([
        StructField("id", StringType(), False),
        StructField("vertex_id", LongType(), False),
        StructField("tenant_id", StringType(), False),
        StructField("type", StringType(), False),
        StructField("label", StringType(), False),
        StructField("sensitivity", StringType(), False),
    ])
    e_schema = StructType([
        StructField("src", StringType(), False),
        StructField("dst", StringType(), False),
        StructField("rel", StringType(), False),
        StructField("tenant_id", StringType(), False),
    ])

    v_df = spark.read.schema(v_schema).json(os.path.join("data", "graph", "vertices.jsonl"))
    e_df = spark.read.schema(e_schema).json(os.path.join("data", "graph", "edges.jsonl"))

    out_v = os.path.join("lake", "silver", "graph_input", "vertices")
    out_e = os.path.join("lake", "silver", "graph_input", "edges")
    v_df.coalesce(1).write.mode("overwrite").parquet(out_v)
    e_df.coalesce(1).write.mode("overwrite").parquet(out_e)

    print(f"[OK] Sommets générés : {len(vertices)} -> {out_v}")
    print(f"[OK] Arêtes générées : {len(edges)} -> {out_e}")
    spark.stop()


if __name__ == "__main__":
    main()
