#!/usr/bin/env python3
"""
Partie 6 (Étape 2) : Analyse de graphes SaaS Multi-Tenant avec GraphFrames (PySpark)
Objectif :
  - Charger sommets (`vertices`) et arêtes (`edges`) depuis `lake/silver/graph_input/`.
  - Construire un `GraphFrame(vertices, edges)` et contrôler les volumes par tenant.
  - Contrôler l'isolation inter-tenant (détection des arêtes traversant deux tenants).
  - Rechercher les motifs `utilisateur -> rôle -> ressource` via `find()`.
  - Calculer les degrés (`inDegrees`, `outDegrees`, `degrees`) et détecter les anomalies
    selon des seuils explicites (`MAX_ROLES_PER_USER`, `MAX_REACHABLE_USERS_PER_SENSITIVE_RES`).
  - Restituer les résultats en Parquet partitionné par `tenant_id` sous `lake/gold/graph_analysis/`.
  - Générer une visualisation du sous-graphe `T-ATLAS` (`results/part6_subgraph_T_ATLAS.png`)
    et un export JSON prêt pour le dashboard Next.js (`results/part6_graphframes_results.json`).

Exécution :
  spark-submit --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 scripts/part6_graphframes.py
  (ou directement : python scripts/part6_graphframes.py)
"""

import json
import os
import sys
import time

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
if os.name == "nt" and os.path.exists(r"C:\hadoop\bin"):
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

# Seuils explicites de détection d'anomalies
MAX_ROLES_PER_USER = 3
MAX_ROLES_PER_HIGH_RESOURCE = 3


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("SaaS_MultiTenant_Partie6_GraphFrames")
        .master(os.environ.get("SPARK_MASTER_URL", "local[*]"))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.jars.packages", "graphframes:graphframes:0.8.3-spark3.5-s_2.12")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
    )
    if os.name == "nt" and os.path.exists(r"C:\hadoop\bin"):
        builder = (
            builder
            .config("spark.driver.extraJavaOptions", "-Djava.library.path=C:/hadoop/bin")
            .config("spark.executor.extraJavaOptions", "-Djava.library.path=C:/hadoop/bin")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def render_subgraph_png(vertices_rows, edges_rows, tenant_id: str, output_path: str) -> None:
    """Produit une visualisation lisible d'un sous-graphe multi-tenant (utilisateurs -> rôles -> ressources)."""
    G = nx.DiGraph()
    color_map = {"user": "#3b82f6", "role": "#f59e0b", "resource": "#10b981"}

    # Limiter à 10 utilisateurs + tous les rôles + toutes les ressources pour une figure claire
    selected_users = sorted([v["id"] for v in vertices_rows if v["tenant_id"] == tenant_id and v["type"] == "user"])[:10]
    selected_other = [v["id"] for v in vertices_rows if v["tenant_id"] == tenant_id and v["type"] != "user"]
    keep_ids = set(selected_users + selected_other)

    v_lookup = {v["id"]: v for v in vertices_rows if v["id"] in keep_ids}
    for vid, v in v_lookup.items():
        G.add_node(vid, vtype=v["type"], label=vid.split(":")[1])

    for e in edges_rows:
        if e["src"] in keep_ids and e["dst"] in keep_ids and e["rel"] in ("HAS_ROLE", "CAN_ACCESS"):
            G.add_edge(e["src"], e["dst"], rel=e["rel"])

    # Layout en 3 colonnes (Users à gauche, Roles au centre, Resources à droite)
    pos = {}
    layers = {
        "user": sorted([n for n in G.nodes if v_lookup[n]["type"] == "user"]),
        "role": sorted([n for n in G.nodes if v_lookup[n]["type"] == "role"]),
        "resource": sorted([n for n in G.nodes if v_lookup[n]["type"] == "resource"]),
    }
    x_coords = {"user": 0.0, "role": 1.0, "resource": 2.0}
    for layer_name, nodes in layers.items():
        n_count = max(1, len(nodes))
        for idx, node in enumerate(nodes):
            y = 1.0 - (idx + 0.5) / n_count
            pos[node] = (x_coords[layer_name], y)

    plt.figure(figsize=(13, 7))
    node_colors = [color_map[v_lookup[n]["type"]] for n in G.nodes]
    node_labels = {n: v_lookup[n]["id"].split(":")[1] for n in G.nodes}

    nx.draw_networkx_edges(G, pos, alpha=0.35, edge_color="#64748b", arrows=True, arrowsize=12, width=1.2)
    nx.draw_networkx_nodes(G, pos, node_color=node_colors, node_size=1100, edgecolors="#0f172a", linewidths=1.2)
    nx.draw_networkx_labels(G, pos, labels=node_labels, font_size=8, font_weight="bold", font_color="white")

    # Légende
    for label_txt, col in [("Utilisateur (user)", "#3b82f6"), ("Rôle (role)", "#f59e0b"), ("Ressource (resource)", "#10b981")]:
        plt.scatter([], [], c=col, s=160, label=label_txt, edgecolors="#0f172a")
    plt.legend(loc="upper center", bbox_to_anchor=(0.5, 1.07), ncol=3, frameon=False, fontsize=10)
    plt.title(f"Sous-graphe SaaS Multi-Tenant ({tenant_id}) : Utilisateurs → Rôles → Ressources", fontsize=12, pad=26)
    plt.axis("off")
    plt.tight_layout()
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    plt.savefig(output_path, dpi=180, bbox_inches="tight")
    plt.close()


def main():
    t0 = time.perf_counter()
    spark = build_spark()
    from graphframes import GraphFrame

    in_v = os.path.join("lake", "silver", "graph_input", "vertices")
    in_e = os.path.join("lake", "silver", "graph_input", "edges")
    vertices = spark.read.parquet(in_v).cache()
    edges = spark.read.parquet(in_e).cache()

    g = GraphFrame(vertices, edges)

    print("=" * 72)
    print("PARTIE 6 : ANALYSE DE GRAPHES MULTI-TENANT AVEC GRAPHFRAMES")
    print("=" * 72)

    # 1. Comptages par tenant
    v_counts = vertices.groupBy("tenant_id", "type").count().orderBy("tenant_id", "type")
    e_counts = edges.groupBy("tenant_id", "rel").count().orderBy("tenant_id", "rel")
    print("\n--- Sommets par tenant et type ---")
    v_counts.show(30, truncate=False)
    print("--- Arêtes par tenant et relation ---")
    e_counts.show(30, truncate=False)

    # 2. Contrôle strict de l'isolation inter-tenant
    cross_tenant_df = (
        edges.alias("e")
        .join(vertices.select(F.col("id").alias("s_id"), F.col("tenant_id").alias("src_tenant")), F.col("e.src") == F.col("s_id"))
        .join(vertices.select(F.col("id").alias("d_id"), F.col("tenant_id").alias("dst_tenant")), F.col("e.dst") == F.col("d_id"))
        .filter(F.col("src_tenant") != F.col("dst_tenant"))
        .select("e.src", "e.dst", "e.rel", "src_tenant", "dst_tenant")
    )
    cross_tenant_rows = [r.asDict() for r in cross_tenant_df.collect()]
    print(f"\n--- Contrôle d'isolation inter-tenant : {len(cross_tenant_rows)} violation(s) détectée(s) ---")
    cross_tenant_df.show(truncate=False)

    # Graphe isolé (hors violations inter-tenant) pour l'analyse structurelle par tenant
    clean_edges = (
        edges.alias("e")
        .join(vertices.select(F.col("id").alias("s_id"), F.col("tenant_id").alias("src_tenant")), F.col("e.src") == F.col("s_id"))
        .join(vertices.select(F.col("id").alias("d_id"), F.col("tenant_id").alias("dst_tenant")), F.col("e.dst") == F.col("d_id"))
        .filter(F.col("src_tenant") == F.col("dst_tenant"))
        .select("e.src", "e.dst", "e.rel", "e.tenant_id")
    )
    g_clean = GraphFrame(vertices, clean_edges)

    # 3. Recherche de motifs : utilisateur -> rôle -> ressource
    motifs_df = (
        g_clean.find("(u)-[e1]->(r); (r)-[e2]->(res)")
        .filter((F.col("e1.rel") == "HAS_ROLE") & (F.col("e2.rel") == "CAN_ACCESS"))
        .select(
            F.col("u.tenant_id").alias("tenant_id"),
            F.col("u.id").alias("user_id"),
            F.col("r.id").alias("role_id"),
            F.col("res.id").alias("resource_id"),
            F.col("res.sensitivity").alias("resource_sensitivity"),
        )
    )
    print(f"\n--- Motifs utilisateur -> rôle -> ressource : {motifs_df.count()} chaînes trouvées ---")
    motifs_df.show(15, truncate=False)

    # 4. Degrés (inDegrees, outDegrees, total degrees)
    deg_df = (
        vertices.select("id", "vertex_id", "tenant_id", "type", "label", "sensitivity")
        .join(g_clean.inDegrees, on="id", how="left")
        .join(g_clean.outDegrees, on="id", how="left")
        .join(g_clean.degrees, on="id", how="left")
        .fillna(0, subset=["inDegree", "outDegree", "degree"])
    )
    print("\n--- Top 12 sommets par degré total ---")
    deg_df.orderBy(F.desc("degree"), "id").show(12, truncate=False)

    # 5. Détection d'anomalies selon des seuils explicites
    user_role_counts = (
        clean_edges.filter(F.col("rel") == "HAS_ROLE")
        .groupBy("tenant_id", F.col("src").alias("entity_id"))
        .agg(F.countDistinct("dst").alias("metric_value"))
        .filter(F.col("metric_value") > MAX_ROLES_PER_USER)
        .withColumn("anomaly_type", F.lit("EXCESSIVE_ROLES_USER"))
        .withColumn(
            "reason",
            F.concat(F.lit("Utilisateur cumulant "), F.col("metric_value"), F.lit(f" rôles (> seuil {MAX_ROLES_PER_USER})")),
        )
    )

    res_role_exposure = (
        clean_edges.filter(F.col("rel") == "CAN_ACCESS")
        .join(vertices.select(F.col("id").alias("res_id"), "sensitivity"), F.col("dst") == F.col("res_id"))
        .filter(F.col("sensitivity").isin("high", "critical"))
        .groupBy("tenant_id", F.col("dst").alias("entity_id"))
        .agg(F.countDistinct("src").alias("metric_value"))
        .filter(F.col("metric_value") > MAX_ROLES_PER_HIGH_RESOURCE)
        .withColumn("anomaly_type", F.lit("OVER_EXPOSED_RESOURCE"))
        .withColumn(
            "reason",
            F.concat(F.lit("Ressource sensible accessible par "), F.col("metric_value"), F.lit(f" rôles (> seuil {MAX_ROLES_PER_HIGH_RESOURCE})")),
        )
    )

    cross_anomalies = (
        cross_tenant_df
        .select(
            F.col("src_tenant").alias("tenant_id"),
            F.col("src").alias("entity_id"),
            F.lit(1).cast("long").alias("metric_value"),
            F.lit("CROSS_TENANT_VIOLATION").alias("anomaly_type"),
            F.concat(F.lit("Lien inter-tenant non autorisé vers "), F.col("dst"), F.lit(" ("), F.col("dst_tenant"), F.lit(")")).alias("reason"),
        )
    )

    anomalies_df = user_role_counts.unionByName(res_role_exposure).unionByName(cross_anomalies)
    print("\n--- Anomalies détectées ---")
    anomalies_df.show(truncate=False)

    # 6. Export Parquet partitionné par tenant_id dans lake/gold/graph_analysis/
    gold_base = os.path.join("lake", "gold", "graph_analysis")
    motifs_df.write.mode("overwrite").partitionBy("tenant_id").parquet(os.path.join(gold_base, "motifs"))
    deg_df.write.mode("overwrite").partitionBy("tenant_id").parquet(os.path.join(gold_base, "degrees"))
    anomalies_df.write.mode("overwrite").partitionBy("tenant_id").parquet(os.path.join(gold_base, "anomalies"))

    # 7. Visualisation sous-graphe + JSON dashboard Next.js
    v_rows = [r.asDict() for r in vertices.collect()]
    e_rows = [r.asDict() for r in clean_edges.collect()]
    png_path = os.path.join("results", "part6_subgraph_T_ATLAS.png")
    render_subgraph_png(v_rows, e_rows, "T-ATLAS", png_path)

    elapsed = round(time.perf_counter() - t0, 3)
    summary = {
        "engine": "GraphFrames (PySpark 3.5.1 / graphframes 0.8.3-spark3.5-s_2.12)",
        "execution_time_sec": elapsed,
        "thresholds": {
            "max_roles_per_user": MAX_ROLES_PER_USER,
            "max_roles_per_high_resource": MAX_ROLES_PER_HIGH_RESOURCE,
            "cross_tenant_allowed": 0,
        },
        "vertices_by_tenant": [r.asDict() for r in v_counts.collect()],
        "edges_by_tenant": [r.asDict() for r in e_counts.collect()],
        "cross_tenant_violations": cross_tenant_rows,
        "total_motifs_user_role_resource": motifs_df.count(),
        "top_degrees": [r.asDict() for r in deg_df.orderBy(F.desc("degree"), "id").limit(15).collect()],
        "anomalies": [r.asDict() for r in anomalies_df.collect()],
        "subgraph_image": png_path,
        "gold_parquet_path": gold_base,
    }
    os.makedirs("results", exist_ok=True)
    with open(os.path.join("results", "part6_graphframes_results.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    print(f"\n[OK] GraphFrames terminé en {elapsed} s.")
    print(f"[OK] Exports Parquet : {gold_base}/{{motifs,degrees,anomalies}}")
    print(f"[OK] Visualisation   : {png_path}")
    print(f"[OK] JSON Dashboard  : results/part6_graphframes_results.json")
    spark.stop()


if __name__ == "__main__":
    main()
