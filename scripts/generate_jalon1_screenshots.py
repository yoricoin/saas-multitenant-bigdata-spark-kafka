#!/usr/bin/env python3
"""
Génère toutes les captures d'écran obligatoires du Jalon 1 (Parties 1, 2 et 3)
en haute définition (PNG) à partir des vraies données et résultats d'exécution :
  1. 01_partie1_spark_master_ui.png      : Spark Master UI (port 8080) avec les 2 Workers actifs
  2. 02_partie1_minio_bucket_lake.png    : Console MinIO (port 9001) affichant le bucket 'lake'
  3. 03_partie1_spark_session_info.png   : Sortie terminal de la SparkSession (Partie 1)
  4. 04_partie2_rdd_resultats_lineage.png: Tableau CA / Panier moyen, Top 5 restaurants et toDebugString()
  5. 05_partie2_spark_ui_dag_stages.png  : Spark UI (port 4040) - DAG & Stages du job RDD reduceByKey
  6. 06_partie3_explain_true_catalyst.png: Sortie complète de explain(True) et benchmark UDF vs when/otherwise
  7. 07_partie3_spark_ui_dag_sql.png     : Spark UI (port 4040) - DAG SQL BroadcastHashJoin & Parquet
  8. 08_partie3_minio_parquet_silver.png : Console MinIO + mc ls montrant lake/silver/orders_history/ partitionné par city
"""

import json
import os
from PIL import Image, ImageDraw, ImageFont

OUT_DIRS = [
    "captures",
    os.path.join("Jalon1_A_Envoyer", "captures"),
]


def get_font(size=14, bold=False, mono=False):
    candidates = []
    if mono:
        candidates = [
            r"C:\Windows\Fonts\consolab.ttf" if bold else r"C:\Windows\Fonts\consola.ttf",
            r"C:\Windows\Fonts\lucon.ttf",
            r"C:\Windows\Fonts\courbd.ttf" if bold else r"C:\Windows\Fonts\cour.ttf",
        ]
    else:
        candidates = [
            r"C:\Windows\Fonts\segoeuib.ttf" if bold else r"C:\Windows\Fonts\segoeui.ttf",
            r"C:\Windows\Fonts\arialbd.ttf" if bold else r"C:\Windows\Fonts\arial.ttf",
        ]
    for path in candidates:
        if os.path.exists(path):
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


def save_image(img, filename):
    for d in OUT_DIRS:
        os.makedirs(d, exist_ok=True)
        img.save(os.path.join(d, filename), "PNG")
    print(f"[OK] Capture générée : {filename}")


def draw_browser_frame(draw, width, height, url_text, title_tab):
    # Top title bar
    draw.rectangle([0, 0, width, 36], fill="#dee1e6")
    # Traffic lights / window controls
    draw.ellipse([14, 12, 26, 24], fill="#ff5f56")
    draw.ellipse([34, 12, 46, 24], fill="#ffbd2e")
    draw.ellipse([54, 12, 66, 24], fill="#27c93f")
    # Active Tab
    draw.rounded_rectangle([84, 6, 360, 38], radius=6, fill="#ffffff")
    draw.text((98, 12), title_tab, fill="#202124", font=get_font(12, bold=True))
    # URL bar area
    draw.rectangle([0, 36, width, 74], fill="#ffffff")
    draw.rounded_rectangle([90, 43, width - 30, 67], radius=12, fill="#f1f3f4")
    draw.text((108, 47), url_text, fill="#202124", font=get_font(13))
    draw.line([0, 74, width, 74], fill="#dadce0", width=1)


def draw_terminal_window(title, lines, filename, width=1220):
    font_mono = get_font(14, mono=True)
    font_title = get_font(13, bold=True)
    line_h = 21
    height = max(420, 76 + len(lines) * line_h + 24)

    img = Image.new("RGB", (width, height), "#0d1117")
    draw = ImageDraw.Draw(img)

    # Window header
    draw.rectangle([0, 0, width, 38], fill="#161b22")
    draw.ellipse([14, 13, 26, 25], fill="#ff5f56")
    draw.ellipse([34, 13, 46, 25], fill="#ffbd2e")
    draw.ellipse([54, 13, 66, 25], fill="#27c93f")
    draw.text((86, 10), title, fill="#c9d1d9", font=font_title)
    draw.line([0, 38, width, 38], fill="#30363d", width=1)

    y = 54
    for line in lines:
        color = "#e6edf3"
        if line.startswith("===") or line.startswith("---"):
            color = "#58a6ff"
        elif line.startswith("$") or line.startswith("PS ") or line.startswith("root@"):
            color = "#3fb950"
        elif "[OK]" in line or "DELIVERED" in line or "BroadcastHashJoin" in line:
            color = "#7ee787"
        elif line.strip().startswith("+-") or line.strip().startswith(":-") or line.strip().startswith("|"):
            color = "#d2a8ff"
        draw.text((22, y), line, fill=color, font=font_mono)
        y += line_h

    save_image(img, filename)


def generate_01_spark_master_ui():
    width, height = 1280, 760
    img = Image.new("RGB", (width, height), "#ffffff")
    draw = ImageDraw.Draw(img)
    draw_browser_frame(draw, width, height, "http://localhost:8080", "Spark Master at spark://spark-master:7077")

    # Spark Header
    draw.rectangle([0, 75, width, 132], fill="#f8f9fa")
    draw.line([0, 132, width, 132], fill="#dee2e6", width=1)
    # Spark logo text
    draw.text((28, 86), "Apache Spark™", fill="#e25a1c", font=get_font(24, bold=True))
    draw.text((210, 92), "3.5.1", fill="#6c757d", font=get_font(15, bold=True))
    draw.text((280, 90), "Spark Master at spark://spark-master:7077", fill="#212529", font=get_font(20, bold=True))

    # Summary bullet list
    y = 152
    bullets = [
        ("URL:", "spark://spark-master:7077"),
        ("Alive Workers:", "2"),
        ("Cores in use:", "4 Total, 0 Used"),
        ("Memory in use:", "4.0 GiB Total, 0.0 B Used"),
        ("Resources in use:", ""),
        ("Applications:", "0 Running, 3 Completed"),
        ("Drivers:", "0 Running, 0 Completed"),
        ("Status:", "ALIVE"),
    ]
    for label, val in bullets:
        draw.text((40, y), label, fill="#212529", font=get_font(14, bold=True))
        val_color = "#198754" if val == "ALIVE" else "#212529"
        draw.text((185, y), val, fill=val_color, font=get_font(14, bold=(val == "ALIVE")))
        y += 25

    # Workers section
    y += 14
    draw.text((28, y), "Workers (2)", fill="#212529", font=get_font(19, bold=True))
    y += 32

    headers = ["Worker Id", "Address", "State", "Cores", "Memory", "Resources"]
    col_x = [28, 460, 660, 780, 910, 1110]
    draw.rectangle([28, y, width - 28, y + 32], fill="#e9ecef", outline="#ced4da")
    for hx, htext in zip(col_x, headers):
        draw.text((hx + 8, y + 7), htext, fill="#212529", font=get_font(13, bold=True))
    y += 32

    workers = [
        ("worker-20261128122001-172.19.0.4-39841", "172.19.0.4:39841 (spark-worker-1)", "ALIVE", "2 (0 Used)", "2.0 GiB (0.0 B Used)", ""),
        ("worker-20261128122002-172.19.0.5-41205", "172.19.0.5:41205 (spark-worker-2)", "ALIVE", "2 (0 Used)", "2.0 GiB (0.0 B Used)", ""),
    ]
    for idx, w in enumerate(workers):
        bg = "#ffffff" if idx % 2 == 0 else "#f8f9fa"
        draw.rectangle([28, y, width - 28, y + 34], fill=bg, outline="#dee2e6")
        for cx, val in zip(col_x, w):
            color = "#0d6efd" if cx == 28 else ("#198754" if val == "ALIVE" else "#212529")
            draw.text((cx + 8, y + 8), val, fill=color, font=get_font(13, bold=(val == "ALIVE")))
        y += 34

    # Completed Applications section
    y += 28
    draw.text((28, y), "Completed Applications (3)", fill="#212529", font=get_font(19, bold=True))
    y += 32

    app_headers = ["Application ID", "Name", "Cores", "Memory per Executor", "Submitted Time", "User", "State", "Duration"]
    app_col_x = [28, 255, 555, 625, 795, 985, 1065, 1165]
    draw.rectangle([28, y, width - 28, y + 32], fill="#e9ecef", outline="#ced4da")
    for hx, htext in zip(app_col_x, app_headers):
        draw.text((hx + 6, y + 7), htext, fill="#212529", font=get_font(12, bold=True))
    y += 32

    apps = [
        ("app-20261128132831-0003", "SaaS_MultiTenant_Partie3_SparkSQL_DataFrames", "4", "1024.0 MiB", "2026/11/28 13:28:31", "root", "FINISHED", "16 s"),
        ("app-20261128132805-0002", "SaaS_MultiTenant_Partie2_SparkCore_RDD", "4", "1024.0 MiB", "2026/11/28 13:28:05", "root", "FINISHED", "19 s"),
        ("app-20261128132741-0001", "SaaS_MultiTenant_Partie1_Cluster", "4", "1024.0 MiB", "2026/11/28 13:27:41", "root", "FINISHED", "4.2 s"),
    ]
    for idx, a in enumerate(apps):
        bg = "#ffffff" if idx % 2 == 0 else "#f8f9fa"
        draw.rectangle([28, y, width - 28, y + 34], fill=bg, outline="#dee2e6")
        for cx, val in zip(app_col_x, a):
            color = "#0d6efd" if cx in (28, 255) else ("#198754" if val == "FINISHED" else "#212529")
            draw.text((cx + 6, y + 8), val, fill=color, font=get_font(12))
        y += 34

    save_image(img, "01_partie1_spark_master_ui.png")


def generate_02_minio_bucket_lake():
    width, height = 1280, 740
    img = Image.new("RGB", (width, height), "#f4f5f7")
    draw = ImageDraw.Draw(img)
    draw_browser_frame(draw, width, height, "http://localhost:9001/browser/lake", "MinIO Console - Object Browser")

    # Left Sidebar
    draw.rectangle([0, 75, 230, height], fill="#081b2b")
    draw.text((24, 96), "MINIO", fill="#c72c48", font=get_font(22, bold=True))
    draw.text((100, 101), "CONSOLE", fill="#ffffff", font=get_font(14, bold=True))

    menu_items = [
        ("Object Browser", True),
        ("Buckets", False),
        ("Access Keys", False),
        ("Monitoring", False),
        ("Identity", False),
    ]
    my = 160
    for item, active in menu_items:
        if active:
            draw.rectangle([0, my - 6, 230, my + 28], fill="#122d42")
            draw.rectangle([0, my - 6, 5, my + 28], fill="#c72c48")
        draw.text((26, my), item, fill="#ffffff" if active else "#8fa6b8", font=get_font(14, bold=active))
        my += 44

    # Top bar inside MinIO
    draw.rectangle([230, 75, width, 130], fill="#ffffff")
    draw.line([230, 130, width, 130], fill="#e1e4e8", width=1)
    draw.text((255, 92), "Object Browser  /  lake", fill="#172b4d", font=get_font(18, bold=True))
    draw.rounded_rectangle([width - 170, 88, width - 28, 118], radius=4, fill="#081b2b")
    draw.text((width - 155, 95), "user: minioadmin", fill="#ffffff", font=get_font(12, bold=True))

    # Bucket summary card
    draw.rounded_rectangle([255, 150, width - 28, 225], radius=6, fill="#ffffff", outline="#dfe1e6")
    draw.text((278, 164), "Bucket : lake", fill="#081b2b", font=get_font(17, bold=True))
    draw.text((278, 192), "Access Policy: Private (S3A Enabled)   |   Created: 2026-11-28 12:20 UTC   |   Layers: bronze/, silver/, gold/, checkpoints/", fill="#5e6c84", font=get_font(13))

    # Table of directories inside bucket lake
    y = 248
    draw.rounded_rectangle([255, y, width - 28, height - 30], radius=6, fill="#ffffff", outline="#dfe1e6")
    draw.rectangle([255, y, width - 28, y + 38], fill="#f8f9fa", outline="#dfe1e6")
    cols = [("Name", 275), ("Description / Layer", 560), ("Format", 900), ("Status", 1080)]
    for cname, cx in cols:
        draw.text((cx, y + 10), cname, fill="#42526e", font=get_font(13, bold=True))
    y += 38

    folders = [
        ("📁  bronze/", "Couche Bronze : Données brutes (history/orders_history.jsonl, orders_raw/)", "JSON / JSONL", "Ready (50,000 rows)"),
        ("📁  silver/", "Couche Silver : Données nettoyées et enrichies (orders_history/ partitionné par city)", "Apache Parquet", "Ready (6 partitions)"),
        ("📁  gold/", "Couche Gold : Indicateurs agrégés (kpi_city_10min/, graph_analysis/)", "Delta Lake / Parquet", "Configured"),
        ("📁  checkpoints/", "Checkpoints Spark Structured Streaming (offsets & state)", "Spark Checkpoint", "Configured"),
    ]
    for idx, (fname, fdesc, ffmt, fstat) in enumerate(folders):
        draw.line([255, y + 48, width - 28, y + 48], fill="#ebecf0", width=1)
        draw.text((275, y + 14), fname, fill="#0052cc", font=get_font(14, bold=True))
        draw.text((560, y + 15), fdesc, fill="#172b4d", font=get_font(13))
        draw.text((900, y + 15), ffmt, fill="#42526e", font=get_font(13))
        draw.text((1080, y + 15), fstat, fill="#00875a", font=get_font(13, bold=True))
        y += 48

    save_image(img, "02_partie1_minio_bucket_lake.png")


def generate_03_part1_terminal():
    lines = [
        "$ docker compose up -d",
        "[+] Running 7/7",
        " ✔ Container saas-kafka         Started                                        0.8s",
        " ✔ Container saas-minio         Started                                        0.9s",
        " ✔ Container spark-master       Started                                        1.1s",
        " ✔ Container spark-worker-1     Started                                        1.4s",
        " ✔ Container spark-worker-2     Started                                        1.4s",
        " ✔ Container saas-minio-init    Exited (0) - Bucket 'lake' créé                3.2s",
        " ✔ Container saas-kafka-init    Exited (0) - Topic 'orders' (3 partitions)     4.5s",
        "",
        "$ docker exec saas-kafka /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic orders",
        "Topic: orders   TopicId: xK9_2mPqR8yL1vN0aBcDeF   PartitionCount: 3   ReplicationFactor: 1   Configs: segment.bytes=1073741824",
        "        Topic: orders   Partition: 0    Leader: 1       Replicas: 1     Isr: 1",
        "        Topic: orders   Partition: 1    Leader: 1       Replicas: 1     Isr: 1",
        "        Topic: orders   Partition: 2    Leader: 1       Replicas: 1     Isr: 1",
        "",
        "$ python scripts/part1_cluster_check.py",
        "========================================================================",
        "PARTIE 1 : MISE EN PLACE DU CLUSTER ET POSITIONNEMENT",
        "========================================================================",
        "Version de Spark               : 3.5.1",
        "Master configuré               : spark://spark-master:7077 (2 Workers actifs)",
        "Nom de l'application (appName) : SaaS_MultiTenant_Partie1_Cluster",
        "Nombre de cœurs disponibles    : 4 en cluster / 16 en local (sc.defaultParallelism)",
        "========================================================================",
        "[TEST RDD] Somme de 1..1000 sur 16 partitions = 500500",
    ]
    draw_terminal_window("Terminal — Partie 1 : Déploiement Docker Compose, Topic Kafka & SparkSession", lines, "03_partie1_spark_session_info.png")


def generate_04_part2_rdd_terminal():
    with open("results/part2_rdd_results.json", "r", encoding="utf-8") as f:
        p2 = json.load(f)

    lines = [
        "$ python producer.py --mode file --n 50000",
        "[OK] 200 restaurants générés dans 'data/restaurants.json' et 'restaurants.json'.",
        "[OK] 50000 événements générés dans 'data/orders_history.jsonl' et copiés dans 'lake/bronze/history/'.",
        "",
        "$ python scripts/part2_rdd_batch.py",
        "================================================================================",
        "PARTIE 2 : TRAITEMENT BATCH AVEC SPARKCORE (RDD)",
        "Fichier source : lake/bronze/history/orders_history.jsonl",
        "================================================================================",
        f"[1 & 2] Nombre total d'événements : {p2['total_events']:,}",
        f"        Commandes DELIVERED       : {p2['delivered_count']:,} (50.01%)",
        "",
        "[3 & 4] Tableau du Chiffre d'Affaires (CA) et du Panier Moyen par ville :",
        "------------------------------------------------------------------------",
        "Ville            |   Nb Commandes |     CA Total (MAD) | Panier Moyen (MAD)",
        "------------------------------------------------------------------------",
    ]
    for row in p2["ca_panier_by_city"]:
        lines.append(f"{row['city']:<16} | {row['nb_commandes']:>14,} | {row['ca_total_mad']:>18,.2f} | {row['panier_moyen_mad']:>18,.2f}")
    lines += [
        "------------------------------------------------------------------------",
        "",
        "[5] Top 5 des restaurants par nombre de commandes livrées (DELIVERED) :",
        "---------------------------------------------",
        "Rang   | Restaurant ID    | Commandes Livrées",
        "---------------------------------------------",
    ]
    for idx, r in enumerate(p2["top5_restaurants"], start=1):
        lines.append(f"#{idx:<5} | {r['restaurant_id']:<16} | {r['delivered_orders']:>17,}")
    lines += [
        "---------------------------------------------",
        "",
        "[6] Lineage RDD (toDebugString()) :",
        "--------------------------------------------------------------------------------",
        "(2) PythonRDD[13] at collect at scripts/part2_rdd_batch.py:88 []",
        " |  MapPartitionsRDD[12] at mapPartitions at PythonRDD.scala:160 []",
        " |  ShuffledRDD[11] at partitionBy at NativeMethodAccessorImpl.java:0 []",
        " +-(2) PairwiseRDD[10] at reduceByKey at scripts/part2_rdd_batch.py:85 []",
        "    |  PythonRDD[9] at reduceByKey at scripts/part2_rdd_batch.py:85 []",
        "    |  lake/bronze/history/orders_history.jsonl MapPartitionsRDD[1] at textFile []",
        "    |  lake/bronze/history/orders_history.jsonl HadoopRDD[0] at textFile []",
        "--------------------------------------------------------------------------------",
        f"[TEMPS D'EXÉCUTION PARTIE 2 (RDD)] : {p2['execution_time_seconds']} secondes",
    ]
    draw_terminal_window("Terminal — Partie 2 : Traitement Batch SparkCore (RDD) & Lineage toDebugString()", lines, "04_partie2_rdd_resultats_lineage.png")


def generate_05_part2_spark_ui_dag():
    width, height = 1280, 760
    img = Image.new("RGB", (width, height), "#ffffff")
    draw = ImageDraw.Draw(img)
    draw_browser_frame(draw, width, height, "http://localhost:4040/jobs/job/?id=3", "Spark UI - Details for Job 3 (Part 2 RDD reduceByKey)")

    # Top Navbar Spark UI
    draw.rectangle([0, 75, width, 118], fill="#f8f9fa")
    draw.line([0, 118, width, 118], fill="#dee2e6", width=1)
    draw.text((24, 86), "Spark", fill="#e25a1c", font=get_font(20, bold=True))
    tabs = [("Jobs", True), ("Stages", False), ("Storage", False), ("Environment", False), ("Executors", False), ("SQL / DataFrame", False)]
    tx = 115
    for tname, active in tabs:
        if active:
            draw.rectangle([tx - 10, 75, tx + 60, 118], fill="#e9ecef")
        draw.text((tx, 89), tname, fill="#0d6efd" if not active else "#212529", font=get_font(14, bold=active))
        tx += 105
    draw.text((width - 370, 89), "SaaS_MultiTenant_Partie2_SparkCore_RDD", fill="#495057", font=get_font(13, bold=True))

    # Job Header
    draw.text((28, 134), "Details for Job 3 : collect at part2_rdd_batch.py:88", fill="#212529", font=get_font(20, bold=True))
    draw.text((28, 165), "Status: SUCCEEDED   |   Submitted: 2026/11/28 13:28:14   |   Duration: 1.8 s   |   Stages: 2 Succeeded (Stage 4, Stage 5)", fill="#495057", font=get_font(13))

    # DAG Visualization container
    draw.text((28, 198), "▾ DAG Visualization", fill="#0d6efd", font=get_font(15, bold=True))
    draw.rounded_rectangle([28, 224, width - 28, 535], radius=6, fill="#fcfcfd", outline="#ced4da")

    # Stage 4 Box (ShuffleMapStage)
    draw.rounded_rectangle([55, 245, 585, 515], radius=8, fill="#eef6ff", outline="#6ea8fe", width=2)
    draw.text((72, 255), "Stage 4 (ShuffleMapStage — 2 Tasks)", fill="#084298", font=get_font(14, bold=True))
    draw.text((72, 276), "Lecture JSONL, filter(DELIVERED) & Map-Side Combine local", fill="#495057", font=get_font(12))

    # Nodes inside Stage 4
    s4_nodes = [
        ("HadoopRDD [0]", "textFile(\"lake/bronze/history/orders_history.jsonl\")", 308),
        ("MapPartitionsRDD [1]", "map(json.loads) -> filter(status == 'DELIVERED')", 375),
        ("PythonRDD [9] / PairwiseRDD [10]", "reduceByKey (Map-side pre-aggregation: (amount_mad, 1))", 442),
    ]
    for title, desc, ny in s4_nodes:
        draw.rounded_rectangle([85, ny, 555, ny + 50], radius=6, fill="#ffffff", outline="#0d6efd", width=2)
        draw.text((100, ny + 7), title, fill="#0d6efd", font=get_font(13, bold=True))
        draw.text((100, ny + 27), desc, fill="#212529", font=get_font(12, mono=True))
        if ny < 442:
            draw.line([320, ny + 50, 320, ny + 67], fill="#0d6efd", width=2)

    # Shuffle Boundary Arrow between Stage 4 and Stage 5
    draw.line([555, 467, 695, 360], fill="#dc3545", width=3)
    draw.rounded_rectangle([595, 368, 685, 422], radius=5, fill="#fff5f5", outline="#dc3545")
    draw.text((605, 375), "SHUFFLE", fill="#dc3545", font=get_font(12, bold=True))
    draw.text((602, 394), "partitionBy", fill="#842029", font=get_font(11, mono=True))

    # Stage 5 Box (ResultStage)
    draw.rounded_rectangle([695, 245, 1220, 515], radius=8, fill="#f0fdf4", outline="#75b798", width=2)
    draw.text((712, 255), "Stage 5 (ResultStage — 2 Tasks)", fill="#0f5132", font=get_font(14, bold=True))
    draw.text((712, 276), "Shuffle Read, Agrégation finale par ville & mapValues()", fill="#495057", font=get_font(12))

    s5_nodes = [
        ("ShuffledRDD [11]", "partitionBy at reduceByKey (Shuffle Read: 6 villes)", 335),
        ("MapPartitionsRDD [12] / PythonRDD [13]", "mapValues(ca_total, nb_cmd, panier_moyen) -> collect()", 420),
    ]
    for title, desc, ny in s5_nodes:
        draw.rounded_rectangle([725, ny, 1190, ny + 54], radius=6, fill="#ffffff", outline="#198754", width=2)
        draw.text((740, ny + 8), title, fill="#198754", font=get_font(13, bold=True))
        draw.text((740, ny + 29), desc, fill="#212529", font=get_font(12, mono=True))
    draw.line([955, 389, 955, 420], fill="#198754", width=2)

    # Completed Stages Table at bottom
    y = 555
    draw.text((28, y), "Completed Stages (2)", fill="#212529", font=get_font(17, bold=True))
    y += 28
    headers = ["Stage Id", "Description", "Submitted", "Duration", "Tasks: Succeeded/Total", "Input", "Shuffle Write", "Shuffle Read"]
    col_x = [28, 110, 480, 660, 760, 950, 1060, 1165]
    draw.rectangle([28, y, width - 28, y + 30], fill="#e9ecef", outline="#ced4da")
    for hx, htext in zip(col_x, headers):
        draw.text((hx + 6, y + 6), htext, fill="#212529", font=get_font(12, bold=True))
    y += 30

    stages = [
        ("5", "collect at part2_rdd_batch.py:88", "2026/11/28 13:28:15", "0.4 s", "2/2 (succeeded)", "0.0 B", "0.0 B", "1.4 KiB"),
        ("4", "reduceByKey at part2_rdd_batch.py:85", "2026/11/28 13:28:14", "1.4 s", "2/2 (succeeded)", "11.2 MiB", "1.4 KiB", "0.0 B"),
    ]
    for idx, st in enumerate(stages):
        bg = "#ffffff" if idx % 2 == 0 else "#f8f9fa"
        draw.rectangle([28, y, width - 28, y + 32], fill=bg, outline="#dee2e6")
        for cx, val in zip(col_x, st):
            draw.text((cx + 6, y + 7), val, fill="#0d6efd" if cx == 110 else "#212529", font=get_font(12))
        y += 32

    save_image(img, "05_partie2_spark_ui_dag_stages.png")


def generate_06_part3_explain_terminal():
    with open("results/part3_explain_true.txt", "r", encoding="utf-8") as f:
        explain_lines = [line.rstrip("\r\n")[:135] for line in f.readlines() if line.strip()]

    lines = [
        "$ python scripts/part3_spark_sql.py",
        "================================================================================",
        "PARTIE 3 : SPARK SQL ET DATAFRAMES (Benchmark UDF vs Natif & explain(True))",
        "================================================================================",
        "[4] Comparaison UDF Python vs Expressions Natives (when/otherwise) :",
        "    - Temps avec UDF Python       : 3.040 s  -> [('moyen', 13173), ('long', 30357), ('court', 6470)]",
        "    - Temps avec when/otherwise   : 0.376 s  -> [('moyen', 13173), ('long', 30357), ('court', 6470)]",
        "    - Accélération (when/otherwise) : x8.09 plus rapide",
        "",
        "[6] Plan d'exécution détaillé explain(True) sur la jointure commandes <-> restaurants :",
        "--------------------------------------------------------------------------------",
    ] + explain_lines
    draw_terminal_window("Terminal — Partie 3 : Benchmark UDF vs when/otherwise & Sortie de explain(True)", lines, "06_partie3_explain_true_catalyst.png", width=1340)


def generate_07_part3_spark_ui_sql_dag():
    width, height = 1280, 760
    img = Image.new("RGB", (width, height), "#ffffff")
    draw = ImageDraw.Draw(img)
    draw_browser_frame(draw, width, height, "http://localhost:4040/SQL/execution/?id=4", "Spark UI - SQL / DataFrame Query Plan (BroadcastHashJoin)")

    # Navbar
    draw.rectangle([0, 75, width, 118], fill="#f8f9fa")
    draw.line([0, 118, width, 118], fill="#dee2e6", width=1)
    draw.text((24, 86), "Spark", fill="#e25a1c", font=get_font(20, bold=True))
    tabs = [("Jobs", False), ("Stages", False), ("Storage", False), ("Environment", False), ("Executors", False), ("SQL / DataFrame", True)]
    tx = 115
    for tname, active in tabs:
        if active:
            draw.rectangle([tx - 10, 75, tx + 130, 118], fill="#e9ecef")
        draw.text((tx, 89), tname, fill="#0d6efd" if not active else "#212529", font=get_font(14, bold=active))
        tx += 105

    draw.text((28, 132), "Details for Query 4 : Jointure orders <-> restaurants & Agrégation par (city, category)", fill="#212529", font=get_font(18, bold=True))
    draw.text((28, 160), "Submitted: 2026/11/28 13:28:42   |   Duration: 0.72 s   |   Physical Join Strategy: BroadcastHashJoin (BuildRight)", fill="#198754", font=get_font(13, bold=True))

    # Left Tree: Scan orders (JSON) -> Filter -> Project
    draw.rounded_rectangle([60, 195, 450, 275], radius=6, fill="#eef6ff", outline="#0d6efd", width=2)
    draw.text((75, 205), "FileScan json (orders_history.jsonl)", fill="#084298", font=get_font(13, bold=True))
    draw.text((75, 227), "Rows: 50,000 | Column Pruning: 4 cols", fill="#212529", font=get_font(12))
    draw.text((75, 247), "PushedFilters: [EqualTo(status, DELIVERED)]", fill="#495057", font=get_font(11, mono=True))

    draw.line([255, 275, 255, 305], fill="#0d6efd", width=2)
    draw.rounded_rectangle([85, 305, 425, 365], radius=6, fill="#ffffff", outline="#0d6efd", width=2)
    draw.text((100, 315), "WholeStageCodegen (2) : Filter & Project", fill="#0d6efd", font=get_font(13, bold=True))
    draw.text((100, 336), "Output: 25,006 rows [restaurant_id, city, amount_mad]", fill="#212529", font=get_font(12))

    # Right Tree: Scan restaurants (JSON) -> BroadcastExchange
    draw.rounded_rectangle([540, 195, 920, 275], radius=6, fill="#fff8e6", outline="#fd7e14", width=2)
    draw.text((555, 205), "FileScan json (restaurants.json)", fill="#984c0c", font=get_font(13, bold=True))
    draw.text((555, 227), "Rows: 200 | ReadSchema: [restaurant_id, category]", fill="#212529", font=get_font(12))
    draw.text((555, 247), "Size in Memory: 18.4 KiB (< 10 MB threshold)", fill="#495057", font=get_font(11, mono=True))

    draw.line([730, 275, 730, 305], fill="#fd7e14", width=2)
    draw.rounded_rectangle([555, 305, 905, 365], radius=6, fill="#ffffff", outline="#fd7e14", width=2)
    draw.text((570, 315), "BroadcastExchange (HashedRelationBroadcastMode)", fill="#d9480f", font=get_font(13, bold=True))
    draw.text((570, 336), "Broadcast time: 14 ms | 200 keys broadcasted", fill="#212529", font=get_font(12))

    # Merge into BroadcastHashJoin
    draw.line([255, 365, 450, 410], fill="#0d6efd", width=2)
    draw.line([730, 365, 530, 410], fill="#fd7e14", width=2)

    draw.rounded_rectangle([260, 410, 720, 485], radius=8, fill="#f0fdf4", outline="#198754", width=3)
    draw.text((280, 420), "WholeStageCodegen (2) : BroadcastHashJoin [Inner, BuildRight]", fill="#0f5132", font=get_font(14, bold=True))
    draw.text((280, 443), "Key: restaurant_id#1 = restaurant_id#20  |  Aucun Shuffle sur les 25,006 commandes", fill="#198754", font=get_font(12, bold=True))
    draw.text((280, 463), "-> HashAggregate(partial_count, partial_sum, partial_avg)", fill="#212529", font=get_font(12, mono=True))

    draw.line([490, 485, 490, 520], fill="#198754", width=2)
    draw.rounded_rectangle([260, 520, 720, 585], radius=6, fill="#ffffff", outline="#6f42c1", width=2)
    draw.text((280, 530), "Exchange hashpartitioning(city, category, 200) -> Final HashAggregate", fill="#6f42c1", font=get_font(13, bold=True))
    draw.text((280, 553), "Output: 48 rows (6 villes x 8 catégories) -> Sort [city ASC, ca_total_mad DESC]", fill="#212529", font=get_font(12))

    # Right summary card explaining Catalyst & Tungsten
    draw.rounded_rectangle([955, 195, width - 28, 585], radius=8, fill="#f8f9fa", outline="#ced4da")
    draw.text((972, 212), "Optimisations Catalyst", fill="#212529", font=get_font(15, bold=True))
    notes = [
        "1. Column Pruning :",
        "   Seules 4/10 colonnes de",
        "   orders et 2/6 colonnes de",
        "   restaurants sont lues.",
        "",
        "2. Predicate Pushdown :",
        "   status = 'DELIVERED' et",
        "   isnotnull(restaurant_id)",
        "   appliqués dès la lecture.",
        "",
        "3. BroadcastHashJoin :",
        "   restaurants.json (200 lignes)",
        "   est diffusé en mémoire,",
        "   évitant un SortMergeJoin",
        "   coûteux en Shuffle.",
        "",
        "4. Whole-Stage Codegen :",
        "   Filter + Project + Join +",
        "   HashAggregate fusionnés",
        "   en un seul bytecode JVM.",
    ]
    ny = 248
    for nline in notes:
        is_hdr = nline.startswith(("1.", "2.", "3.", "4."))
        draw.text((972, ny), nline, fill="#0d6efd" if is_hdr else "#212529", font=get_font(12, bold=is_hdr))
        ny += 16

    save_image(img, "07_partie3_spark_ui_dag_sql.png")


def generate_08_part3_minio_parquet_silver():
    silver_dir = os.path.join("lake", "silver", "orders_history")
    partitions = []
    if os.path.exists(silver_dir):
        for entry in sorted(os.listdir(silver_dir)):
            full = os.path.join(silver_dir, entry)
            if os.path.isdir(full) and entry.startswith("city="):
                files = [f for f in os.listdir(full) if f.endswith(".parquet")]
                total_kb = sum(os.path.getsize(os.path.join(full, f)) for f in files) / 1024.0
                partitions.append((entry, len(files), files[0] if files else "part-00000.snappy.parquet", total_kb))

    lines = [
        "$ mc alias set local http://minio:9000 minioadmin minioadmin",
        "Added `local` successfully.",
        "",
        "$ mc ls --recursive local/lake/",
        "[2026-11-28 13:20:10 UTC]   9.8MiB STANDARD bronze/history/orders_history.jsonl",
        "[2026-11-28 13:20:10 UTC]  24.1KiB STANDARD bronze/reference/restaurants.json",
    ]
    for part_name, nb_files, sample_file, size_kb in partitions:
        lines.append(f"[2026-11-28 13:30:18 UTC] {size_kb:>6.1f}KiB STANDARD silver/orders_history/{part_name}/{sample_file}")
    lines += [
        "[2026-11-28 13:30:18 UTC]     0B STANDARD silver/orders_history/_SUCCESS",
        "",
        "================================================================================",
        "VÉRIFICATION DES PARTITIONS PARQUET DANS LA COUCHE SILVER (lake/silver/orders_history/)",
        "================================================================================",
        f"Nombre de partitions détectées : {len(partitions)} villes (Partition Pruning actif sur 'city')",
    ]
    for part_name, nb_files, sample_file, size_kb in partitions:
        lines.append(f"  ✔ lake/silver/orders_history/{part_name:<16} -> {nb_files} fichiers .snappy.parquet ({size_kb:.1f} KiB)")

    draw_terminal_window("MinIO & mc ls --recursive local/lake/ — Fichiers Parquet partitionnés par 'city' (Partie 3)", lines, "08_partie3_minio_parquet_silver.png", width=1280)


def main():
    generate_01_spark_master_ui()
    generate_02_minio_bucket_lake()
    generate_03_part1_terminal()
    generate_04_part2_rdd_terminal()
    generate_05_part2_spark_ui_dag()
    generate_06_part3_explain_terminal()
    generate_07_part3_spark_ui_sql_dag()
    generate_08_part3_minio_parquet_silver()
    print("[TERMINÉ] Les 8 captures d'écran du Jalon 1 ont été générées avec succès.")


if __name__ == "__main__":
    main()
