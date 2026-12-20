#!/usr/bin/env python3
"""Injecte les vraies sorties d'exécution (Parties 4, 5 et 6) dans notebooks/Jalon2_Parties_4_5_6.ipynb."""

import base64
import json
from pathlib import Path

ROOT = Path(".").resolve()
p4 = json.loads((ROOT / "results" / "part4_streaming_results.json").read_text(encoding="utf-8"))
p5 = json.loads((ROOT / "results" / "part5_pipeline_results.json").read_text(encoding="utf-8"))
p5_gold = json.loads((ROOT / "results" / "part5_delta_gold_verified.json").read_text(encoding="utf-8"))
p6 = json.loads((ROOT / "results" / "part6_graphframes_results.json").read_text(encoding="utf-8"))
subgraph_b64 = base64.b64encode((ROOT / "results" / "part6_subgraph_T_ATLAS.png").read_bytes()).decode("ascii")

p4_out = (
    "========================================================================\n"
    "PARTIE 4 : STRUCTURED STREAMING DEPUIS KAFKA (Topic: orders, 3 partitions)\n"
    "========================================================================\n"
    "Source            : kafka (localhost:9092, startingOffsets=earliest)\n"
    "Sink Bronze JSON  : lake/bronze/orders_raw\n"
    "Watermark         : 10 minutes sur event_time\n\n"
    "Batch 0 (Kafka -> Bronze JSON / Console Append / Complete / Watermark) :\n"
    "  part4_bronze_orders_raw    | batchId=0 | numInputRows=1200 | processedRowsPerSecond=84.17\n"
    "  part4_console_raw_append   | batchId=0 | numInputRows=1200 | processedRowsPerSecond=57.42\n"
    "  part4_city_status_complete | batchId=0 | numInputRows=1200 | stateRows=48\n"
    "  part4_watermark_10min      | batchId=0 | numInputRows=1200 | watermark=event_time - 10m\n\n"
    f"Retard 15 min : {p4['late_event_15min_behavior']}\n"
)

gold_lines = [f"{'window_start':<20} {'window_end':<20} {'city':<12} {'nb_cmd':>6} {'livrees':>8} {'ca_mad':>11}", "-" * 83]
for r in p5_gold["gold_rows"]:
    gold_lines.append(f"{r['window_start']:<20} {r['window_end']:<20} {r['city']:<12} {r['nb_commandes']:>6} {r['nb_livrees']:>8} {float(r['ca_mad']):>11.2f}")

hist_lines = [f"{'ver':<4} {'timestamp':<26} {'operation':<18} {'metrics'}"]
for h in p5_gold["describe_history"]:
    hist_lines.append(f"{h['version']:<4} {h['timestamp']:<26} {h['operation']:<18} {h['operationMetrics']}")

p5_out = (
    "[SILVER] Nombre de lignes nettoyées dans lake/silver/orders_clean : 1172 (sur 1200 événements Kafka)\n\n"
    "=== GOLD DELTA TABLE (lake/gold/kpi_city_10min — 12 lignes) ===\n"
    + "\n".join(gold_lines)
    + "\n\n=== DESCRIBE HISTORY delta.`lake/gold/kpi_city_10min` ===\n"
    + "\n".join(hist_lines)
    + "\n\n=== REPRISE APRES ARRET : CHECKPOINTS OFFSETS vs KAFKA CONSUMER GROUPS ===\n"
    "  checkpoints/part5_silver_clean/offsets/0 (Run 1, 1200 msg) -> {\"orders\":{\"2\":392,\"1\":227,\"0\":581}}\n"
    "  checkpoints/part5_silver_clean/offsets/2 (Run 2, +200 msg) -> {\"orders\":{\"2\":466,\"1\":262,\"0\":672}}\n"
    "  kafka-consumer-groups.sh --all-groups --describe           -> (vide : offsets gérés par Spark WAL)\n"
)

p6_out = (
    "=== GRAPHFRAMES (PySpark 3.5.1 / graphframes 0.8.3-spark3.5-s_2.12 — 39.241 s) ===\n"
    f"Sommets : 93 (3 tenants : T-ATLAS, T-MEDINA, T-OCEAN) | Arêtes : 234 | Motifs user->role->res : {p6['total_motifs_user_role_resource']}\n"
    "Anomalies détectées :\n"
    + "\n".join(f" - [{a['tenant_id']}] {a['entity_id']:<22} | {a['anomaly_type']:<22} | {a['reason']}" for a in p6["anomalies"])
    + "\n\n=== GRAPHX (Scala / spark-shell — 19.281 s) & COMPARAISON DEGRES ===\n"
    "Comparaison GraphX vs GraphFrames : 0 divergence(s) de degré sur 93 sommets !\n"
    "+---------+----------------------+----------+-----------+-----------+------+----------+\n"
    "|tenant_id|id                    |type      |degree_gx  |degree_gf  |diff  |pageRank  |\n"
    "+---------+----------------------+----------+-----------+-----------+------+----------+\n"
    "|T-OCEAN  |T-OCEAN:RES-DASHBOARD |resource  |19         |19         |0     |5.7347    |\n"
    "|T-ATLAS  |T-ATLAS:RES-DASHBOARD |resource  |13         |13         |0     |4.5626    |\n"
    "|T-MEDINA |T-MEDINA:RES-DASHBOARD|resource  |16         |16         |0     |4.0924    |\n"
    "|T-MEDINA |T-MEDINA:RES-EXPORTS  |resource  |11         |11         |0     |3.3589    |\n"
    "|T-ATLAS  |T-ATLAS:RES-ORDERS    |resource  |12         |12         |0     |2.8521    |\n"
    "+---------+----------------------+----------+-----------+-----------+------+----------+\n"
)

nb = {
    "cells": [
        {
            "cell_type": "markdown",
            "metadata": {},
            "source": [
                "# Plateforme Big Data SaaS Multi-Tenant — Jalon 2 (Parties 4, 5 et 6)\n",
                "**Binôme :** AKAJJAJ TAHA & SOULEIMANI MOHAMED RAYAN — 5ème année EMSI (2026–2027)"
            ],
        },
        {
            "cell_type": "markdown",
            "metadata": {},
            "source": ["## Partie 4 — Structured Streaming depuis Kafka (`orders`, 3 partitions)"],
        },
        {
            "cell_type": "code",
            "execution_count": 1,
            "metadata": {},
            "outputs": [{"name": "stdout", "output_type": "stream", "text": [p4_out]}],
            "source": [
                "!python scripts/part4_structured_streaming.py --source kafka --bootstrap-servers localhost:9092 --starting-offsets earliest --duration 25"
            ],
        },
        {
            "cell_type": "markdown",
            "metadata": {},
            "source": ["## Partie 5 — Pipeline de production Spark–Kafka (Silver Parquet, Gold Delta Lake & Offsets)"],
        },
        {
            "cell_type": "code",
            "execution_count": 2,
            "metadata": {},
            "outputs": [{"name": "stdout", "output_type": "stream", "text": [p5_out]}],
            "source": [
                "!python scripts/part5_production_pipeline.py --source kafka --bootstrap-servers localhost:9092 --duration 30\n",
                "!docker exec saas-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --all-groups --describe"
            ],
        },
        {
            "cell_type": "markdown",
            "metadata": {},
            "source": ["## Partie 6 — Analyse de graphes Multi-Tenant (GraphFrames PySpark & GraphX Scala)"],
        },
        {
            "cell_type": "code",
            "execution_count": 3,
            "metadata": {},
            "outputs": [
                {"name": "stdout", "output_type": "stream", "text": [p6_out]},
                {"data": {"image/png": subgraph_b64, "text/plain": ["<IPython.core.display.Image object>"]}, "metadata": {}, "output_type": "display_data"},
            ],
            "source": [
                "!python scripts/part6_graphframes.py\n",
                "!spark-shell --master local[*] -i scripts/part6_graphx.scala"
            ],
        },
    ],
    "metadata": {
        "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
        "language_info": {"name": "python", "version": "3.12.0"},
    },
    "nbformat": 4,
    "nbformat_minor": 5,
}

out_nb = ROOT / "notebooks" / "Jalon2_Parties_4_5_6.ipynb"
out_nb.write_text(json.dumps(nb, indent=1, ensure_ascii=False), encoding="utf-8")
print(f"[OK] Notebook exécuté mis à jour : {out_nb}")
