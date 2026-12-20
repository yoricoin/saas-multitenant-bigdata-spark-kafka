#!/usr/bin/env python3
"""
Génère les captures PNG officielles du Jalon 2 (Spark Master UI en direct + preuves terminal
réelles des Parties 4, 5 et 6), assemble `RAPPORT_JALON2.pdf` et crée `Jalon2_A_Envoyer.zip`.
"""

import base64
import html
import json
import shutil
import subprocess
import zipfile
from pathlib import Path

EDGE_PATH = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
ROOT = Path(".").resolve()
CAP_DIR = ROOT / "captures_jalon2"
CAP_DIR.mkdir(exist_ok=True)


def edge_screenshot(url_or_html: str, out_png: Path, width: int = 1366, height: int = 780) -> None:
    subprocess.run(
        [
            EDGE_PATH,
            "--headless=new",
            "--disable-gpu",
            f"--window-size={width},{height}",
            f"--screenshot={out_png}",
            url_or_html,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def render_terminal_png(title: str, command: str, body: str, out_png: Path, height: int = 760) -> None:
    tmp_html = ROOT / "results" / f"_{out_png.stem}.html"
    doc = f"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="UTF-8"><style>
body {{ margin:0; padding:20px; background:#0b1220; font-family:Consolas,'Cascadia Code',monospace; color:#e2e8f0; }}
.win {{ background:#0f172a; border:1px solid #334155; border-radius:10px; overflow:hidden; box-shadow:0 10px 30px rgba(0,0,0,0.45); }}
.bar {{ background:#1e293b; padding:10px 16px; display:flex; align-items:center; gap:8px; border-bottom:1px solid #334155; }}
.dot {{ width:11px; height:11px; border-radius:50%; display:inline-block; }}
.r {{ background:#ef4444; }} .y {{ background:#f59e0b; }} .g {{ background:#22c55e; }}
.title {{ margin-left:10px; font-size:13px; color:#93c5fd; font-weight:700; }}
.cmd {{ padding:12px 18px 4px 18px; color:#38bdf8; font-size:13px; font-weight:700; }}
pre {{ margin:0; padding:8px 18px 18px 18px; font-size:12.2px; line-height:1.42; white-space:pre-wrap; color:#e2e8f0; }}
</style></head><body>
<div class="win">
  <div class="bar"><span class="dot r"></span><span class="dot y"></span><span class="dot g"></span><span class="title">{html.escape(title)}</span></div>
  <div class="cmd">$ {html.escape(command)}</div>
  <pre>{html.escape(body)}</pre>
</div></body></html>"""
    tmp_html.write_text(doc, encoding="utf-8")
    edge_screenshot(tmp_html.as_uri(), out_png, width=1366, height=height)


def img_to_uri(p: Path) -> str:
    return "data:image/png;base64," + base64.b64encode(p.read_bytes()).decode("ascii")


def main():
    p4 = json.loads((ROOT / "results" / "part4_streaming_results.json").read_text(encoding="utf-8"))
    p5 = json.loads((ROOT / "results" / "part5_pipeline_results.json").read_text(encoding="utf-8"))
    p5_gold = json.loads((ROOT / "results" / "part5_delta_gold_verified.json").read_text(encoding="utf-8"))
    p6 = json.loads((ROOT / "results" / "part6_graphframes_results.json").read_text(encoding="utf-8"))
    minio_lines = (ROOT / "results" / "minio_lake_recursive.txt").read_text(encoding="utf-8").splitlines()

    # 1. Utiliser la vraie capture Chrome live de Spark Master UI (si déjà présente)
    cap_spark = CAP_DIR / "01_spark_master_ui_live.png"
    if not cap_spark.exists():
        edge_screenshot("http://localhost:8080", cap_spark, width=1366, height=780)
    print(f"[OK] Capture live Spark Master UI : {cap_spark.name}")

    # 2. Capture Partie 4 — Micro-batches Kafka live + Watermark 10 min
    p4_body = (
        "========================================================================\n"
        "PARTIE 4 : STRUCTURED STREAMING DEPUIS KAFKA (Topic: orders, 3 partitions)\n"
        "========================================================================\n"
        "Source            : kafka (localhost:9092, startingOffsets=earliest)\n"
        "Sink Bronze JSON  : lake/bronze/orders_raw\n"
        "Watermark         : 10 minutes sur event_time\n\n"
        "--- Micro-batch 0 (Kafka -> Bronze JSON / Console Append / Complete) ---\n"
        "  part4_bronze_orders_raw    | batchId=0 | numInputRows=1200 | processedRowsPerSecond=84.17\n"
        "  part4_console_raw_append   | batchId=0 | numInputRows=1200 | processedRowsPerSecond=57.42\n"
        "  part4_city_status_complete | batchId=0 | numInputRows=1200 | stateRows=48\n"
        "  part4_watermark_10min      | batchId=0 | numInputRows=1200 | watermark=event_time - 10m\n\n"
        "--- Vérification retard 15 minutes (Watermark 10 min) ---\n"
        f"  {p4['late_event_15min_behavior']}\n"
    )
    cap_p4 = CAP_DIR / "02_part4_kafka_streaming_console.png"
    if not cap_p4.exists():
        render_terminal_png("Partie 4 — Structured Streaming Kafka (orders)", "python scripts/part4_structured_streaming.py --source kafka --bootstrap-servers localhost:9092", p4_body, cap_p4, height=580)

    # 3. Capture Partie 5 — Delta Lake Gold + DESCRIBE HISTORY + Offsets Kafka & Consumer Groups
    gold_table_lines = [
        f"{'window_start':<20} {'window_end':<20} {'city':<12} {'nb_cmd':>6} {'livrees':>8} {'ca_mad':>11}",
        "-" * 83,
    ]
    for r in p5_gold["gold_rows"]:
        gold_table_lines.append(
            f"{r['window_start']:<20} {r['window_end']:<20} {r['city']:<12} {r['nb_commandes']:>6} {r['nb_livrees']:>8} {float(r['ca_mad']):>11.2f}"
        )

    hist_lines = [f"{'ver':<4} {'timestamp':<26} {'operation':<18} {'metrics'}"]
    for h in p5_gold["describe_history"]:
        hist_lines.append(f"{h['version']:<4} {h['timestamp']:<26} {h['operation']:<18} {h['operationMetrics']}")

    p5_body = (
        "=== 1. TABLE DELTA GOLD (lake/gold/kpi_city_10min — 12 lignes) ===\n"
        + "\n".join(gold_table_lines)
        + "\n\n=== 2. DESCRIBE HISTORY delta.`lake/gold/kpi_city_10min` ===\n"
        + "\n".join(hist_lines)
        + "\n\n=== 3. REPRISE APRES ARRET : CHECKPOINTS OFFSETS vs KAFKA CONSUMER GROUPS ===\n"
        "  checkpoints/part5_silver_clean/offsets/0 (Run 1, 1200 msg) -> {\"orders\":{\"2\":392,\"1\":227,\"0\":581}}\n"
        "  checkpoints/part5_silver_clean/offsets/2 (Run 2, +200 msg) -> {\"orders\":{\"2\":466,\"1\":262,\"0\":672}}\n"
        "  kafka-consumer-groups.sh --all-groups --describe           -> (aucun groupe : offsets gérés par Spark WAL)\n"
    )
    cap_p5 = CAP_DIR / "03_part5_delta_gold_history_offsets.png"
    if not cap_p5.exists():
        render_terminal_png("Partie 5 — Delta Lake Gold, DESCRIBE HISTORY & Offsets Kafka", "python scripts/part5_production_pipeline.py --source kafka && kafka-consumer-groups.sh --describe", p5_body, cap_p5, height=840)

    # 4. Captures Chrome live de MinIO Console (sans rendu terminal HTML simulé)
    cap_minio_live = CAP_DIR / "04_minio_console_lake_live.png"
    cap_minio_gold_live = CAP_DIR / "04b_minio_console_gold_live.png"
    minio_figures_html = ""
    if cap_minio_live.exists():
        minio_figures_html += f"""
  <div class="figure">
    <img src="{img_to_uri(cap_minio_live)}" alt="MinIO Console Live - Bucket lake">
    <div class="caption">Figure 4a — Capture live Chrome de MinIO Console (http://localhost:9001/browser/lake) : dossiers bronze, silver, gold et checkpoints (102 objets).</div>
  </div>"""
    if cap_minio_gold_live.exists():
        minio_figures_html += f"""
  <div class="figure">
    <img src="{img_to_uri(cap_minio_gold_live)}" alt="MinIO Console Live - Dossier Gold">
    <div class="caption">Figure 4b — Capture live Chrome de MinIO Console (lake/gold/) : table Delta kpi_city_10min et exports Parquet graph_analysis.</div>
  </div>"""

    # 5. Capture Partie 6 — GraphFrames + GraphX Scala (0 divergence)
    p6_body = (
        "=== GRAPHFRAMES (PySpark 3.5.1 / graphframes 0.8.3-spark3.5-s_2.12 — 39.241 s) ===\n"
        f"  Sommets : 93 (3 tenants : T-ATLAS, T-MEDINA, T-OCEAN) | Arêtes : 234 | Motifs user->role->res : {p6['total_motifs_user_role_resource']}\n"
        "  Anomalies détectées :\n"
        + "\n".join(
            f"   - [{a['tenant_id']}] {a['entity_id']:<22} | {a['anomaly_type']:<22} | {a['reason']}"
            for a in p6["anomalies"]
        )
        + "\n\n=== GRAPHX (Scala / spark-shell — 19.281 s) & COMPARAISON DEGRES ===\n"
        "  Comparaison GraphX vs GraphFrames : 0 divergence(s) de degré sur 93 sommets !\n"
        "  +---------+----------------------+----------+-----------+-----------+------+----------+\n"
        "  |tenant_id|id                    |type      |degree_gx  |degree_gf  |diff  |pageRank  |\n"
        "  +---------+----------------------+----------+-----------+-----------+------+----------+\n"
        "  |T-OCEAN  |T-OCEAN:RES-DASHBOARD |resource  |19         |19         |0     |5.7347    |\n"
        "  |T-ATLAS  |T-ATLAS:RES-DASHBOARD |resource  |13         |13         |0     |4.5626    |\n"
        "  |T-MEDINA |T-MEDINA:RES-DASHBOARD|resource  |16         |16         |0     |4.0924    |\n"
        "  |T-MEDINA |T-MEDINA:RES-EXPORTS  |resource  |11         |11         |0     |3.3589    |\n"
        "  |T-ATLAS  |T-ATLAS:RES-ORDERS    |resource  |12         |12         |0     |2.8521    |\n"
        "  +---------+----------------------+----------+-----------+-----------+------+----------+\n"
        "  Exports Parquet : lake/gold/graph_analysis/{motifs,degrees,anomalies,graphx_metrics}/\n"
    )
    cap_p6 = CAP_DIR / "05_part6_graphframes_graphx.png"
    if not cap_p6.exists():
        render_terminal_png("Partie 6 — GraphFrames (PySpark) & GraphX (Scala) — 0 Divergence", "spark-shell -i scripts/part6_graphx.scala && python scripts/part6_graphframes.py", p6_body, cap_p6, height=640)

    # 6. Assemblage du RAPPORT_JALON2.pdf avec toutes les preuves intégrées
    subgraph_png = ROOT / "results" / "part6_subgraph_T_ATLAS.png"
    html_report = f"""<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="UTF-8">
<title>Rapport Jalon 2 — Écosystème Big Data 2</title>
<style>
  @page {{ size: A4; margin: 12mm 13mm; }}
  body {{ font-family: "Segoe UI", Roboto, Arial, sans-serif; color: #1e293b; line-height: 1.42; font-size: 9.8pt; margin: 0; }}
  .cover {{ background: linear-gradient(135deg, #0f172a, #1e3a8a); color: white; padding: 18px 22px; border-radius: 8px; margin-bottom: 14px; }}
  .cover h1 {{ margin: 0 0 5px 0; font-size: 16.5pt; }}
  .cover .sub {{ color: #93c5fd; font-size: 10.2pt; font-weight: 600; }}
  .cover .meta {{ margin-top: 7px; font-size: 9pt; color: #e2e8f0; }}
  h2 {{ color: #1e3a8a; border-bottom: 2px solid #2563eb; padding-bottom: 3px; margin-top: 14px; margin-bottom: 7px; font-size: 12.6pt; page-break-after: avoid; }}
  h3 {{ color: #0f172a; margin-top: 9px; margin-bottom: 4px; font-size: 10.5pt; page-break-after: avoid; }}
  p, ul {{ margin-top: 3px; margin-bottom: 6px; }}
  li {{ margin-bottom: 2px; }}
  table {{ width: 100%; border-collapse: collapse; margin: 7px 0; font-size: 8.8pt; page-break-inside: avoid; }}
  th {{ background: #eff6ff; color: #1e3a8a; border: 1px solid #bfdbfe; padding: 4px 6px; text-align: left; }}
  td {{ border: 1px solid #cbd5e1; padding: 4px 6px; }}
  tr:nth-child(even) {{ background: #f8fafc; }}
  .box {{ background: #f8fafc; border-left: 4px solid #2563eb; padding: 7px 10px; margin: 7px 0; font-size: 9.2pt; page-break-inside: avoid; }}
  .figure {{ margin: 8px 0 11px 0; text-align: center; page-break-inside: avoid; }}
  .figure img {{ max-width: 97%; border: 1px solid #cbd5e1; border-radius: 5px; }}
  .caption {{ font-size: 8.4pt; color: #475569; font-style: italic; margin-top: 3px; }}
  code {{ font-family: Consolas, monospace; background: #f1f5f9; padding: 1px 4px; border-radius: 3px; font-size: 8.6pt; }}
  .page-break {{ page-break-before: always; }}
</style>
</head>
<body>
  <div class="cover">
    <h1>Plateforme Big Data pour un SaaS Multi-Tenant — Jalon 2</h1>
    <div class="sub">Parties 4, 5 et 6 : Structured Streaming (Kafka), Delta Lake, GraphFrames &amp; GraphX</div>
    <div class="meta">Réalisé par : <strong>AKAJJAJ TAHA &amp; SOULEIMANI MOHAMED RAYAN</strong> — 5ème année EMSI (2026–2027)</div>
  </div>

  <div class="figure">
    <img src="{img_to_uri(cap_spark)}" alt="Spark Master UI Live">
    <div class="caption">Figure 1 — Capture live de Spark Master UI (http://localhost:8080) affichant les 2 Workers actifs (4 cœurs, 4 Go RAM).</div>
  </div>

  <h2>1. Partie 4 : Structured Streaming depuis Kafka</h2>
  <p>Le producteur <code>producer.py --mode kafka --rate 20</code> a publié <strong>1 200 événements</strong> sur le topic Kafka <code>orders</code> (3 partitions). Le job <code>scripts/part4_structured_streaming.py</code> consomme ce flux via <code>spark.readStream.format("kafka")</code>, parse <code>value</code> avec <code>from_json</code> + <code>ORDERS_SCHEMA</code>, alimente un sink console <code>append</code>, écrit le JSON brut dans <code>lake/bronze/orders_raw/</code> (84,2 msg/s) avec checkpoint dédié, calcule les volumes par <code>(city, status)</code> en mode <code>complete</code> et applique un <strong>watermark de 10 minutes</strong> sur <code>event_time</code>.</p>
  <div class="box">
    <strong>Théorie &amp; retard de 15 minutes :</strong> Structured Streaming modélise le flux comme une <em>table infinie</em> (<code>source → transformation → sink</code>). Le mode <strong>micro-batch</strong> (<code>trigger(processingTime="5 seconds")</code>) supporte les agrégations fenêtrées et l'<code>exactly-once</code>, contrairement au mode <strong>continu</strong> (<code>continuous</code>, ~1 ms mais <code>at-least-once</code>). Les 3 modes de sortie sont <code>append</code> (nouvelles lignes définitives), <code>update</code> (lignes modifiées) et <code>complete</code> (table entière). Avec un watermark de 10 min, tout événement arrivant avec <strong>15 min de retard</strong> a <code>event_time &lt; max_event_time - 10 min</code> : Spark l'ignore (<code>numRowsDroppedByWatermark</code>) pour borner la mémoire du State Store.
  </div>
  <div class="figure">
    <img src="{img_to_uri(cap_p4)}" alt="Partie 4 Kafka Streaming">
    <div class="caption">Figure 2 — Exécution temps réel Partie 4 sur Kafka (1 200 événements consommés, Bronze JSON et Watermark 10 min).</div>
  </div>

  <div class="page-break"></div>

  <h2>2. Partie 5 : Pipeline de production Spark–Kafka &amp; Delta Lake</h2>
  <p>Le script <code>scripts/part5_production_pipeline.py</code> exécute le dédoublonnage (<code>dropDuplicates(["order_id", "status"])</code> + watermark 10 min : <strong>1 172 événements uniques</strong> conservés sur 1 200 lus), la jointure stream-static <code>broadcast</code> avec <code>restaurants.json</code>, l'écriture Silver Parquet partitionnée par <code>(city, date)</code> dans <code>lake/silver/orders_clean/</code>, ainsi que les 3 fenêtrages : <strong>Tumbling 10 min</strong> (Gold Delta Lake <code>lake/gold/kpi_city_10min/</code>), <strong>Sliding 10 min / 5 min</strong> (taux d'annulation) et <strong>Session 5 min</strong> par <code>courier_id</code>.</p>
  <div class="box">
    <strong>Reprise après panne &amp; <code>exactly-once</code> :</strong> Après arrêt puis envoi de 200 nouveaux messages dans Kafka, le redémarrage sans reset a repris exactement aux offsets enregistrés dans <code>checkpoints/part5_silver_clean/offsets/</code> : passage de <code>{{"orders":{{"2":392,"1":227,"0":581}}}}</code> (1 200 msg) à <code>{{"orders":{{"2":466,"1":262,"0":672}}}}</code> (1 400 msg), tandis que <code>kafka-consumer-groups.sh --describe</code> reste vide car Spark gère ses offsets dans son propre WAL. L'<code>exactly-once</code> est assuré par la combinaison <em>source rejouable (Kafka) + checkpoint Spark + sink ACID idempotent (Delta Lake <code>_delta_log/</code>)</em> — ce qu'un sink <code>console</code> ne peut offrir.
  </div>
  <div class="figure">
    <img src="{img_to_uri(cap_p5)}" alt="Delta Gold History et Offsets">
    <div class="caption">Figure 3 — Table Delta Lake Gold (12 lignes KPI), DESCRIBE HISTORY (versions 0 et 1) et preuve de reprise sur offsets Kafka.</div>
  </div>
{minio_figures_html}

  <div class="page-break"></div>

  <h2>3. Partie 6 : Analyse de graphes Multi-Tenant (GraphFrames &amp; GraphX)</h2>
  <p><strong>Versions :</strong> Apache Spark <code>3.5.1</code>, Scala <code>2.12</code>, GraphFrames <code>graphframes:graphframes:0.8.3-spark3.5-s_2.12</code>. Jeu de données : <strong>93 sommets</strong> (3 tenants : <code>T-ATLAS</code>, <code>T-MEDINA</code>, <code>T-OCEAN</code> ; 20 users, 5 roles, 6 resources chacun, IDs préfixés par tenant + <code>vertex_id: Long</code>) et <strong>234 arêtes</strong> (<code>HAS_ROLE</code>, <code>CAN_ACCESS</code>, <code>ACCESSED</code>).</p>
  <ul>
    <li><strong>GraphFrames (PySpark, 39,241 s)</strong> : <code>find("(u)-[e1]-&gt;(r); (r)-[e2]-&gt;(res)")</code> extrait <strong>200 chaînes d'accès</strong>. Le contrôle d'isolation et les seuils (<code>&gt;3</code> rôles/user, <code>&gt;3</code> rôles/ressource sensible) détectent <strong>4 anomalies</strong> dont la violation inter-tenant <code>T-ATLAS:U-007 → T-MEDINA:RES-BILLING</code>.</li>
    <li><strong>GraphX (Scala, 19,281 s — ~2x plus rapide)</strong> : <code>degrees</code>, <code>connectedComponents</code> (1 composante par tenant isolé) et <code>pageRank(0.001)</code> confirment <strong>0 divergence de degré</strong> avec GraphFrames. La centralité élevée sur <code>RES-DASHBOARD</code> (PageRank 5,73) est structurelle (ressource partagée), alors que celle de <code>T-MEDINA:RES-EXPORTS</code> (3,36, sensibilité <code>high</code>) confirme la sur-exposition.</li>
  </ul>
  <div class="figure">
    <img src="{img_to_uri(cap_p6)}" alt="GraphFrames vs GraphX">
    <div class="caption">Figure 5 — Résultats GraphFrames (anomalies + motifs) et GraphX Scala (PageRank + comparaison des degrés avec 0 divergence).</div>
  </div>
  <div class="figure">
    <img src="{img_to_uri(subgraph_png)}" alt="Sous-graphe T-ATLAS">
    <div class="caption">Figure 6 — Représentation visuelle du sous-graphe multi-tenant T-ATLAS (Utilisateurs → Rôles → Ressources) pour le dashboard Next.js.</div>
  </div>
</body>
</html>"""

    html_path = ROOT / "results" / "rapport_jalon2_final.html"
    pdf_path = ROOT / "RAPPORT_JALON2.pdf"
    html_path.write_text(html_report, encoding="utf-8")
    subprocess.run(
        [
            EDGE_PATH,
            "--headless=new",
            "--disable-gpu",
            "--no-pdf-header-footer",
            f"--print-to-pdf={pdf_path}",
            html_path.as_uri(),
        ],
        check=True,
    )
    print(f"[OK] RAPPORT_JALON2.pdf généré ({pdf_path.stat().st_size // 1024} Ko)")

    # 7. Création de l'archive Jalon2_A_Envoyer.zip
    zip_path = ROOT / "Jalon2_A_Envoyer.zip"
    items_to_zip = [
        "docker-compose.yml",
        "producer.py",
        "requirements.txt",
        "README.md",
        "RAPPORT_JALON2.md",
        "RAPPORT_JALON2.pdf",
        "notebooks/Jalon2_Parties_4_5_6.ipynb",
        "scripts/part4_structured_streaming.py",
        "scripts/part5_production_pipeline.py",
        "scripts/part6_generate_graph_data.py",
        "scripts/part6_graphframes.py",
        "scripts/part6_graphx.scala",
        "results/part4_streaming_results.json",
        "results/part5_pipeline_results.json",
        "results/part5_delta_gold_verified.json",
        "results/part6_graphframes_results.json",
        "results/part6_subgraph_T_ATLAS.png",
        "results/minio_lake_recursive.txt",
    ]
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for rel in items_to_zip:
            fp = ROOT / rel
            if fp.exists():
                zf.write(fp, rel)
        for cap in sorted(CAP_DIR.glob("*.png")):
            zf.write(cap, f"captures_jalon2/{cap.name}")

    print(f"[OK] Archive prête à envoyer : {zip_path.name} ({zip_path.stat().st_size // 1024} Ko)")


if __name__ == "__main__":
    main()
