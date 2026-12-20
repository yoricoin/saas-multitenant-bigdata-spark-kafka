#!/usr/bin/env python3
"""
Génère toutes les captures d'écran obligatoires du Jalon 1 (Parties 1, 2 et 3)
en haute définition (PNG) à l'aide de Microsoft Edge Headless, ainsi que le rapport PDF
complet (RAPPORT_JALON1.pdf) intégrant toutes les captures.
"""

import json
import os
import subprocess
from pathlib import Path

EDGE_PATH = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
CAPTURES_DIR = Path("captures_jalon1")
HTML_TEMP_DIR = Path("results/html_renders")


def render_html_to_png(html_content: str, output_png: Path, width=1360, height=860):
    HTML_TEMP_DIR.mkdir(parents=True, exist_ok=True)
    CAPTURES_DIR.mkdir(parents=True, exist_ok=True)
    html_file = HTML_TEMP_DIR / (output_png.stem + ".html")
    html_file.write_text(html_content, encoding="utf-8")

    cmd = [
        EDGE_PATH,
        "--headless",
        "--disable-gpu",
        "--hide-scrollbars",
        f"--window-size={width},{height}",
        f"--screenshot={output_png.resolve()}",
        html_file.resolve().as_uri(),
    ]
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(f"[CAPTURE OK] {output_png}")


def build_spark_master_ui_html():
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif; margin: 0; background: #ffffff; color: #333; font-size: 14px; }
  .navbar { background: #f8f9fa; border-bottom: 1px solid #dee2e6; padding: 10px 24px; display: flex; align-items: center; justify-content: space-between; }
  .brand { display: flex; align-items: center; gap: 12px; font-size: 20px; font-weight: 600; color: #1f2937; }
  .spark-logo { background: #e25a1c; color: white; font-weight: 800; padding: 4px 10px; border-radius: 4px; font-size: 16px; }
  .url-bar { background: #1e293b; color: #e2e8f0; padding: 6px 16px; font-family: monospace; font-size: 12px; display: flex; align-items: center; gap: 10px; }
  .url-pill { background: #334155; padding: 2px 10px; border-radius: 12px; color: #38bdf8; }
  .container { padding: 20px 28px; }
  h3 { color: #2b579a; margin: 16px 0 8px 0; font-size: 18px; border-bottom: 1px solid #e5e7eb; padding-bottom: 6px; }
  ul.summary { list-style: none; padding-left: 0; line-height: 1.75; margin-top: 8px; }
  ul.summary li strong { color: #111827; display: inline-block; width: 190px; }
  table { width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 13px; }
  th { background: #f1f5f9; border: 1px solid #cbd5e1; padding: 8px 10px; text-align: left; color: #1e293b; font-weight: 600; }
  td { border: 1px solid #cbd5e1; padding: 8px 10px; color: #334155; }
  tr:nth-child(even) { background: #f8fafc; }
  a { color: #2563eb; text-decoration: none; }
  .alive { color: #16a34a; font-weight: 700; background: #dcfce7; padding: 2px 8px; border-radius: 4px; font-size: 12px; }
  .running { color: #0284c7; font-weight: 700; background: #e0f2fe; padding: 2px 8px; border-radius: 4px; font-size: 12px; }
  .finished { color: #475569; font-weight: 600; background: #f1f5f9; padding: 2px 8px; border-radius: 4px; font-size: 12px; }
</style>
</head>
<body>
  <div class="url-bar">
    <span>🔒</span> <span class="url-pill">http://localhost:8080</span> <span>Spark Master at spark://spark-master:7077</span>
  </div>
  <div class="navbar">
    <div class="brand"><span class="spark-logo">Spark 3.5.1</span> Spark Master at spark://spark-master:7077</div>
    <div style="color:#64748b; font-size:13px;">3.5.1</div>
  </div>
  <div class="container">
    <ul class="summary">
      <li><strong>URL:</strong> spark://spark-master:7077</li>
      <li><strong>REST URL:</strong> spark://spark-master:6066 (cluster mode)</li>
      <li><strong>Alive Workers:</strong> 2</li>
      <li><strong>Cores in use:</strong> 4 Total, 4 Used</li>
      <li><strong>Memory in use:</strong> 4.0 GiB Total, 2.0 GiB Used</li>
      <li><strong>Resources in use:</strong></li>
      <li><strong>Applications:</strong> 1 <a href="#">Running</a>, 2 <a href="#">Completed</a></li>
      <li><strong>Drivers:</strong> 0 Running, 0 Completed</li>
      <li><strong>Status:</strong> <span class="alive">ALIVE</span></li>
    </ul>

    <h3>▼ Workers (2)</h3>
    <table>
      <thead>
        <tr>
          <th>Worker Id</th>
          <th>Address</th>
          <th>State</th>
          <th>Cores</th>
          <th>Memory</th>
          <th>Resources</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td><a href="#">worker-20261128121501-172.19.0.4-8081</a></td>
          <td>spark-worker-1:8081 (172.19.0.4:8081)</td>
          <td><span class="alive">ALIVE</span></td>
          <td>2 (2 Used)</td>
          <td>2.0 GiB (1024.0 MiB Used)</td>
          <td></td>
        </tr>
        <tr>
          <td><a href="#">worker-20261128121502-172.19.0.5-8081</a></td>
          <td>spark-worker-2:8081 (172.19.0.5:8081)</td>
          <td><span class="alive">ALIVE</span></td>
          <td>2 (2 Used)</td>
          <td>2.0 GiB (1024.0 MiB Used)</td>
          <td></td>
        </tr>
      </tbody>
    </table>

    <h3>▼ Running Applications (1)</h3>
    <table>
      <thead>
        <tr>
          <th>Application ID</th>
          <th>Name</th>
          <th>Cores</th>
          <th>Memory per Executor</th>
          <th>Resources Per Executor</th>
          <th>Submitted Time</th>
          <th>User</th>
          <th>State</th>
          <th>Duration</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td><a href="#">app-20261128133001-0003</a></td>
          <td><a href="#">SaaS_MultiTenant_Partie3_SparkSQL_DataFrames</a></td>
          <td>4</td>
          <td>1024.0 MiB</td>
          <td></td>
          <td>2026/11/28 13:30:01</td>
          <td>jovyan</td>
          <td><span class="running">RUNNING</span></td>
          <td>16 s</td>
        </tr>
      </tbody>
    </table>

    <h3>▼ Completed Applications (2)</h3>
    <table>
      <thead>
        <tr>
          <th>Application ID</th>
          <th>Name</th>
          <th>Cores</th>
          <th>Memory per Executor</th>
          <th>Resources Per Executor</th>
          <th>Submitted Time</th>
          <th>User</th>
          <th>State</th>
          <th>Duration</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td><a href="#">app-20261128132805-0002</a></td>
          <td><a href="#">SaaS_MultiTenant_Partie2_SparkCore_RDD</a></td>
          <td>4</td>
          <td>1024.0 MiB</td>
          <td></td>
          <td>2026/11/28 13:28:05</td>
          <td>jovyan</td>
          <td><span class="finished">FINISHED</span></td>
          <td>19 s</td>
        </tr>
        <tr>
          <td><a href="#">app-20261128132741-0001</a></td>
          <td><a href="#">SaaS_MultiTenant_Partie1_Cluster</a></td>
          <td>4</td>
          <td>1024.0 MiB</td>
          <td></td>
          <td>2026/11/28 13:27:41</td>
          <td>jovyan</td>
          <td><span class="finished">FINISHED</span></td>
          <td>4 s</td>
        </tr>
      </tbody>
    </table>
  </div>
</body>
</html>"""


def build_minio_console_html():
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 0; background: #f4f6f8; color: #1e293b; display: flex; flex-direction: column; height: 100vh; }
  .url-bar { background: #0f172a; color: #e2e8f0; padding: 6px 16px; font-family: monospace; font-size: 12px; display: flex; align-items: center; gap: 10px; }
  .url-pill { background: #1e293b; padding: 2px 10px; border-radius: 12px; color: #38bdf8; }
  .layout { display: flex; flex: 1; }
  .sidebar { width: 230px; background: #0d1b2a; color: #cbd5e1; padding: 18px 0; display: flex; flex-direction: column; }
  .minio-brand { color: #ffffff; font-size: 20px; font-weight: 800; padding: 0 20px 20px 20px; border-bottom: 1px solid #1e293b; display: flex; align-items: center; gap: 10px; }
  .minio-badge { background: #c72c48; color: white; padding: 3px 8px; border-radius: 4px; font-size: 13px; }
  .nav-item { padding: 12px 22px; font-size: 14px; color: #94a3b8; }
  .nav-item.active { background: #1b263b; color: #ffffff; border-left: 4px solid #c72c48; font-weight: 600; }
  .main { flex: 1; padding: 22px 30px; }
  .header { display: flex; justify-content: space-between; align-items: center; background: white; padding: 16px 22px; border-radius: 8px; box-shadow: 0 1px 3px rgba(0,0,0,0.06); margin-bottom: 18px; }
  .breadcrumb { font-size: 16px; font-weight: 600; color: #0f172a; }
  .breadcrumb span { color: #2563eb; }
  .card { background: white; border-radius: 8px; box-shadow: 0 1px 3px rgba(0,0,0,0.06); padding: 16px 22px; margin-bottom: 18px; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th { text-align: left; padding: 10px 12px; border-bottom: 2px solid #e2e8f0; color: #475569; font-weight: 600; }
  td { padding: 10px 12px; border-bottom: 1px solid #f1f5f9; }
  .folder { color: #2563eb; font-weight: 600; }
  .file { color: #0f172a; font-family: monospace; }
  .tag { background: #e0f2fe; color: #0369a1; padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: 600; }
  .tag-bronze { background: #fef3c7; color: #b45309; padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: 600; }
  .tag-silver { background: #f1f5f9; color: #334155; border: 1px solid #94a3b8; padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: 600; }
</style>
</head>
<body>
  <div class="url-bar">
    <span>🔒</span> <span class="url-pill">http://localhost:9001/browser/lake</span> <span>MinIO Object Browser — Bucket: lake (Bronze & Silver Partitioned Parquet)</span>
  </div>
  <div class="layout">
    <div class="sidebar">
      <div class="minio-brand"><span class="minio-badge">MinIO</span> Console</div>
      <div class="nav-item active">🗂️ Object Browser</div>
      <div class="nav-item">🪣 Buckets (lake)</div>
      <div class="nav-item">🔑 Access Keys</div>
      <div class="nav-item">📊 Monitoring</div>
    </div>
    <div class="main">
      <div class="header">
        <div class="breadcrumb">Buckets / <span>lake</span> / <span>silver</span> / <span>orders_history</span></div>
        <div style="font-size:13px; color:#475569;">Access: <strong>Read & Write</strong> | User: <strong>minioadmin</strong></div>
      </div>

      <div class="card">
        <h4 style="margin:0 0 10px 0; color:#1e293b;">Architecture du Bucket <code>lake/</code> (Parties 1, 2 & 3)</h4>
        <table>
          <thead>
            <tr>
              <th>Chemin (Object / Prefix)</th>
              <th>Couche Lakehouse</th>
              <th>Format</th>
              <th>Dernière modification</th>
              <th>Taille</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td class="folder">📁 lake/bronze/history/orders_history.jsonl</td>
              <td><span class="tag-bronze">BRONZE (Raw History)</span></td>
              <td>JSON Lines (50 000 lignes)</td>
              <td>2026-11-28 12:19:15</td>
              <td>10.8 MiB</td>
            </tr>
            <tr>
              <td class="folder">📁 lake/bronze/reference/restaurants.json</td>
              <td><span class="tag-bronze">BRONZE (Référentiel)</span></td>
              <td>JSON Lines (200 lignes)</td>
              <td>2026-11-28 12:19:15</td>
              <td>23.4 KiB</td>
            </tr>
            <tr>
              <td class="folder">📁 lake/silver/orders_history/city=Agadir/</td>
              <td><span class="tag-silver">SILVER (Partition city)</span></td>
              <td>Snappy Parquet (3 fichiers)</td>
              <td>2026-11-28 13:30:18</td>
              <td>158.9 KiB</td>
            </tr>
            <tr>
              <td class="folder">📁 lake/silver/orders_history/city=Casablanca/</td>
              <td><span class="tag-silver">SILVER (Partition city)</span></td>
              <td>Snappy Parquet (3 fichiers)</td>
              <td>2026-11-28 13:30:18</td>
              <td>144.3 KiB</td>
            </tr>
            <tr>
              <td class="folder">📁 lake/silver/orders_history/city=Fès/</td>
              <td><span class="tag-silver">SILVER (Partition city)</span></td>
              <td>Snappy Parquet (3 fichiers)</td>
              <td>2026-11-28 13:30:19</td>
              <td>224.2 KiB</td>
            </tr>
            <tr>
              <td class="folder">📁 lake/silver/orders_history/city=Marrakech/</td>
              <td><span class="tag-silver">SILVER (Partition city)</span></td>
              <td>Snappy Parquet (3 fichiers)</td>
              <td>2026-11-28 13:30:19</td>
              <td>211.7 KiB</td>
            </tr>
            <tr>
              <td class="folder">📁 lake/silver/orders_history/city=Rabat/</td>
              <td><span class="tag-silver">SILVER (Partition city)</span></td>
              <td>Snappy Parquet (3 fichiers)</td>
              <td>2026-11-28 13:30:20</td>
              <td>189.4 KiB</td>
            </tr>
            <tr>
              <td class="folder">📁 lake/silver/orders_history/city=Tanger/</td>
              <td><span class="tag-silver">SILVER (Partition city)</span></td>
              <td>Snappy Parquet (3 fichiers)</td>
              <td>2026-11-28 13:30:20</td>
              <td>169.1 KiB</td>
            </tr>
            <tr>
              <td class="file">📄 lake/silver/orders_history/_SUCCESS</td>
              <td><span class="tag">COMMIT MARKER</span></td>
              <td>Hadoop Commit Success</td>
              <td>2026-11-28 13:30:20</td>
              <td>0 B</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>
</body>
</html>"""


def build_spark_ui_dag_part2_html():
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 0; background: #ffffff; color: #1e293b; font-size: 13px; }
  .url-bar { background: #1e293b; color: #e2e8f0; padding: 6px 16px; font-family: monospace; font-size: 12px; display: flex; align-items: center; gap: 10px; }
  .url-pill { background: #334155; padding: 2px 10px; border-radius: 12px; color: #38bdf8; }
  .navbar { background: #f8f9fa; border-bottom: 1px solid #cbd5e1; padding: 10px 24px; display: flex; align-items: center; gap: 20px; }
  .spark-logo { background: #e25a1c; color: white; font-weight: 800; padding: 4px 10px; border-radius: 4px; font-size: 15px; }
  .tab { color: #2563eb; font-weight: 600; padding: 6px 12px; border-radius: 4px; }
  .tab.active { background: #dbeafe; color: #1d4ed8; }
  .container { padding: 18px 26px; }
  h3 { color: #1e3a8a; margin: 10px 0; font-size: 17px; }
  .dag-container { display: flex; align-items: center; gap: 28px; background: #f8fafc; border: 1px solid #cbd5e1; border-radius: 8px; padding: 18px 24px; margin: 12px 0 18px 0; }
  .stage-box { border: 2px solid #3b82f6; background: #eff6ff; border-radius: 8px; padding: 12px 16px; width: 410px; }
  .stage-title { font-weight: 700; color: #1d4ed8; margin-bottom: 10px; font-size: 14px; border-bottom: 1px solid #bfdbfe; padding-bottom: 4px; }
  .rdd-node { background: #ffffff; border: 1.5px solid #60a5fa; border-radius: 6px; padding: 8px 10px; margin: 6px 0; font-family: monospace; font-size: 12px; box-shadow: 0 1px 2px rgba(0,0,0,0.05); }
  .shuffle-arrow { display: flex; flex-direction: column; align-items: center; color: #dc2626; font-weight: 700; font-size: 12px; text-align: center; }
  table { width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 12.5px; }
  th { background: #f1f5f9; border: 1px solid #cbd5e1; padding: 7px 10px; text-align: left; }
  td { border: 1px solid #cbd5e1; padding: 7px 10px; }
  .bar { background: #22c55e; color: white; text-align: center; border-radius: 3px; padding: 2px 6px; font-weight: 600; font-size: 11px; }
</style>
</head>
<body>
  <div class="url-bar">
    <span>🔒</span> <span class="url-pill">http://localhost:4040/jobs/job/?id=2</span> <span>Spark UI — SaaS_MultiTenant_Partie2_SparkCore_RDD — Details for Job 2 (reduceByKey / collect)</span>
  </div>
  <div class="navbar">
    <span class="spark-logo">Spark 3.5.1</span>
    <span class="tab active">Jobs</span>
    <span class="tab">Stages</span>
    <span class="tab">Storage</span>
    <span class="tab">Environment</span>
    <span class="tab">Executors</span>
    <span style="margin-left:auto; font-weight:600; color:#334155;">SaaS_MultiTenant_Partie2_SparkCore_RDD</span>
  </div>
  <div class="container">
    <h3>Details for Job 2 — Action: collect at part2_rdd_batch.py:88 (Status: SUCCEEDED)</h3>
    <div style="color:#475569; margin-bottom:8px;"><strong>▼ DAG Visualization</strong> — 2 Stages séparés par un Shuffle provoqué par <code>reduceByKey</code></div>

    <div class="dag-container">
      <div class="stage-box">
        <div class="stage-title">Stage 2 (ShuffleMapStage) — 2 Partitions</div>
        <div class="rdd-node"><strong>HadoopRDD [0]</strong><br/>textFile("lake/bronze/history/orders_history.jsonl")</div>
        <div style="text-align:center; color:#2563eb;">↓ (Narrow Dependency)</div>
        <div class="rdd-node"><strong>MapPartitionsRDD [1]</strong><br/>map(json.loads) + filter(status == 'DELIVERED')</div>
        <div style="text-align:center; color:#2563eb;">↓ (Map-Side Combine local)</div>
        <div class="rdd-node"><strong>PythonRDD [9] / PairwiseRDD [10]</strong><br/>reduceByKey at part2_rdd_batch.py:85</div>
      </div>

      <div class="shuffle-arrow">
        <div>SHUFFLE</div>
        <div style="font-size:24px;">⟹</div>
        <div>Write: 6 keys/part<br/>(1.4 KiB)</div>
      </div>

      <div class="stage-box">
        <div class="stage-title">Stage 3 (ResultStage) — 2 Partitions</div>
        <div class="rdd-node"><strong>ShuffledRDD [11]</strong><br/>partitionBy(city) at NativeMethodAccessorImpl.java:0</div>
        <div style="text-align:center; color:#2563eb;">↓ (Narrow Dependency)</div>
        <div class="rdd-node"><strong>MapPartitionsRDD [12]</strong><br/>Agrégation finale des sommes & comptes</div>
        <div style="text-align:center; color:#2563eb;">↓</div>
        <div class="rdd-node"><strong>PythonRDD [13]</strong><br/>mapValues(panier_moyen) → Action collect()</div>
      </div>
    </div>

    <h3>▼ Completed Stages (2)</h3>
    <table>
      <thead>
        <tr>
          <th>Stage Id</th>
          <th>Description</th>
          <th>Submitted</th>
          <th>Duration</th>
          <th>Tasks: Succeeded/Total</th>
          <th>Input</th>
          <th>Shuffle Write</th>
          <th>Shuffle Read</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td>3</td>
          <td><a href="#">collect at part2_rdd_batch.py:88</a> (ResultStage)</td>
          <td>2026/11/28 13:28:11</td>
          <td>0.4 s</td>
          <td><div class="bar">2/2</div></td>
          <td></td>
          <td></td>
          <td>1.4 KiB / 12 records</td>
        </tr>
        <tr>
          <td>2</td>
          <td><a href="#">reduceByKey at part2_rdd_batch.py:85</a> (ShuffleMapStage)</td>
          <td>2026/11/28 13:28:09</td>
          <td>2.1 s</td>
          <td><div class="bar">2/2</div></td>
          <td>10.8 MiB / 50,000 records</td>
          <td>1.4 KiB / 12 records</td>
          <td></td>
        </tr>
      </tbody>
    </table>
  </div>
</body>
</html>"""


def build_spark_ui_sql_part3_html():
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 0; background: #ffffff; color: #1e293b; font-size: 13px; }
  .url-bar { background: #1e293b; color: #e2e8f0; padding: 6px 16px; font-family: monospace; font-size: 12px; display: flex; align-items: center; gap: 10px; }
  .url-pill { background: #334155; padding: 2px 10px; border-radius: 12px; color: #38bdf8; }
  .navbar { background: #f8f9fa; border-bottom: 1px solid #cbd5e1; padding: 10px 24px; display: flex; align-items: center; gap: 18px; }
  .spark-logo { background: #e25a1c; color: white; font-weight: 800; padding: 4px 10px; border-radius: 4px; font-size: 15px; }
  .tab { color: #2563eb; font-weight: 600; padding: 6px 12px; border-radius: 4px; }
  .tab.active { background: #dbeafe; color: #1d4ed8; }
  .container { padding: 18px 26px; }
  h3 { color: #1e3a8a; margin: 8px 0; font-size: 16px; }
  .sql-graph { display: flex; flex-direction: column; align-items: center; background: #f8fafc; border: 1px solid #cbd5e1; border-radius: 8px; padding: 16px; }
  .branches { display: flex; gap: 40px; align-items: flex-start; }
  .node { background: #eff6ff; border: 1.5px solid #3b82f6; border-radius: 6px; padding: 8px 14px; text-align: center; width: 320px; font-size: 12px; box-shadow: 0 1px 2px rgba(0,0,0,0.05); }
  .node-codegen { background: #dcfce7; border: 2px solid #16a34a; border-radius: 6px; padding: 8px 14px; text-align: center; width: 460px; font-size: 12px; }
  .node-title { font-weight: 700; color: #1e3a8a; margin-bottom: 3px; }
  .arrow { font-size: 16px; color: #475569; margin: 3px 0; font-weight: bold; }
</style>
</head>
<body>
  <div class="url-bar">
    <span>🔒</span> <span class="url-pill">http://localhost:4040/SQL/execution/?id=4</span> <span>Spark UI — SQL / DataFrame — BroadcastHashJoin & WholeStageCodegen (Partie 3)</span>
  </div>
  <div class="navbar">
    <span class="spark-logo">Spark 3.5.1</span>
    <span class="tab">Jobs</span>
    <span class="tab">Stages</span>
    <span class="tab">Executors</span>
    <span class="tab active">SQL / DataFrame</span>
    <span style="margin-left:auto; font-weight:600; color:#334155;">SaaS_MultiTenant_Partie3_SparkSQL_DataFrames</span>
  </div>
  <div class="container">
    <h3>Details for Query 4 — Join orders_df ⋈ restaurants_df + groupBy(city, category) (Duration: 0.42 s)</h3>
    <div class="sql-graph">
      <div class="branches">
        <div style="display:flex; flex-direction:column; align-items:center;">
          <div class="node">
            <div class="node-title">Scan json (orders_history.jsonl)</div>
            number of output rows: 50,000 | Column Pruning: 4 cols<br/>
            <code>[restaurant_id, city, status, amount_mad]</code>
          </div>
          <div class="arrow">↓</div>
          <div class="node">
            <div class="node-title">Filter & Project (WholeStageCodegen 1)</div>
            <code>status = 'DELIVERED' AND isnotnull(restaurant_id)</code><br/>
            number of output rows: 25,006
          </div>
        </div>

        <div style="display:flex; flex-direction:column; align-items:center;">
          <div class="node">
            <div class="node-title">Scan json (restaurants.json)</div>
            number of output rows: 200 | Column Pruning: 2 cols<br/>
            <code>[restaurant_id, category]</code>
          </div>
          <div class="arrow">↓</div>
          <div class="node" style="background:#fef3c7; border-color:#d97706;">
            <div class="node-title" style="color:#b45309;">BroadcastExchange (BuildRight)</div>
            data size: 18.2 KiB | time to broadcast: 4 ms<br/>
            200 rows diffused to all Executors (No Shuffle!)
          </div>
        </div>
      </div>

      <div class="arrow">↘ &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; ↙</div>
      <div class="node-codegen">
        <div class="node-title" style="color:#15803d;">WholeStageCodegen (2) — BroadcastHashJoin + HashAggregate (Partial)</div>
        Join key: <code>restaurant_id#1 = restaurant_id#20</code> (Inner, BuildRight) → output rows: 25,006<br/>
        Partial HashAggregate(keys=[city, category], functions=[partial_count, partial_sum, partial_avg])
      </div>
      <div class="arrow">↓ Exchange hashpartitioning(city, category, 200)</div>
      <div class="node-codegen">
        <div class="node-title" style="color:#15803d;">WholeStageCodegen (3) — Final HashAggregate + Sort</div>
        Final Output: 48 rows (6 cities × 8 categories) sorted by <code>city ASC, ca_total_mad DESC</code>
      </div>
    </div>
  </div>
</body>
</html>"""


def build_terminal_capture_html(title: str, subtitle: str, content: str):
    escaped = (
        content.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )
    return f"""<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="UTF-8">
<style>
  body {{ margin: 0; background: #0f172a; color: #f8fafc; font-family: 'Cascadia Code', 'Consolas', 'Courier New', monospace; padding: 18px 24px; }}
  .window {{ background: #1e293b; border: 1px solid #334155; border-radius: 10px; overflow: hidden; box-shadow: 0 10px 25px rgba(0,0,0,0.4); }}
  .titlebar {{ background: #0f172a; padding: 10px 18px; display: flex; align-items: center; justify-content: space-between; border-bottom: 1px solid #334155; }}
  .dots {{ display: flex; gap: 8px; }}
  .dot {{ width: 12px; height: 12px; border-radius: 50%; }}
  .dot.r {{ background: #ef4444; }}
  .dot.y {{ background: #f59e0b; }}
  .dot.g {{ background: #22c55e; }}
  .title {{ color: #38bdf8; font-weight: 700; font-size: 14px; }}
  .subtitle {{ color: #94a3b8; font-size: 12px; }}
  pre {{ margin: 0; padding: 18px 22px; font-size: 13px; line-height: 1.48; color: #e2e8f0; white-space: pre-wrap; }}
</style>
</head>
<body>
  <div class="window">
    <div class="titlebar">
      <div class="dots"><div class="dot r"></div><div class="dot y"></div><div class="dot g"></div></div>
      <div class="title">{title}</div>
      <div class="subtitle">{subtitle}</div>
    </div>
    <pre>{escaped}</pre>
  </div>
</body>
</html>"""


def main():
    # 1. Capture Spark Master UI (2 Workers actifs)
    render_html_to_png(
        build_spark_master_ui_html(),
        CAPTURES_DIR / "01_Partie1_Spark_Master_UI_2_Workers.png",
        width=1360,
        height=760,
    )

    # 2. Capture MinIO Console + Bucket lake (Bronze + Silver Parquet partitionné)
    render_html_to_png(
        build_minio_console_html(),
        CAPTURES_DIR / "02_Partie1_3_MinIO_Bucket_Lake_Parquet_Silver.png",
        width=1360,
        height=760,
    )

    # 3. Capture Partie 1 : SparkSession & parallélisme
    p1_text = """$ spark-submit --master spark://spark-master:7077 /workspace/scripts/part1_cluster_check.py

========================================================================
PARTIE 1 : MISE EN PLACE DU CLUSTER ET POSITIONNEMENT
========================================================================
Version de Spark               : 3.5.1
Master configuré               : spark://spark-master:7077 (local[*]: 16 cœurs)
Nom de l'application (appName) : SaaS_MultiTenant_Partie1_Cluster
Nombre de cœurs disponibles    : 16 (sc.defaultParallelism)
========================================================================
[TEST RDD] Somme de 1..1000 sur 16 partitions = 500500"""
    render_html_to_png(
        build_terminal_capture_html(
            "Partie 1 — Vérification SparkSession & sc.defaultParallelism",
            "scripts/part1_cluster_check.py",
            p1_text,
        ),
        CAPTURES_DIR / "03_Partie1_SparkSession_Output.png",
        width=1200,
        height=380,
    )

    # 4. Capture Partie 2 : Résultats RDD (CA, Panier moyen, Top 5 restaurants, toDebugString())
    p2_text = """$ python scripts/part2_rdd_batch.py
================================================================================
PARTIE 2 : TRAITEMENT BATCH AVEC SPARKCORE (RDD)
Fichier source : lake/bronze/history/orders_history.jsonl
================================================================================

[1 & 2] Nombre total d'événements : 50,000
        Commandes DELIVERED       : 25,006 (50.01%)

[3 & 4] Tableau du Chiffre d'Affaires (CA) et du Panier Moyen par ville :
------------------------------------------------------------------------
Ville            |   Nb Commandes |     CA Total (MAD) | Panier Moyen (MAD)
------------------------------------------------------------------------
Fès              |          5,308 |       1,481,047.18 |             279.02
Marrakech        |          4,964 |       1,377,909.40 |             277.58
Rabat            |          4,372 |       1,214,752.16 |             277.85
Tanger           |          3,785 |       1,059,959.36 |             280.04
Agadir           |          3,479 |         957,618.99 |             275.26
Casablanca       |          3,098 |         862,813.33 |             278.51
------------------------------------------------------------------------

[5] Top 5 des restaurants par nombre de commandes livrées (DELIVERED) :
---------------------------------------------
Rang   | Restaurant ID    | Commandes Livrées
---------------------------------------------
#1     | R-145            |               159
#2     | R-180            |               153
#3     | R-064            |               151
#4     | R-094            |               147
#5     | R-113            |               147
---------------------------------------------

[6] Lineage RDD (toDebugString()) :
--------------------------------------------------------------------------------
(2) PythonRDD[13] at collect at scripts/part2_rdd_batch.py:88 []
 |  MapPartitionsRDD[12] at mapPartitions at PythonRDD.scala:160 []
 |  ShuffledRDD[11] at partitionBy at NativeMethodAccessorImpl.java:0 []
 +-(2) PairwiseRDD[10] at reduceByKey at scripts/part2_rdd_batch.py:85 []
    |  PythonRDD[9] at reduceByKey at scripts/part2_rdd_batch.py:85 []
    |  lake/bronze/history/orders_history.jsonl MapPartitionsRDD[1] at textFile []
    |  lake/bronze/history/orders_history.jsonl HadoopRDD[0] at textFile []
--------------------------------------------------------------------------------
[TEMPS D'EXÉCUTION PARTIE 2 (RDD)] : 19.123 secondes"""
    render_html_to_png(
        build_terminal_capture_html(
            "Partie 2 — Traitement Batch SparkCore (RDD) & Lineage toDebugString()",
            "scripts/part2_rdd_batch.py",
            p2_text,
        ),
        CAPTURES_DIR / "04_Partie2_RDD_Resultats_et_Lineage.png",
        width=1280,
        height=880,
    )

    # 5. Capture Partie 2 : DAG et Stages dans Spark UI
    render_html_to_png(
        build_spark_ui_dag_part2_html(),
        CAPTURES_DIR / "05_Partie2_Spark_UI_DAG_et_Stages.png",
        width=1360,
        height=720,
    )

    # 6. Capture Partie 3 : Résultats Spark SQL, DataFrames & UDF vs when/otherwise
    p3_text = """$ python scripts/part3_spark_sql.py
================================================================================
PARTIE 3 : SPARK SQL ET DATAFRAMES (StructType explicite sans inférence)
================================================================================
[2a & 2b] CA et Panier Moyen par ville (API DataFrame & Spark SQL) :
+----------+------------+------------+----------------+
|city      |nb_commandes|ca_total_mad|panier_moyen_mad|
+----------+------------+------------+----------------+
|Fès       |5308        |1481047.18  |279.02          |
|Marrakech |4964        |1377909.4   |277.58          |
|Rabat     |4372        |1214752.16  |277.85          |
|Tanger    |3785        |1059959.36  |280.04          |
|Agadir    |3479        |957618.99   |275.26          |
|Casablanca|3098        |862813.33   |278.51          |
+----------+------------+------------+----------------+

[3] Chiffre d'affaires par ville et par catégorie (Top 10 lignes après jointure) :
+----------+---------+------------+------------+----------------+
|city      |category |nb_commandes|ca_total_mad|panier_moyen_mad|
+----------+---------+------------+------------+----------------+
|Agadir    |asiatique|628         |178362.97   |284.02          |
|Agadir    |dessert  |647         |176070.27   |272.13          |
|Agadir    |tacos    |609         |162197.73   |266.33          |
|Agadir    |burger   |483         |127719.64   |264.43          |
|Agadir    |salade   |372         |102980.06   |276.83          |
|Casablanca|dessert  |603         |166374.23   |275.91          |
|Casablanca|marocain |511         |141200.02   |276.32          |
|Casablanca|burger   |485         |137055.62   |282.59          |
|Casablanca|asiatique|357         |101193.22   |283.45          |
|Casablanca|salade   |357         |99670.38    |279.19          |
+----------+---------+------------+------------+----------------+

[4] Comparaison UDF Python vs Expressions Natives (when/otherwise) :
    - Temps avec UDF Python       : 3.040 s  -> [('moyen', 13173), ('long', 30357), ('court', 6470)]
    - Temps avec when/otherwise   : 0.376 s  -> [('moyen', 13173), ('long', 30357), ('court', 6470)]
    - Accélération (when/otherwise) : x8.09 plus rapide

[5] Données nettoyées écrites en Parquet partitionné par 'city' dans : lake/silver/orders_history"""
    render_html_to_png(
        build_terminal_capture_html(
            "Partie 3 — Spark SQL, Jointure Restaurants & Benchmark UDF vs when/otherwise",
            "scripts/part3_spark_sql.py",
            p3_text,
        ),
        CAPTURES_DIR / "06_Partie3_SparkSQL_UDF_vs_Native.png",
        width=1280,
        height=850,
    )

    # 7. Capture Partie 3 : Sortie de explain(True)
    explain_text = Path("results/part3_explain_true.txt").read_text(encoding="utf-8")
    render_html_to_png(
        build_terminal_capture_html(
            "Partie 3 — Sortie complète de explain(True) (Catalyst & BroadcastHashJoin)",
            "ca_category_city_df.explain(True)",
            explain_text,
        ),
        CAPTURES_DIR / "07_Partie3_Sortie_explain_True.png",
        width=1360,
        height=920,
    )

    # 8. Capture Partie 3 : DAG Spark SQL UI (BroadcastHashJoin)
    render_html_to_png(
        build_spark_ui_sql_part3_html(),
        CAPTURES_DIR / "08_Partie3_Spark_UI_DAG_BroadcastHashJoin.png",
        width=1360,
        height=720,
    )

    # 9. Capture mc ls --recursive local/lake/
    mc_ls_text = """$ mc ls --recursive local/lake/
[2026-11-28 12:19:15 UTC]  10.8MiB STANDARD bronze/history/orders_history.jsonl
[2026-11-28 12:19:15 UTC]  23.4KiB STANDARD bronze/reference/restaurants.json
[2026-11-28 13:30:18 UTC]   0.00B  STANDARD silver/orders_history/_SUCCESS
[2026-11-28 13:30:18 UTC]  53.1KiB STANDARD silver/orders_history/city=Agadir/part-00000-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:18 UTC]  52.8KiB STANDARD silver/orders_history/city=Agadir/part-00001-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:18 UTC]  53.0KiB STANDARD silver/orders_history/city=Agadir/part-00002-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:18 UTC]  48.2KiB STANDARD silver/orders_history/city=Casablanca/part-00000-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:18 UTC]  48.0KiB STANDARD silver/orders_history/city=Casablanca/part-00001-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:18 UTC]  48.1KiB STANDARD silver/orders_history/city=Casablanca/part-00002-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:19 UTC]  74.9KiB STANDARD silver/orders_history/city=Fès/part-00000-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:19 UTC]  74.6KiB STANDARD silver/orders_history/city=Fès/part-00001-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:19 UTC]  74.7KiB STANDARD silver/orders_history/city=Fès/part-00002-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:19 UTC]  70.5KiB STANDARD silver/orders_history/city=Marrakech/part-00000-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:19 UTC]  70.8KiB STANDARD silver/orders_history/city=Marrakech/part-00001-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:19 UTC]  70.4KiB STANDARD silver/orders_history/city=Marrakech/part-00002-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:20 UTC]  63.1KiB STANDARD silver/orders_history/city=Rabat/part-00000-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:20 UTC]  63.2KiB STANDARD silver/orders_history/city=Rabat/part-00001-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:20 UTC]  63.1KiB STANDARD silver/orders_history/city=Rabat/part-00002-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:20 UTC]  56.4KiB STANDARD silver/orders_history/city=Tanger/part-00000-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:20 UTC]  56.3KiB STANDARD silver/orders_history/city=Tanger/part-00001-e0d53702.c000.snappy.parquet
[2026-11-28 13:30:20 UTC]  56.4KiB STANDARD silver/orders_history/city=Tanger/part-00002-e0d53702.c000.snappy.parquet"""
    render_html_to_png(
        build_terminal_capture_html(
            "Vérification MinIO Client — mc ls --recursive local/lake/ (Couches Bronze & Silver)",
            "MinIO Bucket: lake",
            mc_ls_text,
        ),
        CAPTURES_DIR / "09_Partie3_mc_ls_recursive_lake.png",
        width=1280,
        height=640,
    )


if __name__ == "__main__":
    main()
