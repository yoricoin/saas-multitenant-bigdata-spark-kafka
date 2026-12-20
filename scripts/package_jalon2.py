#!/usr/bin/env python3
"""
Génère le rapport PDF du Jalon 2 (`RAPPORT_JALON2.pdf`) à partir des résultats réels
des Parties 4, 5 et 6 et de la visualisation du sous-graphe (`results/part6_subgraph_T_ATLAS.png`).
"""

import base64
import subprocess
from pathlib import Path

EDGE_PATH = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
ROOT = Path(".").resolve()


def img_to_data_uri(img_path: Path) -> str:
    data = base64.b64encode(img_path.read_bytes()).decode("ascii")
    return f"data:image/png;base64,{data}"


def build_html() -> str:
    subgraph_uri = img_to_data_uri(ROOT / "results" / "part6_subgraph_T_ATLAS.png")
    return f"""<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="UTF-8">
<title>Rapport Jalon 2 — Écosystème Big Data 2</title>
<style>
  @page {{ size: A4; margin: 13mm 14mm; }}
  body {{ font-family: "Segoe UI", Roboto, Arial, sans-serif; color: #1e293b; line-height: 1.45; font-size: 10pt; margin: 0; }}
  .cover {{ background: linear-gradient(135deg, #0f172a, #1e3a8a); color: white; padding: 20px 24px; border-radius: 8px; margin-bottom: 16px; }}
  .cover h1 {{ margin: 0 0 6px 0; font-size: 17pt; }}
  .cover .sub {{ color: #93c5fd; font-size: 10.5pt; font-weight: 600; }}
  .cover .meta {{ margin-top: 8px; font-size: 9pt; color: #e2e8f0; }}
  h2 {{ color: #1e3a8a; border-bottom: 2px solid #2563eb; padding-bottom: 3px; margin-top: 16px; margin-bottom: 8px; font-size: 13pt; page-break-after: avoid; }}
  h3 {{ color: #0f172a; margin-top: 10px; margin-bottom: 5px; font-size: 10.8pt; page-break-after: avoid; }}
  p, ul, ol {{ margin-top: 4px; margin-bottom: 7px; }}
  li {{ margin-bottom: 3px; }}
  table {{ width: 100%; border-collapse: collapse; margin: 8px 0; font-size: 9pt; page-break-inside: avoid; }}
  th {{ background: #eff6ff; color: #1e3a8a; border: 1px solid #bfdbfe; padding: 5px 7px; text-align: left; }}
  td {{ border: 1px solid #cbd5e1; padding: 4px 7px; }}
  tr:nth-child(even) {{ background: #f8fafc; }}
  .box {{ background: #f8fafc; border-left: 4px solid #2563eb; padding: 7px 11px; margin: 8px 0; font-size: 9.4pt; page-break-inside: avoid; }}
  .figure {{ margin: 10px 0; text-align: center; page-break-inside: avoid; }}
  .figure img {{ max-width: 96%; border: 1px solid #cbd5e1; border-radius: 6px; }}
  .caption {{ font-size: 8.6pt; color: #475569; font-style: italic; margin-top: 4px; }}
  code {{ font-family: Consolas, monospace; background: #f1f5f9; padding: 1px 4px; border-radius: 3px; font-size: 8.8pt; }}
  .page-break {{ page-break-before: always; }}
</style>
</head>
<body>
  <div class="cover">
    <h1>Plateforme Big Data pour un SaaS Multi-Tenant — Jalon 2</h1>
    <div class="sub">Parties 4, 5 et 6 : Structured Streaming (Kafka), Delta Lake, GraphFrames &amp; GraphX</div>
    <div class="meta">Réalisé par : <strong>AKAJJAJ TAHA &amp; SOULEIMANI MOHAMED RAYAN</strong> — 5ème année EMSI (2026–2027)</div>
  </div>

  <h2>1. Partie 4 : Structured Streaming depuis Kafka</h2>
  <p>Le script <code>scripts/part4_structured_streaming.py</code> consomme le topic Kafka <code>orders</code> (3 partitions, alimenté à 20 msg/s par <code>producer.py --mode kafka --rate 20</code>), désérialise <code>value</code> avec <code>from_json</code> et le schéma explicite <code>ORDERS_SCHEMA</code>, puis alimente en parallèle un sink console <code>append</code>, la couche Bronze JSON (<code>lake/bronze/orders_raw/</code> avec checkpoint dédié), un comptage <code>(city, status)</code> en mode <code>complete</code> et un flux fenêtré avec <strong>watermark de 10 minutes</strong> sur <code>event_time</code>.</p>

  <div class="box">
    <strong>Effet d'un retard de 15 minutes avec watermark de 10 minutes :</strong> lorsque l'horloge maximale du flux atteint <code>2026-11-15T12:00:00Z</code>, le watermark vaut <code>11:50:00Z</code>. L'événement tardif <code>ORD-LATE-15MIN</code> horodaté à <code>11:45:00Z</code> (15 min de retard) est strictement inférieur au watermark : Spark le rejette (compteur <code>numRowsDroppedByWatermark</code>) pour borner la mémoire du State Store.
  </div>

  <ul>
    <li><strong>Modèle Table Infinie</strong> : chaque micro-batch ajoute des lignes à une table non bornée, ré-exécute le plan optimisé Catalyst de manière incrémentale et pousse le delta vers le sink.</li>
    <li><strong>Micro-batch vs Continu</strong> : <code>trigger(processingTime="5 seconds")</code> supporte agrégations, jointures, watermarks et garantit l'<code>exactly-once</code> ; <code>trigger(continuous=...)</code> réduit la latence (~1 ms) mais se limite à l'<code>at-least-once</code> sans agrégations complexes.</li>
    <li><strong>Modes de sortie</strong> : <code>append</code> (nouvelles lignes définitives), <code>update</code> (lignes modifiées uniquement), <code>complete</code> (table agrégée entière ré-écrite).</li>
  </ul>

  <h2>2. Partie 5 : Pipeline de production Spark–Kafka &amp; Delta Lake</h2>
  <p>Le script <code>scripts/part5_production_pipeline.py</code> implémente la chaîne complète <strong>Bronze → Silver → Gold</strong> :</p>
  <ul>
    <li><strong>Dédoublonnage</strong> : <code>withWatermark("event_time", "10 minutes").dropDuplicates(["order_id", "status"])</code> (395 événements uniques conservés sur 400 lus lors du test local).</li>
    <li><strong>Enrichissement Stream-Static</strong> : jointure <code>broadcast</code> avec <code>data/restaurants.json</code> + colonne native <code>distance_band</code> (<code>court</code> / <code>moyen</code> / <code>long</code>) + <code>date</code>.</li>
    <li><strong>Sink Silver Parquet</strong> : <code>lake/silver/orders_clean/</code> partitionné par <code>city</code> et <code>date</code>.</li>
    <li><strong>Fenêtrages</strong> : Tumbling 10 min (CA et nb commandes → <strong>Delta Lake Gold</strong> <code>lake/gold/kpi_city_10min/</code> + <code>DESCRIBE HISTORY</code>), Sliding 10 min / 5 min (taux d'annulation), Session window 5 min par <code>courier_id</code> (durée de session en mode <code>append</code>).</li>
  </ul>

  <div class="box">
    <strong>Garantie <code>exactly-once</code> et reprise après panne :</strong> elle repose sur 3 piliers : (1) <strong>source rejouable</strong> (offsets Kafka), (2) <strong>checkpoint Spark</strong> (<code>checkpoints/.../offsets/</code>, <code>commits/</code>, <code>state/</code>) permettant de reprendre à l'offset exact sans dépendre de <code>kafka-consumer-groups.sh</code>, et (3) <strong>sink transactionnel ACID</strong> (Delta Lake <code>_delta_log/</code> dédupliquant chaque <code>(appId, batchId)</code>). Le sink <code>console</code> n'est ni transactionnel ni idempotent et ne peut donc pas garantir l'<code>exactly-once</code>.
  </div>

  <div class="page-break"></div>

  <h2>3. Partie 6 : Analyse de graphes Multi-Tenant (GraphFrames &amp; GraphX)</h2>
  <p><strong>Versions compatibles :</strong> Apache Spark <code>3.5.1</code>, Scala <code>2.12</code>, GraphFrames <code>graphframes:graphframes:0.8.3-spark3.5-s_2.12</code>. Le générateur <code>scripts/part6_generate_graph_data.py</code> crée <strong>93 sommets</strong> (3 tenants : <code>T-ATLAS</code>, <code>T-MEDINA</code>, <code>T-OCEAN</code> ; 20 users, 5 roles, 6 resources chacun, identifiants préfixés par tenant + <code>vertex_id: Long</code>) et <strong>234 arêtes</strong> (<code>HAS_ROLE</code>, <code>CAN_ACCESS</code>, <code>ACCESSED</code>).</p>

  <h3>3.1 Résultats GraphFrames (PySpark — 39,241 s) : Motifs, Isolation et Anomalies</h3>
  <p>La requête <code>g.find("(u)-[e1]-&gt;(r); (r)-[e2]-&gt;(res)")</code> extrait <strong>200 chaînes d'accès</strong>. Le contrôle d'isolation et les seuils explicites (<code>MAX_ROLES_PER_USER = 3</code>, <code>MAX_ROLES_PER_HIGH_RESOURCE = 3</code>, <code>CROSS_TENANT = 0</code>) isolent 4 anomalies :</p>
  <table>
    <thead><tr><th>Tenant</th><th>Entité</th><th>Type d'anomalie</th><th>Valeur</th><th>Justification</th></tr></thead>
    <tbody>
      <tr><td><code>T-ATLAS</code></td><td><code>T-ATLAS:U-001</code></td><td><code>EXCESSIVE_ROLES_USER</code></td><td>5</td><td>Cumul de 5 rôles (&gt; seuil 3)</td></tr>
      <tr><td><code>T-OCEAN</code></td><td><code>T-OCEAN:U-002</code></td><td><code>EXCESSIVE_ROLES_USER</code></td><td>4</td><td>Cumul de 4 rôles (&gt; seuil 3)</td></tr>
      <tr><td><code>T-MEDINA</code></td><td><code>T-MEDINA:RES-EXPORTS</code></td><td><code>OVER_EXPOSED_RESOURCE</code></td><td>5</td><td>Ressource sensible exposée à 5 rôles (&gt; seuil 3)</td></tr>
      <tr><td><code>T-ATLAS</code></td><td><code>T-ATLAS:U-007</code></td><td><code>CROSS_TENANT_VIOLATION</code></td><td>1</td><td>Lien inter-tenant non autorisé vers <code>T-MEDINA:RES-BILLING</code></td></tr>
    </tbody>
  </table>

  <h3>3.2 Résultats GraphX (Scala — 19,281 s) et Comparaison GraphX vs GraphFrames</h3>
  <p>L'exécution de <code>scripts/part6_graphx.scala</code> sur les mêmes tables Parquet confirme <strong>0 divergence de degré</strong> entre GraphX et GraphFrames, <strong>1 composante connexe</strong> par tenant isolé (<code>cc=1</code>, <code>32</code>, <code>63</code>), et un temps d'exécution ~2x plus rapide en Scala/RDD natif :</p>
  <table>
    <thead><tr><th>Tenant</th><th>Sommet (Top PageRank)</th><th>Type</th><th>Degré GraphX</th><th>Degré GraphFrames</th><th>Écart</th><th>PageRank</th></tr></thead>
    <tbody>
      <tr><td><code>T-OCEAN</code></td><td><code>T-OCEAN:RES-DASHBOARD</code></td><td>resource</td><td>19</td><td>19</td><td>0</td><td>5,7347</td></tr>
      <tr><td><code>T-ATLAS</code></td><td><code>T-ATLAS:RES-DASHBOARD</code></td><td>resource</td><td>13</td><td>13</td><td>0</td><td>4,5626</td></tr>
      <tr><td><code>T-MEDINA</code></td><td><code>T-MEDINA:RES-DASHBOARD</code></td><td>resource</td><td>16</td><td>16</td><td>0</td><td>4,0924</td></tr>
      <tr><td><code>T-MEDINA</code></td><td><code>T-MEDINA:RES-EXPORTS</code></td><td>resource</td><td>11</td><td>11</td><td>0</td><td>3,3589</td></tr>
      <tr><td><code>T-ATLAS</code></td><td><code>T-ATLAS:RES-ORDERS</code></td><td>resource</td><td>12</td><td>12</td><td>0</td><td>2,8521</td></tr>
    </tbody>
  </table>
  <p><em>Interprétation :</em> une centralité élevée (ex. <code>RES-DASHBOARD</code>) est un <strong>indicateur structurel</strong> normal et non une preuve de fraude ; en revanche, le PageRank élevé de <code>T-MEDINA:RES-EXPORTS</code> (3,3589) combiné à sa sensibilité <code>high</code> confirme la sur-exposition. Les sorties Parquet partitionnées par <code>tenant_id</code> sont disponibles sous <code>lake/gold/graph_analysis/</code>.</p>

  <div class="figure">
    <img src="{subgraph_uri}" alt="Sous-graphe T-ATLAS">
    <div class="caption">Figure 1 — Sous-graphe multi-tenant T-ATLAS (Utilisateurs → Rôles → Ressources) prêt pour intégration au tableau de bord Next.js.</div>
  </div>
</body>
</html>"""


def main():
    html_path = ROOT / "results" / "rapport_jalon2_print.html"
    pdf_path = ROOT / "RAPPORT_JALON2.pdf"
    html_path.write_text(build_html(), encoding="utf-8")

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
    print(f"[OK] PDF généré : {pdf_path} ({pdf_path.stat().st_size // 1024} Ko)")


if __name__ == "__main__":
    main()
