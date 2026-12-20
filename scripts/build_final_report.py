#!/usr/bin/env python3
"""
Génère le rapport final complet du projet Écosystème Big Data 2 (`RAPPORT_FINAL_SaaS_MultiTenant.pdf`
et `.md`), inspiré du format académique EMSI avec couverture, liste des figures, table des matières,
schémas vectoriels SVG, captures réelles des Parties 1 à 6 et de la Plateforme Web (Partie 7).

Binôme : KAJJAJ Taha & SOULEIMANI Mohamed Rayan (5ème année EMSI 2026-2027)
"""

import base64
import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EDGE_PATH = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"


def img_uri(rel_path: str) -> str:
    p = ROOT / rel_path
    if not p.exists():
        raise FileNotFoundError(f"Image manquante : {p}")
    return "data:image/png;base64," + base64.b64encode(p.read_bytes()).decode("ascii")


def build_html(toc_pages: dict | None = None, fig_pages: dict | None = None) -> str:
    p2 = json.loads((ROOT / "results" / "part2_rdd_results.json").read_text(encoding="utf-8"))
    p3 = json.loads((ROOT / "results" / "part3_sql_results.json").read_text(encoding="utf-8"))
    p5_gold = json.loads((ROOT / "results" / "part5_delta_gold_verified.json").read_text(encoding="utf-8"))
    p6 = json.loads((ROOT / "results" / "part6_graphframes_results.json").read_text(encoding="utf-8"))

    # Figures disponibles
    f1_spark = img_uri("captures_jalon1/01_Partie1_Spark_Master_UI_2_Workers.png")
    f2_minio = img_uri("captures_jalon1/02_Partie1_MinIO_Bucket_Lake.png")
    f3_sess = img_uri("captures_jalon1/03_Partie1_SparkSession_Output.png")
    f4_rdd = img_uri("captures_jalon1/04_Partie2_RDD_Resultats_et_Lineage.png")
    f5_rdd_dag = img_uri("captures_jalon1/05_Partie2_Spark_UI_DAG_et_Stages.png")
    f6_udf = img_uri("captures_jalon1/06_Partie3_SparkSQL_UDF_vs_Native.png")
    f7_explain = img_uri("captures_jalon1/07_Partie3_Sortie_explain_True.png")
    f8_sql_dag = img_uri("captures_jalon1/08_Partie3_Spark_UI_DAG_BroadcastHashJoin.png")
    f9_lake = img_uri("captures_jalon1/09_Partie3_mc_ls_recursive_lake.png")

    f10_p4 = img_uri("captures_jalon2/02_part4_kafka_streaming_console.png")
    f11_p5_gold = img_uri("captures_jalon2/03_part5_delta_gold_history_offsets.png")
    f12_minio_live = img_uri("captures_jalon2/04_minio_console_lake_live.png")
    f13_minio_gold = img_uri("captures_jalon2/04b_minio_console_gold_live.png")
    f14_p6_term = img_uri("captures_jalon2/05_part6_graphframes_graphx.png")
    f15_p6_graph = img_uri("results/part6_subgraph_T_ATLAS.png")

    f16_login = img_uri("captures_platform/01_platform_login.png")
    f17_overview = img_uri("captures_platform/02_platform_overview.png")
    f18_rest = img_uri("captures_platform/03_platform_restaurants.png")
    f19_alerts = img_uri("captures_platform/04_platform_alerts.png")
    f20_graph = img_uri("captures_platform/05_platform_graph_rbac.png")
    f21_ops = img_uri("captures_platform/06_platform_operations.png")
    f22_health = img_uri("captures_platform/07_platform_health.png")
    f23_sout = img_uri("captures_platform/08_platform_soutenance.png")

    figures_list = [
        ("Figure 1", "Architecture globale de la plateforme Big Data SaaS Multi-Tenant", "svg_arch"),
        ("Figure 2", "Spark Master UI : 2 Workers actifs (4 cœurs, 4 Go RAM)", "fig_2"),
        ("Figure 3", "Console MinIO : initialisation du bucket lake et fichiers Bronze", "fig_3"),
        ("Figure 4", "Vérification SparkSession et configuration du topic Kafka orders", "fig_4"),
        ("Figure 5", "DAG et Stages du job RDD reduceByKey (ShuffleMapStage + ResultStage)", "fig_5"),
        ("Figure 6", "Résultats SparkCore RDD (CA par ville, Top 5) et Lineage toDebugString()", "fig_6"),
        ("Figure 7", "Spark UI : exécution des 2 Stages du job RDD reduceByKey", "fig_7"),
        ("Figure 8", "Benchmark UDF Python vs expression native when/otherwise (x5,62 à x8,09)", "fig_8"),
        ("Figure 9", "Sortie explain(True) : plans logiques et plan physique BroadcastHashJoin", "fig_9"),
        ("Figure 10", "Spark UI : plan SQL avec BroadcastHashJoin et Adaptive Query Execution", "fig_10"),
        ("Figure 11", "Contenu Parquet partitionné par ville dans lake/silver/orders_history", "fig_11"),
        ("Figure 12", "Mécanisme du Watermark (10 min) et rejet d'un événement en retard de 15 min", "fig_12"),
        ("Figure 13", "Exécution Structured Streaming Partie 4 sur le topic Kafka orders", "fig_13"),
        ("Figure 14", "Architecture Médaillon (Bronze → Silver → Gold) et les 3 fenêtres temporelles", "fig_14"),
        ("Figure 15", "Table Gold Delta Lake (12 KPI), DESCRIBE HISTORY et preuve d'offsets Kafka", "fig_15"),
        ("Figure 16", "Console MinIO Live : couches bronze, silver, gold et checkpoints", "fig_16"),
        ("Figure 17", "Console MinIO Live : table Delta kpi_city_10min et exports graph_analysis", "fig_17"),
        ("Figure 18", "Modèle de graphe multi-tenant (93 sommets, 234 arêtes, 3 tenants)", "fig_18"),
        ("Figure 19", "Résultats GraphFrames (motifs + 4 anomalies) et GraphX Scala (0 divergence)", "fig_19"),
        ("Figure 20", "Visualisation du sous-graphe RBAC T-ATLAS et violation inter-tenant", "fig_20"),
        ("Figure 21", "Plateforme OrderMesh SaaS : écran de connexion multi-profil", "fig_21"),
        ("Figure 22", "Exploitation : carte GPS des 200 restaurants, priorités et chronologie interactive", "fig_22"),
        ("Figure 23", "Catalogue des 200 restaurants et console de simulation d'afflux", "fig_23"),
        ("Figure 24", "Onglet Remédiation : alertes RBAC et isolation multi-tenant", "fig_24"),
        ("Figure 25", "Réseau RBAC : comparateur GraphFrames vs GraphX (0 divergence)", "fig_25"),
        ("Figure 26", "Onglet Scénarios : retard 15 min, UDF vs native et cross-tenant", "fig_26"),
        ("Figure 27", "Supervision du pipeline Data Lake, versions Delta Lake et journal d'audit", "fig_27"),
        ("Figure 28", "Mode Soutenance intégré : parcours guidé interactif (Étapes 1 à 6)", "fig_28"),
    ]

    toc_entries = [
        ("LISTE DES FIGURES", "sec_lof", True),
        ("TABLE DES MATIÈRES", "sec_toc", True),
        ("INTRODUCTION GÉNÉRALE", "sec_intro", True),
        ("Partie 1 : Contexte, architecture et positionnement", "sec_p1", True),
        ("1.1. Contexte SaaS Multi-Tenant et objectifs", "sec_p1_1", False),
        ("1.2. Données et schémas du projet", "sec_p1_2", False),
        ("1.3. Architecture globale et déploiement Docker Compose", "sec_p1_3", False),
        ("1.4. Rôle des composants Spark et limites de MapReduce corrigées", "sec_p1_4", False),
        ("Partie 2 : Traitement batch avec SparkCore (RDD)", "sec_p2", True),
        ("2.1. Protocole batch sur les 50 000 commandes historiques", "sec_p2_1", False),
        ("2.2. Chiffre d'affaires, panier moyen et Top 5 des restaurants", "sec_p2_2", False),
        ("2.3. Analyse du Lineage, du DAG, du Shuffle et résilience", "sec_p2_3", False),
        ("Partie 3 : Spark SQL, DataFrames et optimisation Catalyst", "sec_p3", True),
        ("3.1. Lecture avec schéma explicite et requêtes SQL", "sec_p3_1", False),
        ("3.2. Jointure Commandes ↔ Restaurants et partitionnement Silver Parquet", "sec_p3_2", False),
        ("3.3. Comparaison UDF Python vs expressions natives when/otherwise", "sec_p3_3", False),
        ("3.4. Analyse de explain(True) et comparaison RDD / DataFrame / Dataset", "sec_p3_4", False),
        ("Partie 4 : Traitement temps réel avec Kafka et Structured Streaming", "sec_p4", True),
        ("4.1. Ingestion Kafka (KRaft, 3 partitions) et modèle Table infinie", "sec_p4_1", False),
        ("4.2. Triggers micro-batch vs continu et modes de sortie", "sec_p4_2", False),
        ("4.3. Watermark 10 min et comportement sur retard de 15 min", "sec_p4_3", False),
        ("Partie 5 : Pipeline de production Spark–Kafka et Delta Lake", "sec_p5", True),
        ("5.1. Dédoublonnage, enrichissement Stream-Static et couche Silver", "sec_p5_1", False),
        ("5.2. Fenêtres Tumbling, Sliding et Session", "sec_p5_2", False),
        ("5.3. Table Gold Delta Lake, DESCRIBE HISTORY et stockage MinIO", "sec_p5_3", False),
        ("5.4. Tolérance aux pannes, checkpoints et garantie exactly-once", "sec_p5_4", False),
        ("Partie 6 : Analyse de graphes Multi-Tenant (GraphFrames et GraphX)", "sec_p6", True),
        ("6.1. Modèle de graphe RBAC sans collision d'identifiants", "sec_p6_1", False),
        ("6.2. Motifs déclaratifs et détection d'anomalies avec GraphFrames", "sec_p6_2", False),
        ("6.3. GraphX en Scala, comparaison de degrés et PageRank", "sec_p6_3", False),
        ("6.4. Limites d'interprétation et visualisation du sous-graphe", "sec_p6_4", False),
        ("Partie 7 : Plateforme Web OrderMesh SaaS et bilan technique", "sec_p7", True),
        ("7.1. Architecture applicative modulaire et API REST", "sec_p7_1", False),
        ("7.2. Supervision temps réel : carte, restaurants, alertes et graphe RBAC", "sec_p7_2", False),
        ("7.3. Simulation d'afflux, santé du pipeline et traçabilité", "sec_p7_3", False),
        ("7.4. Difficultés rencontrées et solutions apportées", "sec_p7_4", False),
        ("CONCLUSION GÉNÉRALE", "sec_concl", True),
    ]

    def pg_str(key: str, default: str = "·") -> str:
        if toc_pages and key in toc_pages:
            return str(toc_pages[key])
        if fig_pages and key in fig_pages:
            return str(fig_pages[key])
        return default

    lof_rows = "\n".join(
        f'<div class="toc-row"><span class="toc-title"><strong>{num}</strong> . {title}</span>'
        f'<span class="toc-dots"></span><span class="toc-pg">{pg_str(key)}</span></div>'
        for num, title, key in figures_list
    )

    toc_rows = "\n".join(
        f'<div class="toc-row {"toc-major" if is_major else "toc-sub"}"><span class="toc-title">{title}</span>'
        f'<span class="toc-dots"></span><span class="toc-pg">{pg_str(key)}</span></div>'
        for title, key, is_major in toc_entries
    )

    rdd_rows_html = "\n".join(
        f"<tr><td><strong>{c['city']}</strong></td><td class='num'>{c['nb_commandes']:,}</td>"
        f"<td class='num'>{c['ca_total_mad']:,.2f} MAD</td><td class='num'>{c['panier_moyen_mad']:,.2f} MAD</td></tr>".replace(",", " ")
        for c in p2["ca_panier_by_city"]
    )
    top5_rows_html = "\n".join(
        f"<tr><td class='center'><strong>#{i}</strong></td><td><code>{r['restaurant_id']}</code></td><td class='num'><strong>{r['delivered_orders']}</strong></td></tr>"
        for i, r in enumerate(p2["top5_restaurants"], start=1)
    )
    cat_rows_html = "\n".join(
        f"<tr><td><strong>{c['city']}</strong></td><td><code>{c['category']}</code></td>"
        f"<td class='num'>{c['nb_commandes']}</td><td class='num'>{c['ca_total_mad']:,.2f} MAD</td>"
        f"<td class='num'>{c['panier_moyen_mad']:,.2f} MAD</td></tr>".replace(",", " ")
        for c in p3["ca_by_category_city_top15"][:8]
    )
    gold_rows_html = "\n".join(
        f"<tr><td>{g['window_start'][11:16]} → {g['window_end'][11:16]}</td><td><strong>{g['city']}</strong></td>"
        f"<td class='num'>{g['nb_commandes']}</td><td class='num'>{g['nb_livrees']}</td>"
        f"<td class='num'><strong>{float(g['ca_mad']):,.2f} MAD</strong></td></tr>".replace(",", " ")
        for g in p5_gold["gold_rows"]
    )
    anom_rows_html = "\n".join(
        f"<tr><td><code>{a['tenant_id']}</code></td><td><code>{a['entity_id']}</code></td>"
        f"<td><code>{a['anomaly_type']}</code></td><td class='num'>{a['metric_value']}</td><td>{a['reason']}</td></tr>"
        for a in p6["anomalies"]
    )

    return f"""<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="UTF-8">
<title>Rapport de Projet Big Data — Plateforme SaaS Multi-Tenant</title>
<style>
  @page {{
    size: A4;
    margin: 18mm 16mm 18mm 16mm;
    @bottom-right {{
      content: counter(page);
      font-family: "Segoe UI", Arial, sans-serif;
      font-size: 9pt;
      color: #64748b;
    }}
  }}
  @page :first {{
    margin: 0;
    @bottom-right {{ content: none; }}
  }}
  * {{ box-sizing: border-box; }}
  body {{
    font-family: "Georgia", "Cambria", "Times New Roman", serif;
    color: #1e293b;
    font-size: 10.2pt;
    line-height: 1.5;
    margin: 0;
  }}

  /* PAGE DE GARDE STYLE EMSI */
  .cover-page {{
    width: 210mm;
    height: 296mm;
    position: relative;
    padding: 22mm 20mm 20mm 28mm;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    page-break-after: always;
    background: #ffffff;
  }}
  .cover-stripe {{
    position: absolute;
    left: 10mm;
    top: 12mm;
    bottom: 12mm;
    width: 6.5mm;
    background: #00843d;
    display: flex;
    flex-direction: column;
    justify-content: flex-end;
  }}
  .cover-stripe-accent {{
    width: 6.5mm;
    height: 10mm;
    background: #9b1b30;
  }}
  .cover-header {{
    display: flex;
    justify-content: space-between;
    align-items: flex-start;
    border-bottom: 1px solid #e2e8f0;
    padding-bottom: 14px;
  }}
  .emsi-block {{ display: flex; align-items: center; gap: 12px; }}
  .emsi-logo {{
    width: 44px; height: 44px; border-radius: 6px; background: #00843d; color: #fff;
    display: grid; place-items: center; font-family: "Segoe UI", sans-serif; font-weight: 800; font-size: 12pt;
  }}
  .emsi-text {{ font-family: "Segoe UI", Arial, sans-serif; font-size: 9pt; color: #00843d; font-weight: 700; line-height: 1.25; }}
  .emsi-sub {{ font-size: 7.5pt; color: #475569; font-weight: 500; margin-top: 2px; }}
  .honoris-block {{ text-align: right; font-family: "Segoe UI", Arial, sans-serif; }}
  .honoris-title {{ font-size: 13pt; font-weight: 800; letter-spacing: 3px; color: #7f1d1d; }}
  .honoris-sub {{ font-size: 7pt; letter-spacing: 2px; color: #64748b; border-top: 1px solid #7f1d1d; padding-top: 3px; margin-top: 3px; }}

  .cover-center {{ text-align: center; margin: 22mm 0 12mm; }}
  .cover-main-title {{
    font-family: "Segoe UI", Arial, sans-serif;
    font-size: 23pt;
    font-weight: 800;
    color: #1e293b;
    margin: 0 0 8px 0;
  }}
  .cover-year {{
    font-family: "Segoe UI", Arial, sans-serif;
    font-size: 14pt;
    font-weight: 700;
    color: #334155;
    margin-bottom: 24px;
  }}
  .cover-project-box {{
    border-top: 1.5px solid #475569;
    border-bottom: 1.5px solid #475569;
    padding: 14px 12px;
    margin: 0 auto;
    max-width: 92%;
    font-size: 12pt;
    color: #0f172a;
    font-weight: 500;
  }}

  .cover-meta-table {{
    width: 82%;
    margin: 18mm auto 14mm;
    border-collapse: collapse;
    font-family: "Segoe UI", Arial, sans-serif;
    font-size: 10.5pt;
  }}
  .cover-meta-table td {{
    padding: 10px 14px;
    border-bottom: 1px solid #cbd5e1;
  }}
  .cover-meta-table td.k {{
    width: 36%;
    background: #1e3a5f;
    color: #ffffff;
    font-weight: 700;
  }}
  .cover-meta-table td.v {{
    background: #f8fafc;
    color: #0f172a;
    font-weight: 500;
  }}
  .cover-footer {{
    text-align: center;
    font-family: "Segoe UI", Arial, sans-serif;
    font-size: 8.5pt;
    color: #64748b;
  }}

  /* LISTE DES FIGURES & TABLE DES MATIERES */
  .section-center-title {{
    text-align: center;
    font-size: 16pt;
    font-weight: 700;
    letter-spacing: 0.5px;
    color: #0f172a;
    margin: 0 0 18px 0;
    padding-bottom: 8px;
    border-bottom: 1.5px solid #1e293b;
    text-transform: uppercase;
  }}
  .toc-row {{
    display: flex;
    align-items: baseline;
    margin-bottom: 4.5px;
    font-size: 9.6pt;
  }}
  .toc-major {{ font-weight: 700; margin-top: 7px; color: #0f172a; }}
  .toc-sub {{ padding-left: 16px; color: #334155; font-size: 9.2pt; }}
  .toc-dots {{ flex: 1; border-bottom: 1px dotted #94a3b8; margin: 0 6px; }}
  .toc-pg {{ font-family: "Segoe UI", sans-serif; font-weight: 600; font-size: 9pt; color: #1e3a5f; min-width: 20px; text-align: right; }}

  /* PAGES DE PARTIE INTERCALAIRES */
  .part-cover {{
    page-break-before: always;
    text-align: center;
    padding-top: 12mm;
    margin-bottom: 12px;
  }}
  .part-cover h1 {{
    font-size: 17pt;
    color: #0f172a;
    border-bottom: 2px solid #1e3a5f;
    display: inline-block;
    padding: 0 18px 8px;
    margin: 0;
  }}

  h2 {{
    font-family: "Segoe UI", Arial, sans-serif;
    font-size: 12pt;
    color: #1e3a5f;
    margin: 14px 0 6px;
    border-bottom: 1px solid #cbd5e1;
    padding-bottom: 3px;
    page-break-after: avoid;
  }}
  h3 {{
    font-family: "Segoe UI", Arial, sans-serif;
    font-size: 10.4pt;
    color: #0f172a;
    margin: 10px 0 4px;
    page-break-after: avoid;
  }}
  p {{ margin: 4px 0 7px; text-align: justify; }}
  ul, ol {{ margin: 4px 0 8px; padding-left: 20px; }}
  li {{ margin-bottom: 3px; }}

  table.data {{
    width: 100%;
    border-collapse: collapse;
    margin: 8px 0 11px;
    font-family: "Segoe UI", Arial, sans-serif;
    font-size: 8.8pt;
    page-break-inside: avoid;
  }}
  table.data th {{
    background: #e2e8f0;
    color: #0f172a;
    border: 1px solid #94a3b8;
    padding: 5px 7px;
    text-align: left;
    font-weight: 700;
  }}
  table.data td {{
    border: 1px solid #cbd5e1;
    padding: 4.5px 7px;
  }}
  table.data tr:nth-child(even) td {{ background: #f8fafc; }}
  td.num {{ text-align: right; font-variant-numeric: tabular-nums; }}
  td.center {{ text-align: center; }}

  .callout {{
    background: #f8fafc;
    border-left: 4px solid #1e3a5f;
    padding: 8px 12px;
    margin: 9px 0;
    font-size: 9.4pt;
    page-break-inside: avoid;
  }}
  .callout-title {{ font-family: "Segoe UI", sans-serif; font-weight: 700; color: #1e3a5f; margin-bottom: 3px; }}

  .figure {{
    margin: 9px 0 12px;
    text-align: center;
    page-break-inside: avoid;
  }}
  .figure img, .figure svg {{
    max-width: 96%;
    max-height: 112mm;
    border: 1px solid #cbd5e1;
    border-radius: 4px;
    background: #ffffff;
  }}
  .caption {{
    font-size: 8.8pt;
    color: #334155;
    font-style: italic;
    margin-top: 4px;
  }}
  code {{
    font-family: Consolas, "Courier New", monospace;
    background: #f1f5f9;
    padding: 1px 4px;
    border-radius: 3px;
    font-size: 8.6pt;
    color: #0f172a;
  }}
  .page-break {{ page-break-before: always; }}
</style>
</head>
<body>

<!-- ==================== 1. PAGE DE GARDE ==================== -->
<div class="cover-page">
  <div class="cover-stripe"><div class="cover-stripe-accent"></div></div>

  <div class="cover-header">
    <div class="emsi-block">
      <div class="emsi-logo">EMSI</div>
      <div>
        <div class="emsi-text">ÉCOLE MAROCAINE DES<br/>SCIENCES DE L'INGÉNIEUR</div>
        <div class="emsi-sub">Membre de HONORIS UNITED UNIVERSITIES</div>
      </div>
    </div>
    <div class="honoris-block">
      <div class="honoris-title">HONORIS</div>
      <div class="honoris-sub">UNITED UNIVERSITIES</div>
    </div>
  </div>

  <div class="cover-center">
    <h1 class="cover-main-title">Rapport de Projet Big Data</h1>
    <div class="cover-year">5<sup>ème</sup> année</div>
    <div class="cover-project-box">
      Plateforme Big Data pour un SaaS Multi-Tenant : analyse des activités en temps réel
      avec Apache Spark, Kafka, Delta Lake, GraphX et GraphFrames
    </div>
  </div>

  <table class="cover-meta-table">
    <tr><td class="k">Matière</td><td class="v">Écosystème Big Data 2</td></tr>
    <tr><td class="k">Filière</td><td class="v">5<sup>ème</sup> année EMSI — Ingénierie Informatique &amp; Réseaux</td></tr>
    <tr><td class="k">Réalisé par</td><td class="v"><strong>KAJJAJ Taha</strong><br/><strong>SOULEIMANI Mohamed Rayan</strong></td></tr>
    <tr><td class="k">Année universitaire</td><td class="v">2026–2027</td></tr>
  </table>

  <div class="cover-footer">
    Livrable complet (Jalons 1 &amp; 2 + Plateforme Web OrderMesh SaaS) — Décembre 2026
  </div>
</div>

<!-- ==================== 2. LISTE DES FIGURES ==================== -->
<div id="sec_lof">
  <h1 class="section-center-title">Liste des figures</h1>
  {lof_rows}
</div>

<div class="page-break"></div>

<!-- ==================== 3. TABLE DES MATIERES ==================== -->
<div id="sec_toc">
  <h1 class="section-center-title">Table des matières</h1>
  {toc_rows}
</div>

<div class="page-break"></div>

<!-- ==================== 4. INTRODUCTION GENERALE ==================== -->
<div id="sec_intro">
  <h1 class="section-center-title">Introduction générale</h1>
  <p>
    Dans une plateforme <strong>SaaS Multi-Tenant</strong> de commande et livraison de repas, plusieurs entreprises
    clientes (appelées <em>tenants</em> : <code>T-ATLAS</code>, <code>T-MEDINA</code>, <code>T-OCEAN</code>) partagent une
    même infrastructure logicielle tout en exigeant une isolation stricte de leurs données, de leurs opérations et de
    leurs accès utilisateurs. À grande échelle, une base relationnelle classique ne suffit plus pour absorber à la fois
    l'historique massif des commandes et les événements qui arrivent en continu depuis des centaines de restaurants.
  </p>
  <p>
    Ce rapport présente l'ensemble de la chaîne Big Data conçue et mise en œuvre de bout en bout, depuis la génération
    des données jusqu'à la supervision sur une plateforme web temps réel. Il couvre le déploiement du cluster distribué
    sous Docker, l'analyse batch historique avec <strong>SparkCore (RDD)</strong> et <strong>Spark SQL (DataFrames / Catalyst)</strong>
    sur <strong>50 000 commandes</strong> et <strong>200 restaurants</strong> répartis dans six villes marocaines
    (Casablanca, Rabat, Marrakech, Fès, Tanger, Agadir), puis l'ingestion en continu via <strong>Apache Kafka (KRaft)</strong>
    et <strong>Spark Structured Streaming</strong>.
  </p>
  <p>
    Le pipeline de production applique une architecture <strong>Médaillon (Bronze → Silver Parquet → Gold Delta Lake)</strong>
    stockée dans <strong>MinIO (S3)</strong>, garantissant l'<em>exactly-once</em> grâce aux checkpoints Spark et aux
    transactions ACID de Delta Lake. L'analyse de sécurité multi-tenant repose ensuite sur <strong>GraphFrames</strong> et
    <strong>GraphX (Scala)</strong> pour détecter les anomalies RBAC et les violations inter-tenants. Enfin, la plateforme web
    <strong>OrderMesh SaaS</strong> permet de visualiser les indicateurs en direct, simuler des afflux de commandes et
    bloquer les accès anormaux.
  </p>
  <div class="callout">
    <div class="callout-title">Chiffres clés du projet validés sur le cluster</div>
    <ul>
      <li><strong>Données Batch :</strong> 50 000 commandes historiques (25 006 livrées = 6 954 100,42 MAD de CA) et 200 restaurants.</li>
      <li><strong>Pipeline Streaming &amp; Delta Lake :</strong> 1 200 événements Kafka traités (84,17 rows/s), 1 172 lignes uniques Silver, 12 fenêtres KPI Gold versionnées (<code>DESCRIBE HISTORY</code> v0 &amp; v1) et 81 objets synchronisés sur MinIO.</li>
      <li><strong>Graphe Multi-Tenant :</strong> 93 sommets, 234 arêtes, 200 motifs, 4 anomalies isolées avec <strong>0 divergence</strong> entre GraphFrames (39,241 s) et GraphX Scala (19,281 s).</li>
    </ul>
  </div>
</div>

<!-- ==================== PARTIE 1 ==================== -->
<div class="part-cover" id="sec_p1">
  <h1>Partie 1 : Contexte, architecture et positionnement</h1>
</div>

<h2 id="sec_p1_1">1.1. Contexte SaaS Multi-Tenant et objectifs</h2>
<p>
  La plateforme supervise l'activité commerciale et logistique de <strong>200 restaurants</strong> au Maroc ainsi que les
  habilitations RBAC (<em>Role-Based Access Control</em>) de trois organisations clientes indépendantes
  (<code>T-ATLAS</code>, <code>T-MEDINA</code>, <code>T-OCEAN</code>). L'objectif technique est triple :
  (1) analyser rapidement l'historique batch, (2) calculer des indicateurs fiables toutes les 10 minutes en streaming
  tolérant aux pannes et aux retards, et (3) garantir l'isolation inter-tenant par analyse de graphes distribués.
</p>

<h2 id="sec_p1_2">1.2. Données et schémas du projet</h2>
<table class="data">
  <thead><tr><th>Source / Table</th><th>Format</th><th>Volume</th><th>Rôle dans l'architecture</th></tr></thead>
  <tbody>
    <tr><td><code>data/orders_history.jsonl</code></td><td>JSON Lines</td><td>50 000 événements</td><td>Historique batch (Parties 2 &amp; 3), ~5 % retards, ~2 % doublons</td></tr>
    <tr><td><code>data/restaurants.json</code></td><td>JSON Lines</td><td>200 restaurants</td><td>Référentiel statique (6 villes, 8 catégories, coordonnées GPS)</td></tr>
    <tr><td>Topic Kafka <code>orders</code></td><td>JSON (3 partitions)</td><td>20 évts/s (1 200+ lus)</td><td>Flux temps réel injecté par <code>producer.py</code> (Parties 4 &amp; 5)</td></tr>
    <tr><td><code>data/graph/{{vertices,edges}}.jsonl</code></td><td>JSONL → Parquet</td><td>93 sommets, 234 arêtes</td><td>Graphe RBAC multi-tenant <code>User → Role → Resource</code> (Partie 6)</td></tr>
  </tbody>
</table>

<h2 id="sec_p1_3">1.3. Architecture globale et déploiement Docker Compose</h2>
<p>
  L'infrastructure est orchestrée par <code>docker-compose.yml</code> sur le réseau interne <code>bigdata-net</code> :
  Apache Kafka 3.7.1 en mode <strong>KRaft</strong> (sans ZooKeeper), MinIO (stockage objet S3, bucket <code>lake</code>),
  un cluster Apache Spark 3.5.1 Standalone (<strong>1 Master + 2 Workers</strong> totalisant 4 cœurs et 4 Go de RAM) et JupyterLab.
</p>

<div class="figure" id="svg_arch">
  <svg viewBox="0 0 820 260" xmlns="http://www.w3.org/2000/svg" style="width:100%; height:auto;">
    <rect width="820" height="260" fill="#ffffff"/>
    <text x="410" y="20" text-anchor="middle" font-family="Segoe UI, sans-serif" font-size="12" font-weight="700" fill="#1e3a5f">ARCHITECTURE BIG DATA DE BOUT EN BOUT — SAAS MULTI-TENANT</text>
    <!-- Producer -->
    <rect x="18" y="80" width="125" height="90" rx="8" fill="#eff6ff" stroke="#2563eb" stroke-width="1.5"/>
    <text x="80" y="106" text-anchor="middle" font-family="Segoe UI" font-size="11" font-weight="700" fill="#1e3a8a">producer.py</text>
    <text x="80" y="124" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#334155">50k Batch JSONL</text>
    <text x="80" y="140" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#334155">20 évts/s Kafka</text>
    <text x="80" y="156" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#334155">200 Restaurants</text>
    <!-- Kafka -->
    <rect x="175" y="45" width="125" height="68" rx="8" fill="#fffbeb" stroke="#d97706" stroke-width="1.5"/>
    <text x="237" y="68" text-anchor="middle" font-family="Segoe UI" font-size="11" font-weight="700" fill="#92400e">Kafka 3.7 KRaft</text>
    <text x="237" y="85" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#334155">Topic: orders</text>
    <text x="237" y="100" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#334155">3 partitions (:9092)</text>
    <!-- Bronze -->
    <rect x="175" y="140" width="125" height="68" rx="8" fill="#f8fafc" stroke="#64748b" stroke-width="1.5"/>
    <text x="237" y="163" text-anchor="middle" font-family="Segoe UI" font-size="11" font-weight="700" fill="#334155">Couche BRONZE</text>
    <text x="237" y="180" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#475569">orders_history.jsonl</text>
    <text x="237" y="195" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#475569">orders_raw/ (JSON)</text>
    <!-- Spark Cluster -->
    <rect x="335" y="40" width="165" height="178" rx="8" fill="#ecfdf5" stroke="#059669" stroke-width="1.8"/>
    <text x="417" y="62" text-anchor="middle" font-family="Segoe UI" font-size="11" font-weight="700" fill="#065f46">Apache Spark 3.5.1</text>
    <text x="417" y="78" text-anchor="middle" font-family="Segoe UI" font-size="9" fill="#047857">1 Master (:8080) + 2 Workers</text>
    <rect x="348" y="88" width="139" height="26" rx="4" fill="#fff" stroke="#a7f3d0"/><text x="417" y="105" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#0f172a">SparkCore RDD &amp; Spark SQL</text>
    <rect x="348" y="120" width="139" height="26" rx="4" fill="#fff" stroke="#a7f3d0"/><text x="417" y="137" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#0f172a">Structured Streaming + Dedup</text>
    <rect x="348" y="152" width="139" height="26" rx="4" fill="#fff" stroke="#a7f3d0"/><text x="417" y="169" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#0f172a">GraphFrames (Py) &amp; GraphX (Scala)</text>
    <text x="417" y="203" text-anchor="middle" font-family="Segoe UI" font-size="8.8" fill="#065f46">Checkpoints WAL + Catalyst</text>
    <!-- MinIO Silver/Gold -->
    <rect x="532" y="45" width="132" height="168" rx="8" fill="#f5f3ff" stroke="#7c3aed" stroke-width="1.5"/>
    <text x="598" y="66" text-anchor="middle" font-family="Segoe UI" font-size="11" font-weight="700" fill="#5b21b6">MinIO S3 (:9001)</text>
    <text x="598" y="81" text-anchor="middle" font-family="Segoe UI" font-size="9" fill="#6d28d9">Bucket: lake (81+ objets)</text>
    <rect x="543" y="92" width="110" height="32" rx="4" fill="#fff" stroke="#ddd6fe"/><text x="598" y="106" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700" fill="#334155">SILVER Parquet</text><text x="598" y="119" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#64748b">orders_clean (city,date)</text>
    <rect x="543" y="132" width="110" height="34" rx="4" fill="#fff" stroke="#ddd6fe"/><text x="598" y="146" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700" fill="#92400e">GOLD Delta Lake</text><text x="598" y="159" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#64748b">kpi_city_10min (_delta_log)</text>
    <rect x="543" y="172" width="110" height="30" rx="4" fill="#fff" stroke="#ddd6fe"/><text x="598" y="191" text-anchor="middle" font-family="Segoe UI" font-size="9" font-weight="700" fill="#5b21b6">GOLD Graph Parquet</text>
    <!-- Web Platform -->
    <rect x="692" y="72" width="112" height="114" rx="8" fill="#0f172a" stroke="#2563eb" stroke-width="1.8"/>
    <text x="748" y="102" text-anchor="middle" font-family="Segoe UI" font-size="11" font-weight="700" fill="#fff">OrderMesh SaaS</text>
    <text x="748" y="120" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#93c5fd">Plateforme Web</text>
    <text x="748" y="136" text-anchor="middle" font-family="Segoe UI" font-size="9" fill="#cbd5e1">KPI &amp; Carte GPS</text>
    <text x="748" y="151" text-anchor="middle" font-family="Segoe UI" font-size="9" fill="#cbd5e1">Alertes &amp; Graphe</text>
    <text x="748" y="166" text-anchor="middle" font-family="Segoe UI" font-size="9" fill="#cbd5e1">Simulation (:8050)</text>
    <!-- Arrows -->
    <path d="M143 110 L175 82 M143 142 L175 170 M300 82 L335 125 M300 170 L335 135 M500 120 L532 108 M500 145 L532 148 M500 170 L532 185 M664 130 L692 130" stroke="#475569" stroke-width="1.6" fill="none"/>
  </svg>
  <div class="caption">Figure 1 . Architecture globale de la plateforme Big Data SaaS Multi-Tenant</div>
</div>

<div class="figure" id="fig_2">
  <img src="{f1_spark}" alt="Spark Master UI">
  <div class="caption">Figure 2 . Spark Master UI : 2 Workers actifs (4 cœurs, 4 Go RAM)</div>
</div>
<div class="figure" id="fig_3">
  <img src="{f2_minio}" alt="MinIO Bucket Lake">
  <div class="caption">Figure 3 . Console MinIO : initialisation du bucket lake et fichiers Bronze</div>
</div>
<div class="figure" id="fig_4">
  <img src="{f3_sess}" alt="SparkSession Info">
  <div class="caption">Figure 4 . Vérification SparkSession et configuration du topic Kafka orders</div>
</div>

<h2 id="sec_p1_4">1.4. Rôle des composants Spark et limites de MapReduce corrigées</h2>
<ul>
  <li><strong>Driver :</strong> héberge la <code>SparkSession</code>, construit le DAG (<em>DAGScheduler</em>) et distribue les tâches (<em>TaskScheduler</em>).</li>
  <li><strong>SparkContext (<code>sc</code>) :</strong> connecte l'application au Cluster Manager, crée les RDD initiaux et gère les variables <code>broadcast</code>.</li>
  <li><strong>Cluster Manager (Spark Master :7077) :</strong> arbitre l'allocation CPU/RAM et surveille les nœuds par <em>heartbeat</em>.</li>
  <li><strong>Executors (Workers 1 &amp; 2) :</strong> exécutent les <em>Tasks</em> sur chaque partition, maintiennent le cache RAM et écrivent vers MinIO/Parquet.</li>
</ul>
<div class="callout">
  <div class="callout-title">Deux limites de MapReduce / Hadoop corrigées par Spark</div>
  1. <strong>Élimination des I/O disque entre étapes :</strong> MapReduce écrit sur HDFS après chaque phase <code>Map → Reduce</code> ; Spark enchaîne les transformations en RAM par <em>pipelining</em> grâce au DAG.<br/>
  2. <strong>Moteur unifié :</strong> au lieu de juxtaposer MapReduce/Hive (batch), Storm (streaming) et Giraph (graphes), Spark unifie Batch, SQL, Streaming et GraphX dans le même cluster.
</div>

<!-- ==================== PARTIE 2 ==================== -->
<div class="part-cover" id="sec_p2">
  <h1>Partie 2 : Traitement batch avec SparkCore (RDD)</h1>
</div>

<h2 id="sec_p2_1">2.1. Protocole batch sur les 50 000 commandes historiques</h2>
<p>
  Le script <code>scripts/part2_rdd_batch.py</code> charge <code>orders_history.jsonl</code> via <code>sc.textFile()</code>,
  désérialise chaque ligne JSON avec <code>json.loads()</code> et filtre les commandes effectivement livrées
  (<code>status == "DELIVERED"</code>). Sur <strong>50 000 événements</strong>, exactement <strong>25 006 commandes</strong>
  (<strong>50,01 %</strong>) sont conservées en <strong>{p2['execution_time_seconds']} s</strong>.
</p>

<h2 id="sec_p2_2">2.2. Chiffre d'affaires, panier moyen et Top 5 des restaurants</h2>
<p>
  Le couple <code>(ville, (montant, 1))</code> est agrégé en un seul passage par <code>reduceByKey</code>, produisant
  simultanément le volume, le chiffre d'affaires total (<strong>6 954 100,42 MAD</strong>) et le panier moyen (<strong>278,10 MAD</strong>) :
</p>

<table class="data">
  <thead><tr><th>Ville</th><th class="num">Commandes livrées</th><th class="num">Chiffre d'affaires (MAD)</th><th class="num">Panier moyen (MAD)</th></tr></thead>
  <tbody>
    {rdd_rows_html}
    <tr><td><strong>Total / Moyenne globale</strong></td><td class="num"><strong>25 006</strong></td><td class="num"><strong>6 954 100,42 MAD</strong></td><td class="num"><strong>278,10 MAD</strong></td></tr>
  </tbody>
</table>

<table class="data">
  <thead><tr><th class="center">Rang</th><th>Identifiant Restaurant</th><th class="num">Commandes livrées (DELIVERED)</th></tr></thead>
  <tbody>{top5_rows_html}</tbody>
</table>

<h2 id="sec_p2_3">2.3. Analyse du Lineage, du DAG, du Shuffle et résilience</h2>
<ul>
  <li><strong>Transformations (<em>Lazy</em>) vs Actions (<em>Eager</em>) :</strong> <code>map</code>, <code>filter</code> et <code>reduceByKey</code> n'exécutent rien à l'appel ; elles construisent le DAG. Seules les actions (<code>count</code>, <code>collect</code>, <code>takeOrdered</code>) déclenchent le calcul.</li>
  <li><strong>DAG en 2 Stages :</strong> <code>textFile → map → filter</code> forment des dépendances étroites (<em>Narrow</em>) exécutées dans le <strong>Stage 0</strong>. <code>reduceByKey</code> impose une dépendance large (<em>Wide</em>) et donc un <strong>Shuffle réseau</strong> par hachage de <code>city</code> vers le <strong>Stage 1</strong>, optimisé par une pré-agrégation locale (<em>Map-Side Combine</em>) contrairement à <code>groupByKey</code>.</li>
  <li><strong>Tolérance aux pannes :</strong> grâce au <em>Lineage</em> (<code>toDebugString()</code>), si un Executor perd une partition, Spark la recalcule automatiquement depuis la source sans réplication en RAM.</li>
</ul>

<div class="figure" id="fig_5">
  <svg viewBox="0 0 780 135" xmlns="http://www.w3.org/2000/svg" style="width:100%; height:auto;">
    <rect width="780" height="135" fill="#fff"/>
    <rect x="18" y="18" width="335" height="98" rx="7" fill="#eff6ff" stroke="#2563eb" stroke-width="1.5"/>
    <text x="185" y="37" text-anchor="middle" font-family="Segoe UI" font-size="10.5" font-weight="700" fill="#1e3a8a">Stage 0 : ShuffleMapStage (Narrow Dependencies)</text>
    <rect x="30" y="48" width="92" height="54" rx="5" fill="#fff" stroke="#93c5fd"/><text x="76" y="72" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700">HadoopRDD[0]</text><text x="76" y="88" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#475569">sc.textFile()</text>
    <rect x="136" y="48" width="98" height="54" rx="5" fill="#fff" stroke="#93c5fd"/><text x="185" y="72" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700">MapPartitions</text><text x="185" y="88" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#475569">filter(DELIVERED)</text>
    <rect x="248" y="48" width="94" height="54" rx="5" fill="#fff" stroke="#93c5fd"/><text x="295" y="72" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700">PairwiseRDD</text><text x="295" y="88" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#475569">Map-Side Combine</text>
    <path d="M353 75 L430 75" stroke="#dc2626" stroke-width="2.2" stroke-dasharray="4,3"/>
    <text x="391" y="65" text-anchor="middle" font-family="Segoe UI" font-size="9" font-weight="700" fill="#dc2626">SHUFFLE</text>
    <text x="391" y="92" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#64748b">hash(city)</text>
    <rect x="430" y="18" width="235" height="98" rx="7" fill="#ecfdf5" stroke="#059669" stroke-width="1.5"/>
    <text x="547" y="37" text-anchor="middle" font-family="Segoe UI" font-size="10.5" font-weight="700" fill="#065f46">Stage 1 : ResultStage (Wide Dependency)</text>
    <rect x="444" y="48" width="98" height="54" rx="5" fill="#fff" stroke="#6ee7b7"/><text x="493" y="72" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700">ShuffledRDD[11]</text><text x="493" y="88" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#475569">partitionBy(city)</text>
    <rect x="556" y="48" width="96" height="54" rx="5" fill="#fff" stroke="#6ee7b7"/><text x="604" y="72" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700">PythonRDD[13]</text><text x="604" y="88" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#475569">Somme &amp; Moyenne</text>
    <path d="M665 75 L702 75" stroke="#0f172a" stroke-width="1.8"/>
    <rect x="702" y="48" width="64" height="54" rx="6" fill="#0f172a"/><text x="734" y="73" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700" fill="#fff">Driver</text><text x="734" y="88" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#93c5fd">collect()</text>
  </svg>
  <div class="caption">Figure 5 . DAG et Stages du job RDD reduceByKey (ShuffleMapStage + ResultStage)</div>
</div>
<div class="figure" id="fig_6">
  <img src="{f4_rdd}" alt="RDD Resultats et Lineage">
  <div class="caption">Figure 6 . Résultats SparkCore RDD (CA par ville, Top 5) et Lineage toDebugString()</div>
</div>
<div class="figure" id="fig_7">
  <img src="{f5_rdd_dag}" alt="Spark UI DAG RDD">
  <div class="caption">Figure 7 . Spark UI : exécution des 2 Stages du job RDD reduceByKey</div>
</div>

<!-- ==================== PARTIE 3 ==================== -->
<div class="part-cover" id="sec_p3">
  <h1>Partie 3 : Spark SQL, DataFrames et optimisation Catalyst</h1>
</div>

<h2 id="sec_p3_1">3.1. Lecture avec schéma explicite et requêtes SQL</h2>
<p>
  Dans <code>scripts/part3_spark_sql.py</code>, le chargement utilise un schéma explicite <code>ORDERS_SCHEMA</code>
  (<code>StructType</code>, <code>inferSchema=False</code>), évitant une double passe sur le fichier JSON. Le calcul du CA
  via l'API DataFrame (<code>6,433 s</code> sur ce run) et via Spark SQL (<code>createOrReplaceTempView("orders")</code>)
  reproduit au centime près les agrégats obtenus avec les RDD.
</p>

<h2 id="sec_p3_2">3.2. Jointure Commandes ↔ Restaurants et partitionnement Silver Parquet</h2>
<table class="data">
  <thead><tr><th>Ville</th><th>Catégorie</th><th class="num">Commandes</th><th class="num">CA Total (MAD)</th><th class="num">Panier moyen (MAD)</th></tr></thead>
  <tbody>{cat_rows_html}</tbody>
</table>
<p>
  Après nettoyage, les données enrichies sont écrites en <strong>Parquet compressé (Snappy)</strong> dans
  <code>lake/silver/orders_history/</code>, partitionné physiquement par <code>city</code> afin d'activer le
  <em>Partition Pruning</em> lors des lectures ciblées.
</p>

<h2 id="sec_p3_3">3.3. Comparaison UDF Python vs expressions natives when/otherwise</h2>
<p>
  Pour classer <code>distance_km</code> en <code>court</code> (&lt; 2 km), <code>moyen</code> (2–5 km) et <code>long</code> (&gt; 5 km),
  l'expression native <code>F.when().otherwise()</code> s'exécute directement dans la JVM via <strong>Tungsten</strong>
  (<code>WholeStageCodegen</code>), évitant la sérialisation binaire JVM ↔ Python (<em>Pickling</em>) imposée par une UDF.
  Résultats mesurés : <strong>0,642 s</strong> (native) contre <strong>3,604 s</strong> (UDF) dans le run complet (<strong>x5,62</strong>),
  et jusqu'à <strong>0,376 s</strong> contre <strong>3,040 s</strong> (<strong>x8,09</strong>) en exécution notebook isolée.
</p>

<div class="figure" id="fig_8">
  <img src="{f6_udf}" alt="UDF vs Native">
  <div class="caption">Figure 8 . Benchmark UDF Python vs expression native when/otherwise (x5,62 à x8,09)</div>
</div>

<h2 id="sec_p3_4">3.4. Analyse de explain(True) et comparaison RDD / DataFrame / Dataset</h2>
<ul>
  <li><strong>Plan Logique Analysé :</strong> conserve encore les 14 colonnes des deux sources avant optimisation.</li>
  <li><strong>Plan Logique Optimisé (Catalyst) :</strong> applique le <em>Column Pruning</em> (ne garde que 4 colonnes d'<code>orders</code> et 2 de <code>restaurants</code>) et le <em>Predicate Pushdown</em> (<code>status = 'DELIVERED'</code> + <code>isnotnull(restaurant_id)</code> poussés au scan JSON).</li>
  <li><strong>Plan Physique :</strong> sélectionne automatiquement un <code>BroadcastHashJoin</code> (<code>restaurants.json</code> pèse ~29 Ko &lt; 10 Mo), diffusant le référentiel à chaque Executor pour supprimer tout Shuffle des 50 000 commandes.</li>
</ul>

<table class="data">
  <thead><tr><th>Critère</th><th>RDD (SparkCore)</th><th>DataFrame (Spark SQL)</th><th>Dataset (Scala/Java)</th></tr></thead>
  <tbody>
    <tr><td>Abstraction</td><td>Collections distribuées d'objets</td><td>Table relationnelle typée par schéma</td><td><code>Dataset[T]</code> fortement typé</td></tr>
    <tr><td>Optimisation</td><td>Manuelle (ordre <code>filter</code>/<code>map</code>)</td><td>Catalyst + Tungsten off-heap</td><td>Catalyst + Encoders spécialisés</td></tr>
    <tr><td>Typage</td><td>Runtime (PySpark)</td><td>Schéma validé au runtime</td><td>Vérifié à la compilation (Scala/Java)</td></tr>
    <tr><td>Temps mesuré (CA ville)</td><td>19,097 s</td><td>6,433 s (DataFrame)</td><td>Équivalent DataFrame en JVM</td></tr>
  </tbody>
</table>

<div class="figure" id="fig_9">
  <img src="{f7_explain}" alt="explain True">
  <div class="caption">Figure 9 . Sortie explain(True) : plans logiques et plan physique BroadcastHashJoin</div>
</div>
<div class="figure" id="fig_10">
  <img src="{f8_sql_dag}" alt="DAG SQL BroadcastHashJoin">
  <div class="caption">Figure 10 . Spark UI : plan SQL avec BroadcastHashJoin et Adaptive Query Execution</div>
</div>
<div class="figure" id="fig_11">
  <img src="{f9_lake}" alt="MinIO Parquet">
  <div class="caption">Figure 11 . Contenu Parquet partitionné par ville dans lake/silver/orders_history</div>
</div>

<!-- ==================== PARTIE 4 ==================== -->
<div class="part-cover" id="sec_p4">
  <h1>Partie 4 : Traitement temps réel avec Kafka et Structured Streaming</h1>
</div>

<h2 id="sec_p4_1">4.1. Ingestion Kafka (KRaft, 3 partitions) et modèle Table infinie</h2>
<p>
  Le générateur <code>producer.py --mode kafka --rate 20</code> injecte des événements JSON dans le topic Kafka
  <code>orders</code> (3 partitions). <strong>Spark Structured Streaming</strong> modélise ce flux continu comme une
  <em>table infinie</em> (<code>Source → Transformation → Sink</code>) : le script <code>scripts/part4_structured_streaming.py</code>
  désérialise <code>value</code> avec <code>from_json(..., ORDERS_SCHEMA)</code>, alimente en parallèle un sink console
  <code>append</code>, la couche Bronze JSON (<code>lake/bronze/orders_raw/</code> à <strong>84,17 rows/s</strong> sur 1 200 messages)
  et une agrégation par <code>(city, status)</code> en mode <code>complete</code>.
</p>

<h2 id="sec_p4_2">4.2. Triggers micro-batch vs continu et modes de sortie</h2>
<ul>
  <li><strong>Micro-batch (<code>processingTime</code>) :</strong> traite le flux par lots périodiques (latence ~sec), supporte fenêtres, jointures et garantit l'<strong>exactly-once</strong>.</li>
  <li><strong>Traitement continu (<code>continuous</code>) :</strong> tâches longues (~1 ms de latence), sans agrégations complexes, limité à l'<strong>at-least-once</strong>.</li>
  <li><strong>Modes de sortie :</strong> <code>append</code> (nouvelles lignes définitives uniquement), <code>update</code> (lignes modifiées), <code>complete</code> (table d'agrégation entière réécrite à chaque lot).</li>
</ul>

<h2 id="sec_p4_3">4.3. Watermark 10 min et comportement sur retard de 15 min</h2>
<p>
  L'opérateur <code>withWatermark("event_time", "10 minutes")</code> borne l'état conservé en mémoire. Si l'horloge maximale
  observée est <code>12:00:00</code>, le seuil vaut <code>11:50:00</code> : l'événement test <code>ORD-LATE-15MIN</code>
  daté de <code>11:45:00</code> (15 minutes de retard) est automatiquement rejeté (<code>numRowsDroppedByWatermark</code>).
</p>

<div class="figure" id="fig_12">
  <svg viewBox="0 0 760 115" xmlns="http://www.w3.org/2000/svg" style="width:100%; height:auto;">
    <rect width="760" height="115" fill="#fff"/>
    <line x1="55" y1="62" x2="705" y2="62" stroke="#334155" stroke-width="2.5"/>
    <circle cx="145" cy="62" r="7" fill="#ef4444"/><text x="145" y="42" text-anchor="middle" font-family="Segoe UI" font-size="10" font-weight="700" fill="#dc2626">11:45:00 (ORD-LATE-15MIN)</text><text x="145" y="88" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#dc2626">❌ REJETÉ (&lt; Watermark)</text>
    <line x1="360" y1="24" x2="360" y2="98" stroke="#d97706" stroke-width="2" stroke-dasharray="5,3"/><text x="360" y="18" text-anchor="middle" font-family="Segoe UI" font-size="10" font-weight="700" fill="#b45309">Watermark = T_max - 10 min (11:50:00)</text>
    <circle cx="585" cy="62" r="7" fill="#10b981"/><text x="585" y="42" text-anchor="middle" font-family="Segoe UI" font-size="10" font-weight="700" fill="#065f46">12:00:00 (T_max observé)</text><text x="585" y="88" text-anchor="middle" font-family="Segoe UI" font-size="9.5" fill="#065f46">✅ Fenêtre ouverte [11:50 – 12:00]</text>
  </svg>
  <div class="caption">Figure 12 . Mécanisme du Watermark (10 min) et rejet d'un événement en retard de 15 min</div>
</div>
<div class="figure" id="fig_13">
  <img src="{f10_p4}" alt="Partie 4 Streaming">
  <div class="caption">Figure 13 . Exécution Structured Streaming Partie 4 sur le topic Kafka orders</div>
</div>

<!-- ==================== PARTIE 5 ==================== -->
<div class="part-cover" id="sec_p5">
  <h1>Partie 5 : Pipeline de production Spark–Kafka et Delta Lake</h1>
</div>

<h2 id="sec_p5_1">5.1. Dédoublonnage, enrichissement Stream-Static et couche Silver</h2>
<p>
  Le pipeline <code>scripts/part5_production_pipeline.py</code> applique <code>withWatermark("event_time", "10 minutes")</code>
  suivi de <code>dropDuplicates(["order_id", "status"])</code> afin de supprimer les doublons (~2 %) tout en bornant
  le <em>State Store</em> : sur <strong>1 200 messages</strong> consommés, <strong>1 172 événements uniques</strong> sont
  enrichis par jointure <code>broadcast</code> avec <code>restaurants.json</code> et écrits en Silver Parquet
  (<code>lake/silver/orders_clean/</code>, partitionné par <code>city</code> et <code>date</code>).
</p>

<h2 id="sec_p5_2">5.2. Fenêtres Tumbling, Sliding et Session</h2>
<ul>
  <li><strong>Tumbling 10 min :</strong> tranches disjointes calculant <code>nb_commandes</code>, <code>nb_livrees</code> et <code>ca_mad</code> par ville vers Gold Delta Lake.</li>
  <li><strong>Sliding 10 min / pas 5 min :</strong> fenêtres glissantes lissant le suivi du taux d'annulation par ville.</li>
  <li><strong>Session (inactivité 5 min) :</strong> fenêtre dynamique par <code>courier_id</code> en mode <code>append</code> mesurant la durée active de chaque tournée livreur.</li>
</ul>

<div class="figure" id="fig_14">
  <svg viewBox="0 0 780 155" xmlns="http://www.w3.org/2000/svg" style="width:100%; height:auto;">
    <rect width="780" height="155" fill="#fff"/>
    <text x="20" y="28" font-family="Segoe UI" font-size="10.5" font-weight="700" fill="#1e3a8a">Tumbling (10 min fixes)</text>
    <rect x="210" y="13" width="160" height="24" rx="4" fill="#dbeafe" stroke="#2563eb"/><text x="290" y="29" text-anchor="middle" font-family="Segoe UI" font-size="9.5">17:10 – 17:20</text>
    <rect x="372" y="13" width="160" height="24" rx="4" fill="#dbeafe" stroke="#2563eb"/><text x="452" y="29" text-anchor="middle" font-family="Segoe UI" font-size="9.5">17:20 – 17:30</text>
    <rect x="534" y="13" width="160" height="24" rx="4" fill="#dbeafe" stroke="#2563eb"/><text x="614" y="29" text-anchor="middle" font-family="Segoe UI" font-size="9.5">17:30 – 17:40</text>

    <text x="20" y="72" font-family="Segoe UI" font-size="10.5" font-weight="700" fill="#92400e">Sliding (10 min / 5 min)</text>
    <rect x="210" y="52" width="160" height="18" rx="4" fill="#fef3c7" stroke="#d97706"/><text x="290" y="65" text-anchor="middle" font-family="Segoe UI" font-size="8.5">17:10 – 17:20</text>
    <rect x="290" y="73" width="160" height="18" rx="4" fill="#fde68a" stroke="#d97706"/><text x="370" y="86" text-anchor="middle" font-family="Segoe UI" font-size="8.5">17:15 – 17:25</text>
    <rect x="370" y="52" width="160" height="18" rx="4" fill="#fef3c7" stroke="#d97706"/><text x="450" y="65" text-anchor="middle" font-family="Segoe UI" font-size="8.5">17:20 – 17:30</text>

    <text x="20" y="126" font-family="Segoe UI" font-size="10.5" font-weight="700" fill="#065f46">Session (timeout 5 min)</text>
    <rect x="210" y="110" width="195" height="24" rx="12" fill="#d1fae5" stroke="#059669"/><text x="307" y="126" text-anchor="middle" font-family="Segoe UI" font-size="9">Livreur #1 : Session active</text>
    <text x="448" y="126" text-anchor="middle" font-family="Segoe UI" font-size="8.5" fill="#64748b">&gt; 5m pause</text>
    <rect x="490" y="110" width="150" height="24" rx="12" fill="#d1fae5" stroke="#059669"/><text x="565" y="126" text-anchor="middle" font-family="Segoe UI" font-size="9">Session suivante</text>
  </svg>
  <div class="caption">Figure 14 . Architecture Médaillon et comparaison des fenêtres Tumbling, Sliding et Session</div>
</div>

<h2 id="sec_p5_3">5.3. Table Gold Delta Lake, DESCRIBE HISTORY et stockage MinIO</h2>
<table class="data">
  <thead><tr><th>Fenêtre (UTC)</th><th>Ville</th><th class="num">Commandes</th><th class="num">Livrées</th><th class="num">CA Gold (MAD)</th></tr></thead>
  <tbody>{gold_rows_html}</tbody>
</table>

<div class="figure" id="fig_15">
  <img src="{f11_p5_gold}" alt="Delta Gold History Offsets">
  <div class="caption">Figure 15 . Table Gold Delta Lake (12 KPI), DESCRIBE HISTORY et preuve d'offsets Kafka</div>
</div>
<div class="figure" id="fig_16">
  <img src="{f12_minio_live}" alt="MinIO Live">
  <div class="caption">Figure 16 . Console MinIO Live : couches bronze, silver, gold et checkpoints</div>
</div>
<div class="figure" id="fig_17">
  <img src="{f13_minio_gold}" alt="MinIO Gold Live">
  <div class="caption">Figure 17 . Console MinIO Live : table Delta kpi_city_10min et exports graph_analysis</div>
</div>

<h2 id="sec_p5_4">5.4. Tolérance aux pannes, checkpoints et garantie exactly-once</h2>
<p>
  Après arrêt volontaire du job à 1 200 événements et injection de 200 nouveaux messages, le redémarrage sans réinitialisation
  a repris exactement dans <code>lake/checkpoints/part5_silver_clean/offsets/</code> (de <code>1 200</code> à
  <code>1 400</code> offsets). Spark gérant son propre Write-Ahead Log sur disque plutôt que <code>__consumer_offsets</code>,
  <code>kafka-consumer-groups.sh</code> reste vide. L'<strong>exactly-once</strong> repose sur le triptyque :
  <em>Source rejouable (Kafka) + Checkpoint Spark + Sink ACID idempotent (Delta Lake <code>_delta_log/</code>)</em> — garantie
  impossible avec un sink <code>console</code> non transactionnel.
</p>

<!-- ==================== PARTIE 6 ==================== -->
<div class="part-cover" id="sec_p6">
  <h1>Partie 6 : Analyse de graphes Multi-Tenant (GraphFrames et GraphX)</h1>
</div>

<h2 id="sec_p6_1">6.1. Modèle de graphe RBAC sans collision d'identifiants</h2>
<p>
  Le graphe modélise les relations d'accès de <strong>3 tenants</strong> (<code>T-ATLAS</code>, <code>T-MEDINA</code>,
  <code>T-OCEAN</code>) sous forme de <strong>93 sommets</strong> (20 utilisateurs, 5 rôles, 6 ressources par tenant) et
  <strong>234 arêtes</strong> (<code>HAS_ROLE</code>, <code>CAN_ACCESS</code>, <code>ACCESSED</code>). Chaque sommet reçoit
  un <code>id</code> préfixé par son tenant (<code>T-ATLAS:U-001</code>) et un entier unique <code>vertex_id: Long</code>
  exigé par GraphX (Spark <code>3.5.1</code>, Scala <code>2.12</code>, GraphFrames <code>0.8.3-spark3.5-s_2.12</code>).
</p>

<div class="figure" id="fig_18">
  <svg viewBox="0 0 760 118" xmlns="http://www.w3.org/2000/svg" style="width:100%; height:auto;">
    <rect width="760" height="118" fill="#fff"/>
    <circle cx="120" cy="58" r="24" fill="#dbeafe" stroke="#2563eb" stroke-width="2"/><text x="120" y="62" text-anchor="middle" font-family="Segoe UI" font-size="10" font-weight="700" fill="#1e3a8a">User</text>
    <path d="M144 58 L334 58" stroke="#475569" stroke-width="1.8"/><text x="239" y="50" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700" fill="#334155">HAS_ROLE</text>
    <circle cx="360" cy="58" r="24" fill="#fef3c7" stroke="#d97706" stroke-width="2"/><text x="360" y="62" text-anchor="middle" font-family="Segoe UI" font-size="10" font-weight="700" fill="#92400e">Role</text>
    <path d="M384 58 L574 58" stroke="#475569" stroke-width="1.8"/><text x="479" y="50" text-anchor="middle" font-family="Segoe UI" font-size="9.5" font-weight="700" fill="#334155">CAN_ACCESS</text>
    <circle cx="600" cy="58" r="24" fill="#d1fae5" stroke="#059669" stroke-width="2"/><text x="600" y="62" text-anchor="middle" font-family="Segoe UI" font-size="10" font-weight="700" fill="#065f46">Resource</text>
    <path d="M140 76 Q360 112 580 76" stroke="#dc2626" stroke-width="1.8" stroke-dasharray="4,3" fill="none"/>
    <text x="360" y="109" text-anchor="middle" font-family="Segoe UI" font-size="9" font-weight="700" fill="#dc2626">ACCESSED (si src_tenant != dst_tenant → Violation inter-tenant !)</text>
  </svg>
  <div class="caption">Figure 18 . Modèle de graphe multi-tenant (93 sommets, 234 arêtes, 3 tenants)</div>
</div>

<h2 id="sec_p6_2">6.2. Motifs déclaratifs et détection d'anomalies avec GraphFrames</h2>
<p>
  La requête de motif <code>g.find("(u)-[e1]-&gt;(r); (r)-[e2]-&gt;(res)")</code> extrait <strong>200 chaînes d'accès</strong>
  en PySpark (<code>39,241 s</code> avec exports Parquet). Nos seuils explicites (<code>&gt; 3</code> rôles/user,
  <code>&gt; 3</code> rôles/ressource sensible, <code>0</code> lien cross-tenant toléré) isolent <strong>4 anomalies</strong> :
</p>
<table class="data">
  <thead><tr><th>Tenant</th><th>Entité</th><th>Type d'anomalie</th><th class="num">Valeur</th><th>Motif détecté</th></tr></thead>
  <tbody>{anom_rows_html}</tbody>
</table>

<h2 id="sec_p6_3">6.3. GraphX en Scala, comparaison de degrés et PageRank</h2>
<p>
  Le script Scala <code>scripts/part6_graphx.scala</code> s'exécute en <strong>19,281 s</strong> (~<strong>2x plus rapide</strong>
  que PySpark GraphFrames). La vérification croisée confirme <strong>0 divergence de degré</strong> sur l'ensemble des
  93 sommets. <code>connectedComponents()</code> atteste d'<strong>1 composante connexe par tenant</strong> après isolation
  du lien illicite, et <code>pageRank(0.001)</code> place <code>T-OCEAN:RES-DASHBOARD</code> (5,7347) et
  <code>T-MEDINA:RES-EXPORTS</code> (3,3589) en tête.
</p>

<h2 id="sec_p6_4">6.4. Limites d'interprétation et visualisation du sous-graphe</h2>
<p>
  <strong>Limite méthodologique :</strong> un degré ou PageRank élevé sur une ressource publique interne comme
  <code>RES-DASHBOARD</code> reflète simplement son partage normal entre tous les rôles, et non une compromission.
  L'alerte doit donc croiser centralité, niveau de sensibilité (<code>high</code>/<code>critical</code>) et tenant cible.
</p>

<div class="figure" id="fig_19">
  <img src="{f14_p6_term}" alt="GraphFrames vs GraphX">
  <div class="caption">Figure 19 . Résultats GraphFrames (motifs + 4 anomalies) et GraphX Scala (0 divergence)</div>
</div>
<div class="figure" id="fig_20">
  <img src="{f15_p6_graph}" alt="Sous-graphe T-ATLAS">
  <div class="caption">Figure 20 . Visualisation du sous-graphe RBAC T-ATLAS et violation inter-tenant</div>
</div>

<!-- ==================== PARTIE 7 ==================== -->
<div class="part-cover" id="sec_p7">
  <h1>Partie 7 : Plateforme Web OrderMesh SaaS et bilan technique</h1>
</div>

<h2 id="sec_p7_1">7.1. Architecture applicative modulaire et API REST</h2>
<p>
  Afin d'exploiter concrètement les résultats du Data Lake et du moteur de graphes sans relancer Spark à chaque clic,
  nous avons conçu la plateforme web modulaire <strong>OrderMesh SaaS</strong> structurée autour d'un backend Python
  découplé (<code>app/run.py</code>, <code>app/backend/{{config,store,kafka_bridge,router}}.py</code>) et d'un frontend
  ES modules hors-ligne (<code>app/frontend/{{index.html,css/app.css,js/...}}</code>), inspiré d'une ergonomie de cockpit
  analytique (navigation <em>Pilotage</em> / <em>Analyse &amp; Suivi</em>, chronologie interactive et Mode Soutenance guidé) :
</p>
<table class="data">
  <thead><tr><th>Point d'accès REST</th><th>Rôle fonctionnel</th></tr></thead>
  <tbody>
    <tr><td><code>GET /api/overview</code></td><td>Consolidation KPI Batch (50k), Streaming Silver, fenêtres Gold 10 min et benchmarks</td></tr>
    <tr><td><code>GET /api/restaurants</code></td><td>Catalogue des 200 restaurants filtrable par ville, catégorie et volume de commandes</td></tr>
    <tr><td><code>GET /api/graph?tenant=...</code></td><td>Topologie RBAC <code>User → Role → Resource</code>, degrés et fuites cross-tenant</td></tr>
    <tr><td><code>GET /api/alerts · POST /api/alerts/decision</code></td><td>Anomalies GraphFrames et actions opérateur (blocage/révocation avec traçabilité)</td></tr>
    <tr><td><code>POST /api/simulations/order</code></td><td>Injection d'une commande unitaire ou simulation d'un afflux (<em>surge</em>) temps réel</td></tr>
    <tr><td><code>GET /api/logs · GET /api/pipeline/health</code></td><td>Journal d'audit, santé des services, fichiers Médaillon et historique Delta Lake</td></tr>
  </tbody>
</table>

<div class="figure" id="fig_21">
  <img src="{f16_login}" alt="Plateforme Login">
  <div class="caption">Figure 21 . Plateforme OrderMesh SaaS : écran de connexion multi-profil</div>
</div>

<h2 id="sec_p7_2">7.2. Supervision temps réel : carte, restaurants, alertes et graphe RBAC</h2>
<p>
  L'onglet <strong>Exploitation</strong> cartographie les <strong>200 restaurants</strong> sur leurs coordonnées GPS réelles
  dans les 6 villes marocaines, affiche à droite le panneau des <strong>Priorités</strong> (établissements les plus chargés)
  et en bas une <strong>Chronologie interactive</strong> sur 24 tranches horaires. L'onglet <strong>Restaurants &amp; Flux</strong>
  combine le catalogue filtrable avec une console d'injection d'afflux temps réel. L'onglet <strong>Réseau RBAC</strong>
  confronte GraphFrames et GraphX avec mise en rouge de la fuite cross-tenant <code>T-ATLAS:U-007 → T-MEDINA:RES-BILLING</code>,
  tandis que <strong>Remédiation</strong> laisse l'opérateur bloquer ou révoquer les accès suspects.
</p>

<div class="figure" id="fig_22">
  <img src="{f17_overview}" alt="Plateforme Exploitation">
  <div class="caption">Figure 22 . Exploitation : carte GPS des 200 restaurants, priorités et chronologie interactive</div>
</div>
<div class="figure" id="fig_23">
  <img src="{f18_rest}" alt="Plateforme Restaurants et Flux">
  <div class="caption">Figure 23 . Catalogue des 200 restaurants et console de simulation d'afflux</div>
</div>
<div class="figure" id="fig_24">
  <img src="{f19_alerts}" alt="Plateforme Remediation">
  <div class="caption">Figure 24 . Onglet Remédiation : alertes RBAC et isolation multi-tenant</div>
</div>
<div class="figure" id="fig_25">
  <img src="{f20_graph}" alt="Plateforme Reseau RBAC">
  <div class="caption">Figure 25 . Réseau RBAC : comparateur GraphFrames vs GraphX (0 divergence)</div>
</div>

<h2 id="sec_p7_3">7.3. Simulation d'afflux, santé du pipeline et traçabilité</h2>
<p>
  La section <em>Analyse &amp; Suivi</em> regroupe les onglets <strong>Scénarios</strong> (rejet hors watermark à 15 min,
  gain <code>when/otherwise</code>, reprise exactly-once, isolation) et <strong>Supervision</strong> (santé Docker, couches
  Médaillon, <code>DESCRIBE HISTORY</code> Delta Lake et journal d'audit). Enfin, le <strong>Mode Soutenance</strong> offre un
  parcours guidé en 6 étapes directement dans l'interface.
</p>
<div class="figure" id="fig_26">
  <img src="{f21_ops}" alt="Plateforme Scenarios">
  <div class="caption">Figure 26 . Onglet Scénarios : retard 15 min, UDF vs native et cross-tenant</div>
</div>
<div class="figure" id="fig_27">
  <img src="{f22_health}" alt="Plateforme Supervision">
  <div class="caption">Figure 27 . Supervision du pipeline Data Lake, versions Delta Lake et journal d'audit</div>
</div>
<div class="figure" id="fig_28">
  <img src="{f23_sout}" alt="Plateforme Mode Soutenance">
  <div class="caption">Figure 28 . Mode Soutenance intégré : parcours guidé interactif (Étapes 1 à 6)</div>
</div>

<h2 id="sec_p7_4">7.4. Difficultés rencontrées et solutions apportées</h2>
<table class="data">
  <thead><tr><th>Difficulté technique rencontrée</th><th>Solution mise en œuvre</th></tr></thead>
  <tbody>
    <tr><td>Chemin Windows contenant un espace (<code>SaaS Multi-Tenant</code>) provoquant le crash des workers PySpark sur <code>createDataFrame</code></td><td>Sérialisation JSONL intermédiaire et chargement direct côté JVM via <code>spark.read.schema(...).json(...)</code></td></tr>
    <tr><td>Python 3.12 dépourvu de <code>distutils</code> (requis par <code>graphframes==0.6</code>)</td><td>Environnement virtuel dédié <code>.venv</code> avec ajout de <code>setuptools&gt;=69.0.0</code> dans <code>requirements.txt</code></td></tr>
    <tr><td><code>session_window</code> incompatible avec <code>outputMode("update")</code> en Structured Streaming</td><td>Passage en <code>outputMode("append")</code> associé au watermark de 10 min sur <code>event_time</code></td></tr>
    <tr><td>Images Docker Kafka/Jupyter obsolètes et anciens checkpoints bloquants</td><td>Migration vers <code>apache/kafka:3.7.1</code> et <code>quay.io/jupyter/pyspark-notebook:spark-3.5.0</code> + purge contrôlée avant run</td></tr>
    <tr><td>Synchronisation fiable de la couche Silver/Gold vers MinIO S3</td><td>Automatisation via <code>scripts/upload_to_minio_s3.py</code> (81+ objets vérifiés dans le bucket <code>lake</code>)</td></tr>
  </tbody>
</table>

<!-- ==================== CONCLUSION GENERALE ==================== -->
<div class="page-break" id="sec_concl">
  <h1 class="section-center-title">Conclusion générale</h1>
  <p>
    Ce projet a permis de concevoir, déployer et valider une plateforme Big Data complète pour un <strong>SaaS Multi-Tenant</strong>,
    couvrant l'ensemble du cycle de vie de la donnée. L'étude comparative entre <strong>SparkCore RDD</strong> et
    <strong>Spark SQL DataFrames</strong> a démontré sur 50 000 commandes le rôle décisif de l'optimiseur <strong>Catalyst</strong>,
    de <code>BroadcastHashJoin</code> et du moteur <strong>Tungsten</strong> (accélération de <code>x5,62</code> à <code>x8,09</code>
    face aux UDF Python).
  </p>
  <p>
    En temps réel, l'association de <strong>Kafka (KRaft)</strong> et de <strong>Spark Structured Streaming</strong>, adossée
    à l'architecture Médaillon (<strong>Bronze → Silver Parquet → Gold Delta Lake</strong> sur MinIO) et aux checkpoints WAL,
    garantit le traitement <em>exactly-once</em> et le rejet des événements hors watermark. L'analyse RBAC menée conjointement
    avec <strong>GraphFrames</strong> et <strong>GraphX (Scala)</strong> a confirmé l'isolation des trois tenants tout en
    neutralisant 4 anomalies critiques, dont une fuite inter-tenant, avec zéro divergence entre les deux moteurs (GraphX
    étant ~2x plus rapide). Enfin, la plateforme web <strong>OrderMesh SaaS</strong> concrétise ces résultats dans un
    outil d'aide à la décision opérationnelle.
  </p>
  <p><strong>Perspectives d'amélioration :</strong></p>
  <ul>
    <li>Intégrer un modèle prédictif de charge restaurant à 30 minutes avec <strong>Spark MLlib</strong> entraîné sur la table Gold Delta Lake.</li>
    <li>Déployer le cluster Spark et Kafka sur <strong>Kubernetes</strong> multi-nœuds avec auto-scaling des Executors.</li>
    <li>Connecter l'interface OrderMesh SaaS à un fournisseur d'identité <strong>Keycloak / OIDC</strong> par tenant avec WebSockets temps réel.</li>
  </ul>
</div>

</body>
</html>
"""


def main():
    out_html = ROOT / "results" / "rapport_final_saas.html"
    out_pdf = ROOT / "RAPPORT_FINAL_SaaS_MultiTenant.pdf"

    toc_pages = {
        "sec_lof": 2, "sec_toc": 3, "sec_intro": 4,
        "sec_p1": 5, "sec_p1_1": 5, "sec_p1_2": 5, "sec_p1_3": 5, "sec_p1_4": 6,
        "sec_p2": 8, "sec_p2_1": 8, "sec_p2_2": 8, "sec_p2_3": 8,
        "sec_p3": 10, "sec_p3_1": 10, "sec_p3_2": 10, "sec_p3_3": 10, "sec_p3_4": 11,
        "sec_p4": 14, "sec_p4_1": 14, "sec_p4_2": 14, "sec_p4_3": 14,
        "sec_p5": 16, "sec_p5_1": 16, "sec_p5_2": 16, "sec_p5_3": 16, "sec_p5_4": 18,
        "sec_p6": 19, "sec_p6_1": 19, "sec_p6_2": 19, "sec_p6_3": 19, "sec_p6_4": 19,
        "sec_p7": 21, "sec_p7_1": 21, "sec_p7_2": 22, "sec_p7_3": 23, "sec_p7_4": 25,
        "sec_concl": 26,
    }
    fig_pages = {
        "svg_arch": 5, "fig_2": 6, "fig_3": 6, "fig_4": 6,
        "fig_5": 9, "fig_6": 9, "fig_7": 9,
        "fig_8": 11, "fig_9": 12, "fig_10": 12, "fig_11": 13,
        "fig_12": 14, "fig_13": 15,
        "fig_14": 16, "fig_15": 17, "fig_16": 17, "fig_17": 18,
        "fig_18": 19, "fig_19": 20, "fig_20": 20,
        "fig_21": 21, "fig_22": 22, "fig_23": 22, "fig_24": 23,
        "fig_25": 23, "fig_26": 24, "fig_27": 24, "fig_28": 25,
    }

    out_html.write_text(build_html(toc_pages=toc_pages, fig_pages=fig_pages), encoding="utf-8")
    env = {k: v for k, v in os.environ.items() if "PROXY" not in k.upper()}
    subprocess.run(
        [
            EDGE_PATH,
            "--headless=new",
            "--disable-gpu",
            "--no-proxy-server",
            "--no-pdf-header-footer",
            f"--print-to-pdf={out_pdf}",
            out_html.as_uri(),
        ],
        check=True,
        env=env,
    )
    print(f"[OK] RAPPORT_FINAL_SaaS_MultiTenant.pdf généré ({out_pdf.stat().st_size // 1024} Ko)")


if __name__ == "__main__":
    main()
