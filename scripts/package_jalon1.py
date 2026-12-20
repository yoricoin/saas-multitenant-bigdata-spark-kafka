#!/usr/bin/env python3
"""
Assemble le dossier complet 'Jalon1_A_Envoyer/' contenant tout ce qui est demandé
pour le Jalon 1 (Parties 1, 2 et 3) :
  - docker-compose.yml
  - producer.py
  - README.md
  - RAPPORT_JALON1.md et RAPPORT_JALON1.pdf (avec toutes les captures intégrées !)
  - notebooks/Jalon1_Parties_1_2_3.ipynb (exécuté avec toutes les sorties)
  - scripts/ (part1_cluster_check.py, part2_rdd_batch.py, part3_spark_sql.py, init_cluster.sh)
  - captures/ (les 9 captures d'écran obligatoires en PNG haute résolution)
  - data/restaurants.json & échantillon de orders_history.jsonl
  - lake/silver/orders_history/ (les fichiers Parquet partitionnés par city)
  - results/ (part2_rdd_results.json, part3_sql_results.json, part3_explain_true.txt)
Et crée également l'archive prête à envoyer 'Jalon1_A_Envoyer.zip'.
"""

import base64
import os
import shutil
import subprocess
import zipfile
from pathlib import Path

EDGE_PATH = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
ROOT = Path(".").resolve()
TARGET_DIR = ROOT / "Jalon1_A_Envoyer"
CAPTURES_SRC = ROOT / "captures_jalon1"


def img_to_data_uri(img_path: Path) -> str:
    mime = "image/jpeg" if img_path.suffix.lower() in [".jpg", ".jpeg"] else "image/png"
    data = base64.b64encode(img_path.read_bytes()).decode("ascii")
    return f"data:{mime};base64,{data}"


def generate_pdf_report(pdf_path: Path):
    c1 = img_to_data_uri(CAPTURES_SRC / "01_Partie1_Spark_Master_UI_2_Workers.png")
    c2_bucket = img_to_data_uri(CAPTURES_SRC / "02_Partie1_MinIO_Bucket_Lake.png")
    c2_bronze = img_to_data_uri(CAPTURES_SRC / "02b_Partie2_MinIO_Bronze_History.png")
    c2_silver = img_to_data_uri(CAPTURES_SRC / "02_Partie1_3_MinIO_Bucket_Lake_Parquet_Silver.png")
    c3 = img_to_data_uri(CAPTURES_SRC / "03_Partie1_SparkSession_Output.png")
    c4 = img_to_data_uri(CAPTURES_SRC / "04_Partie2_RDD_Resultats_et_Lineage.png")
    c5 = img_to_data_uri(CAPTURES_SRC / "05_Partie2_Spark_UI_DAG_et_Stages.png")
    c6a = img_to_data_uri(CAPTURES_SRC / "06a_Partie3_Schemas_et_DataFrame_CA.png")
    c6 = img_to_data_uri(CAPTURES_SRC / "06_Partie3_SparkSQL_UDF_vs_Native.png")
    c7 = img_to_data_uri(CAPTURES_SRC / "07_Partie3_Sortie_explain_True.png")
    c7b = img_to_data_uri(CAPTURES_SRC / "07b_Partie3_PhysicalPlan_BroadcastHashJoin.png")
    c8_top = img_to_data_uri(CAPTURES_SRC / "08_Partie3_Spark_UI_DAG_BroadcastHashJoin.png")
    c8_mid1 = img_to_data_uri(CAPTURES_SRC / "08b_Partie3_Spark_UI_DAG_HashAggregate_Exchange.jpg")
    c8_mid2 = img_to_data_uri(CAPTURES_SRC / "08c_Partie3_Spark_UI_DAG_AQEShuffleRead.jpg")
    c8_bot = img_to_data_uri(CAPTURES_SRC / "08d_Partie3_Spark_UI_DAG_Sort_AdaptiveSparkPlan.png")

    html = f"""<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="UTF-8">
<title>Rapport Jalon 1 — Écosystème Big Data 2</title>
<style>
  @page {{ size: A4; margin: 14mm 15mm; }}
  body {{ font-family: "Segoe UI", Roboto, Arial, sans-serif; color: #1e293b; line-height: 1.48; font-size: 10.5pt; margin: 0; }}
  .cover-banner {{ background: linear-gradient(135deg, #0f172a, #1e3a8a); color: white; padding: 22px 26px; border-radius: 8px; margin-bottom: 18px; }}
  .cover-banner h1 {{ margin: 0 0 6px 0; font-size: 18pt; color: #ffffff; }}
  .cover-banner .sub {{ color: #93c5fd; font-size: 11pt; font-weight: 600; }}
  .cover-banner .meta {{ margin-top: 10px; font-size: 9.5pt; color: #e2e8f0; }}
  h2 {{ color: #1e3a8a; border-bottom: 2px solid #2563eb; padding-bottom: 4px; margin-top: 18px; margin-bottom: 10px; font-size: 13.5pt; page-break-after: avoid; }}
  h3 {{ color: #0f172a; margin-top: 12px; margin-bottom: 6px; font-size: 11.2pt; page-break-after: avoid; }}
  p, ul, ol {{ margin-top: 4px; margin-bottom: 8px; }}
  li {{ margin-bottom: 3px; }}
  table {{ width: 100%; border-collapse: collapse; margin: 10px 0; font-size: 9.5pt; page-break-inside: avoid; }}
  th {{ background: #eff6ff; color: #1e3a8a; border: 1px solid #bfdbfe; padding: 6px 8px; text-align: left; font-weight: 700; }}
  td {{ border: 1px solid #cbd5e1; padding: 5px 8px; }}
  tr:nth-child(even) {{ background: #f8fafc; }}
  .figure {{ margin: 10px 0 14px 0; text-align: center; page-break-inside: avoid; }}
  .figure img {{ max-width: 100%; border: 1px solid #cbd5e1; border-radius: 6px; box-shadow: 0 2px 6px rgba(0,0,0,0.08); }}
  .caption {{ font-size: 8.8pt; color: #475569; font-style: italic; margin-top: 4px; }}
  .box {{ background: #f8fafc; border-left: 4px solid #2563eb; padding: 8px 12px; margin: 8px 0; font-size: 9.8pt; page-break-inside: avoid; }}
  code {{ font-family: Consolas, monospace; background: #f1f5f9; padding: 1px 4px; border-radius: 3px; font-size: 9.2pt; color: #0f172a; }}
  .page-break {{ page-break-before: always; }}
</style>
</head>
<body>

  <div class="cover-banner">
    <div class="sub">Projet Écosystème Big Data 2 — 5ème année EMSI (2026–2027)</div>
    <h1>Plateforme Big Data pour un SaaS Multi-Tenant</h1>
    <div><strong>Livrable du Jalon 1 :</strong> Parties 1, 2 et 3 (Mise en place du Cluster, Traitement Batch SparkCore RDD, Spark SQL & DataFrames)</div>
    <div style="margin-top: 8px; font-size: 11pt; color: #fde047;"><strong>Réalisé par :</strong> AKAJJAJ TAHA &amp; SOULEIMANI MOHAMED RAYAN</div>
    <div class="meta">Stack technique : Apache Spark 3.5.1 • Apache Kafka 3.7 (KRaft) • MinIO (S3 Lakehouse Bronze/Silver/Gold) • PySpark 3.11 • Docker Compose</div>
  </div>

  <h2>1. Partie 1 : Mise en place du cluster et positionnement</h2>

  <h3>1.1 Rôle des composants Spark dans notre déploiement Docker Compose</h3>
  <ul>
    <li><strong>Driver (Programme Pilote)</strong> : Exécuté dans le conteneur <code>jupyter</code> (ou lors du <code>spark-submit</code>). Il instancie la <code>SparkSession</code>, construit le graphe logique et physique (DAG) via le <code>DAGScheduler</code>, découpe chaque étape en tâches (<em>Tasks</em>) via le <code>TaskScheduler</code> et collecte les résultats des actions (<code>collect()</code>, <code>takeOrdered()</code>).</li>
    <li><strong>SparkContext (<code>sc</code>)</strong> : Point d'entrée bas niveau encapsulé dans la <code>SparkSession</code>. Il maintient la connexion RPC avec le Master (<code>spark://spark-master:7077</code>), crée les RDD initiaux (<code>sc.textFile()</code>) et gère la diffusion des variables <em>Broadcast</em>.</li>
    <li><strong>Cluster Manager (Spark Standalone Master)</strong> : Hébergé dans <code>spark-master</code> (ports <code>7077</code> et Web UI <code>8080</code>). Il surveille les Workers actifs par <em>heartbeat</em> et alloue les cœurs CPU et la RAM aux applications.</li>
    <li><strong>Executors (sur <code>spark-worker-1</code> et <code>spark-worker-2</code>)</strong> : Processus JVM lancés sur chacun des deux Workers (2 cœurs et 2 Go RAM par Worker). Ils exécutent les tâches en parallèle sur les partitions, stockent les blocs en mémoire et écrivent les fichiers Parquet dans MinIO (<code>lake/silver/</code>).</li>
  </ul>

  <h3>1.2 Deux limites de MapReduce / Hadoop corrigées par Apache Spark dans ce projet</h3>
  <ol>
    <li><strong>Élimination des E/S disque systématiques entre étapes (Traitement In-Memory & DAG)</strong> : MapReduce impose d'écrire chaque résultat intermédiaire sur disque (HDFS) entre deux jobs Map-Reduce. Dans notre projet, Spark enchaîne en mémoire (<em>pipelining</em>) la lecture JSON, le filtrage <code>DELIVERED</code>, les agrégations par ville et les jointures en un seul DAG optimisé, réduisant la latence d'un facteur 10 à 100.</li>
    <li><strong>Moteur unifié Batch + SQL + Streaming + Graphes</strong> : MapReduce ne gère que le batch. Pour notre SaaS multi-tenant, Spark unifie sous la même API l'analyse historique batch (Parties 2–3), l'optimiseur relationnel Catalyst (Partie 3), le streaming temps réel depuis Kafka (Parties 4–5) et l'analyse de graphes GraphX/GraphFrames (Partie 6).</li>
  </ol>

  <div class="figure">
    <img src="{c1}" alt="Spark Master UI avec 2 Workers actifs" style="max-height: 230px;" />
    <div class="caption">Figure 1.1 — Interface Spark Master UI (port 8080) affichant les 2 Workers actifs (ALIVE).</div>
  </div>

  <div class="figure">
    <img src="{c2_bucket}" alt="Console MinIO Bucket lake" style="max-height: 215px;" />
    <div class="caption">Figure 1.2 — Console MinIO (port 9001) affichant le bucket lake (couches bronze et silver).</div>
  </div>

  <div class="figure">
    <img src="{c3}" alt="Sortie SparkSession Partie 1" style="max-height: 155px;" />
    <div class="caption">Figure 1.3 — Connexion de la SparkSession : affichage de la version Spark (3.5.1), du master, de l'appName et de sc.defaultParallelism.</div>
  </div>

  <div class="page-break"></div>

  <h2>2. Partie 2 : Traitement batch avec SparkCore (RDD)</h2>

  <h3>2.1 Résultats sur l'historique de 50 000 commandes (<code>orders_history.jsonl</code>)</h3>
  <p>Le générateur <code>producer.py --mode file --n 50000</code> produit <strong>50 000 événements</strong> (~5 % en retard, ~2 % de doublons). Après chargement avec <code>sc.textFile()</code>, parsing JSON (<code>json.loads</code>) et filtrage <code>status == 'DELIVERED'</code>, on obtient <strong>25 006 commandes livrées (50,01 %)</strong>. Le chiffre d'affaires (CA) et le panier moyen sont calculés en un seul passage via <code>map(lambda o: (o["city"], (o["amount_mad"], 1)))</code> suivi de <code>reduceByKey</code> :</p>

  <table>
    <thead>
      <tr>
        <th>Ville</th>
        <th>Nombre de Commandes (DELIVERED)</th>
        <th>Chiffre d'Affaires Total (MAD)</th>
        <th>Panier Moyen (MAD)</th>
      </tr>
    </thead>
    <tbody>
      <tr><td><strong>Fès</strong></td><td>5 308</td><td>1 481 047,18 MAD</td><td>279,02 MAD</td></tr>
      <tr><td><strong>Marrakech</strong></td><td>4 964</td><td>1 377 909,40 MAD</td><td>277,58 MAD</td></tr>
      <tr><td><strong>Rabat</strong></td><td>4 372</td><td>1 214 752,16 MAD</td><td>277,85 MAD</td></tr>
      <tr><td><strong>Tanger</strong></td><td>3 785</td><td>1 059 959,36 MAD</td><td>280,04 MAD</td></tr>
      <tr><td><strong>Agadir</strong></td><td>3 479</td><td>957 618,99 MAD</td><td>275,26 MAD</td></tr>
      <tr><td><strong>Casablanca</strong></td><td>3 098</td><td>862 813,33 MAD</td><td>278,51 MAD</td></tr>
    </tbody>
  </table>

  <p><strong>Top 5 des restaurants par nombre de commandes livrées (<code>takeOrdered(5, key=lambda x: -x[1])</code>) :</strong>
  <code>#1 R-145</code> (159 livraisons), <code>#2 R-180</code> (153), <code>#3 R-064</code> (151), <code>#4 R-094</code> (147), <code>#5 R-113</code> (147).</p>

  <div class="figure">
    <img src="{c2_bronze}" alt="MinIO Bronze History" style="max-height: 220px;" />
    <div class="caption">Figure 2.1 — Fichier orders_history.jsonl (50 000 commandes, 11.8 MiB) copié dans lake/bronze/history/ sur MinIO.</div>
  </div>

  <div class="figure">
    <img src="{c4}" alt="Résultats RDD et Lineage toDebugString" style="max-height: 310px;" />
    <div class="caption">Figure 2.2 — Exécution de la Partie 2 (RDD) : CA et panier moyen par ville, Top 5 des restaurants et lineage toDebugString().</div>
  </div>

  <h3>2.2 Analyse du DAG, des Stages, du Shuffle de <code>reduceByKey</code> et de la tolérance aux pannes</h3>
  <ul>
    <li><strong>Transformations (Lazy) vs Actions (Eager)</strong> : <code>textFile</code>, <code>map</code>, <code>filter</code>, <code>reduceByKey</code> et <code>mapValues</code> sont des transformations paresseuses qui construisent le graphe de lignage sans exécution immédiate. <code>count()</code>, <code>collect()</code> et <code>takeOrdered()</code> sont des actions qui déclenchent l'exécution d'un Job.</li>
    <li><strong>Découpage en 2 Stages et Shuffle</strong> : Les transformations <code>map</code> et <code>filter</code> sont à dépendance étroite (<em>Narrow Dependency</em>) et s'exécutent dans le <strong>Stage 2 (ShuffleMapStage)</strong>. L'opérateur <code>reduceByKey</code> nécessite de regrouper toutes les commandes d'une même ville sur un même exécuteur (<em>Wide Dependency</em>), ce qui crée une frontière de <strong>Shuffle</strong> vers le <strong>Stage 3 (ResultStage)</strong>. Contrairement à <code>groupByKey</code>, <code>reduceByKey</code> effectue une <strong>pré-agrégation locale (Map-Side Combine)</strong> avant le transfert réseau : seuls 6 tuples par partition (1,4 KiB au total) sont échangés lors du Shuffle.</li>
    <li><strong>Tolérance aux pannes par le Lineage</strong> : Les RDD étant immuables, le graphe <code>toDebugString()</code> mémorise la chaîne exacte de transformations depuis <code>HadoopRDD[0]</code>. Si un Worker tombe en panne, Spark recalcule uniquement les partitions perdues en rejouant ce lineage, sans nécessiter de réplication coûteuse en mémoire.</li>
  </ul>

  <div class="figure">
    <img src="{c5}" alt="DAG et Stages Spark UI Partie 2" style="max-height: 295px;" />
    <div class="caption">Figure 2.3 — Capture du DAG et des 2 Stages dans Spark UI (port 4040) montrant le Shuffle provoqué par reduceByKey.</div>
  </div>

  <div class="page-break"></div>

  <h2>3. Partie 3 : Spark SQL et DataFrames</h2>

  <h3>3.1 Schéma explicite (<code>StructType</code>), Jointure et Comparaison UDF vs <code>when/otherwise</code></h3>
  <p>Les fichiers <code>orders_history.jsonl</code> et <code>restaurants.json</code> (200 restaurants) sont lus avec un <code>StructType</code> explicite sans inférence. Le calcul du CA par ville en API DataFrame (<strong>4,699 s</strong>) et en Spark SQL (<code>createOrReplaceTempView</code> + <code>spark.sql</code>) confirme à l'identique les résultats de la Partie 2.</p>

  <div class="box">
    <strong>Pourquoi la version sans UDF (<code>when/otherwise</code>) est-elle 8,09× plus performante que l'UDF Python ?</strong><br/>
    • Avec l'<strong>UDF Python (3,040 s)</strong> : la JVM Spark doit sérialiser chaque ligne hors de la mémoire Tungsten, l'envoyer par socket local à un sous-processus Python (<em>pickling</em>), évaluer la fonction en Python interprété puis désérialiser le résultat vers la JVM, tout en empêchant l'optimiseur Catalyst d'inspecter le code.<br/>
    • Avec <strong><code>F.when().otherwise()</code> (0,376 s, soit ×8,09 plus rapide)</strong> : l'expression est compilée directement en bytecode Java natif par <strong>Tungsten (Whole-Stage CodeGen)</strong> et s'exécute à 100 % dans la JVM sur les structures binaires <code>UnsafeRow</code>.
  </div>

  <div class="figure">
    <img src="{c6a}" alt="Schémas StructType et CA par ville DataFrame" style="max-height: 225px;" />
    <div class="caption">Figure 3.1a — Partie 3 : Chargement des schémas explicites (StructType sans inférence) et calcul du CA par ville avec l'API DataFrame.</div>
  </div>

  <div class="figure">
    <img src="{c6}" alt="Résultats Spark SQL et Benchmark UDF vs Native" style="max-height: 245px;" />
    <div class="caption">Figure 3.1b — Partie 3 : CA par ville (Spark SQL), jointure CA par catégorie/ville et benchmark UDF vs when/otherwise.</div>
  </div>

  <h3>3.2 Analyse commentée de <code>explain(True)</code> et stratégie de jointure physique</h3>
  <ul>
    <li><strong>Plan Logique (Parsed & Analyzed Logical Plan)</strong> : Contient l'arbre initial avec les 10 colonnes de <code>orders</code> et les 6 colonnes de <code>restaurants</code> avant optimisation.</li>
    <li><strong>Plan Optimisé par Catalyst (Optimized Logical Plan)</strong> : Applique le <strong>Predicate Pushdown</strong> (filtre <code>status = 'DELIVERED'</code> et <code>isnotnull(restaurant_id)</code> poussés au plus près de la source JSON) et le <strong>Column Pruning</strong> (seules 4 colonnes de <code>orders</code> et 2 colonnes de <code>restaurants</code> sont lues).</li>
    <li><strong>Plan Physique (Physical Plan)</strong> : Catalyst sélectionne la stratégie <strong><code>BroadcastHashJoin (BuildRight)</code></strong> car la table de dimension <code>restaurants.json</code> (200 lignes, ~23 Ko) est très inférieure au seuil de 10 Mo (<code>autoBroadcastJoinThreshold</code>). Elle est diffusée en mémoire à tous les Workers (<code>BroadcastExchange</code>), évitant tout Shuffle des 25 006 commandes (contrairement à un <code>SortMergeJoin</code>).</li>
  </ul>

  <div class="figure">
    <img src="{c7}" alt="Sortie explain(True)" style="max-height: 270px;" />
    <img src="{c7b}" alt="Suite Physical Plan BroadcastHashJoin" style="max-height: 115px; margin-top: 4px;" />
    <div class="caption">Figure 3.2 — Sortie complète de explain(True) sur la jointure commandes ↔ restaurants (Parsed, Analyzed, Optimized Logical Plan & Physical Plan avec BroadcastHashJoin).</div>
  </div>

  <div class="page-break"></div>

  <h3>3.3 Graphe d'exécution SQL / DataFrame dans Spark UI (BroadcastHashJoin & WholeStageCodegen)</h3>
  <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin: 10px 0;">
    <div class="figure" style="margin: 0;">
      <img src="{c8_top}" alt="DAG SQL BroadcastHashJoin" style="max-height: 255px;" />
      <div class="caption">Figure 3.3a — Scan JSON, Filter, BroadcastExchange et BroadcastHashJoin.</div>
    </div>
    <div class="figure" style="margin: 0;">
      <img src="{c8_mid1}" alt="DAG SQL HashAggregate & Exchange" style="max-height: 255px;" />
      <div class="caption">Figure 3.3b — HashAggregate partiel et Exchange (Shuffle).</div>
    </div>
    <div class="figure" style="margin: 0;">
      <img src="{c8_mid2}" alt="DAG SQL AQEShuffleRead & Final HashAggregate" style="max-height: 255px;" />
      <div class="caption">Figure 3.3c — AQEShuffleRead et HashAggregate final (WholeStageCodegen 3).</div>
    </div>
    <div class="figure" style="margin: 0;">
      <img src="{c8_bot}" alt="DAG SQL Sort & AdaptiveSparkPlan" style="max-height: 255px;" />
      <div class="caption">Figure 3.3d — Tri final (Sort) et AdaptiveSparkPlan.</div>
    </div>
  </div>

  <h3>3.4 Sauvegarde Parquet partitionnée par <code>city</code> dans MinIO (<code>lake/silver/orders_history/</code>)</h3>
  <div class="figure">
    <img src="{c2_silver}" alt="Console MinIO Partitions Parquet par ville" style="max-height: 270px;" />
    <div class="caption">Figure 3.4 — Console MinIO (port 9001) affichant lake/silver/orders_history/ partitionné par city (Agadir, Casablanca, Fès, Marrakech, Rabat, Tanger).</div>
  </div>

  <h3>3.5 Comparaison finale : RDD vs DataFrame vs Dataset</h3>
  <table>
    <thead>
      <tr>
        <th>Critère</th>
        <th>RDD (SparkCore — Partie 2)</th>
        <th>DataFrame (Spark SQL — Partie 3)</th>
        <th>Dataset (Scala / Java)</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td><strong>Typage & Schéma</strong></td>
        <td>Objets Python/JVM sans schéma tabulaire (typage à l'exécution en Python)</td>
        <td>Schéma tabulaire structuré (<code>StructType</code> / <code>Row</code>) vérifié à l'analyse</td>
        <td>Typage fort statique à la compilation (<code>Dataset[T]</code> en Scala/Java)</td>
      </tr>
      <tr>
        <td><strong>Optimiseur Catalyst</strong></td>
        <td><strong>Non</strong> (aucune réécriture automatique)</td>
        <td><strong>Oui</strong> (<em>Column Pruning</em>, <em>Predicate Pushdown</em>, <em>BroadcastHashJoin</em>)</td>
        <td><strong>Oui</strong> (plan logique et physique optimisé par Catalyst)</td>
      </tr>
      <tr>
        <td><strong>Moteur Tungsten</strong></td>
        <td><strong>Non</strong> (sérialisation Python/JVM coûteuse)</td>
        <td><strong>Oui</strong> (mémoire binaire <code>UnsafeRow</code> & <em>Whole-Stage CodeGen</em>)</td>
        <td><strong>Oui</strong> (sérialisation binaire via <code>Encoders</code>)</td>
      </tr>
      <tr>
        <td><strong>Temps mesuré (50 000 lignes)</strong></td>
        <td><strong>19,123 s</strong> (pipeline RDD complet)</td>
        <td><strong>4,699 s</strong> (calcul CA DataFrame) / <strong>16,562 s</strong> (pipeline complet + Parquet)</td>
        <td>Comparable à DataFrame en Scala (indisponible en PySpark)</td>
      </tr>
    </tbody>
  </table>

</body>
</html>"""

    html_report_path = ROOT / "results" / "rapport_jalon1_print.html"
    html_report_path.write_text(html, encoding="utf-8")

    cmd = [
        EDGE_PATH,
        "--headless",
        "--disable-gpu",
        "--no-pdf-header-footer",
        f"--print-to-pdf={pdf_path.resolve()}",
        html_report_path.resolve().as_uri(),
    ]
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(f"[PDF OK] {pdf_path}")


def assemble_jalon1_folder():
    if TARGET_DIR.exists():
        shutil.rmtree(TARGET_DIR)
    TARGET_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Générer le PDF du rapport à la racine et dans Jalon1_A_Envoyer
    pdf_root = ROOT / "RAPPORT_JALON1.pdf"
    generate_pdf_report(pdf_root)
    shutil.copy2(pdf_root, TARGET_DIR / "RAPPORT_JALON1.pdf")

    # 2. Copier les fichiers principaux
    for fname in ["docker-compose.yml", "producer.py", "README.md", "RAPPORT_JALON1.md"]:
        shutil.copy2(ROOT / fname, TARGET_DIR / fname)

    # 3. Copier le notebook exécuté
    nb_dst = TARGET_DIR / "notebooks"
    nb_dst.mkdir(parents=True, exist_ok=True)
    shutil.copy2(ROOT / "notebooks" / "Jalon1_Parties_1_2_3.ipynb", nb_dst / "Jalon1_Parties_1_2_3.ipynb")

    # 4. Copier les scripts PySpark des Parties 1, 2 et 3
    scripts_dst = TARGET_DIR / "scripts"
    scripts_dst.mkdir(parents=True, exist_ok=True)
    for sname in ["init_cluster.sh", "part1_cluster_check.py", "part2_rdd_batch.py", "part3_spark_sql.py"]:
        shutil.copy2(ROOT / "scripts" / sname, scripts_dst / sname)

    # 5. Copier toutes les captures d'écran (PNG et JPG)
    cap_dst = TARGET_DIR / "captures"
    cap_dst.mkdir(parents=True, exist_ok=True)
    for img_file in sorted(CAPTURES_SRC.glob("*.*")):
        if img_file.suffix.lower() in [".png", ".jpg", ".jpeg"]:
            shutil.copy2(img_file, cap_dst / img_file.name)

    # 6. Copier les résultats JSON et la sortie explain(True)
    res_dst = TARGET_DIR / "results"
    res_dst.mkdir(parents=True, exist_ok=True)
    for rname in ["part2_rdd_results.json", "part3_sql_results.json", "part3_explain_true.txt"]:
        shutil.copy2(ROOT / "results" / rname, res_dst / rname)

    # 7. Copier le référentiel restaurants.json et les données historiques
    data_dst = TARGET_DIR / "data"
    data_dst.mkdir(parents=True, exist_ok=True)
    shutil.copy2(ROOT / "data" / "restaurants.json", data_dst / "restaurants.json")
    shutil.copy2(ROOT / "data" / "orders_history.jsonl", data_dst / "orders_history.jsonl")

    # 8. Copier les fichiers Parquet partitionnés par city de la couche Silver
    silver_src = ROOT / "lake" / "silver" / "orders_history"
    silver_dst = TARGET_DIR / "lake" / "silver" / "orders_history"
    if silver_src.exists():
        shutil.copytree(silver_src, silver_dst)

    # 9. Créer l'archive ZIP prête à envoyer
    zip_path = ROOT / "Jalon1_A_Envoyer.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for file_path in TARGET_DIR.rglob("*"):
            if file_path.is_file():
                arcname = file_path.relative_to(TARGET_DIR)
                zf.write(file_path, arcname)
    print(f"[DOSSIER OK] {TARGET_DIR}")
    print(f"[ARCHIVE ZIP OK] {zip_path} ({zip_path.stat().st_size / (1024*1024):.2f} Mo)")


if __name__ == "__main__":
    assemble_jalon1_folder()
