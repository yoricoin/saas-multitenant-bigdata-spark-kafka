# Plateforme Big Data pour un SaaS Multi-Tenant (Parties 1 à 6)

Projet **Écosystème Big Data 2** (5ème année EMSI — Année Universitaire 2026–2027)  
**Binôme :** AKAJJAJ Taha & SOULEIMANI Mohamed Rayan

Ce dépôt contient l'architecture Big Data complète d'un SaaS Multi-Tenant :
- **Jalon 1 (Parties 1 à 3 — Batch) :** Cluster Spark/Kafka/MinIO, traitement SparkCore (RDD) et Spark SQL / DataFrames sur 50 000 commandes.
- **Jalon 2 (Parties 4 à 6 — Temps réel & Graphes) :** Structured Streaming depuis Kafka, pipeline de production Bronze/Silver/Gold (Delta Lake), et analyse RBAC multi-tenant avec GraphFrames (PySpark) et GraphX (Scala).
- **Plateforme Web OrderMesh SaaS (`app/`) :** Cockpit de supervision exposant les KPI Data Lake, la carte des 200 restaurants, le graphe RBAC et les scénarios de démonstration.

---

## 📁 Structure du dépôt

```text
.
├── docker-compose.yml                  # Cluster Kafka (KRaft), Spark Master + 2 Workers, MinIO, Jupyter
├── producer.py                         # Générateur d'événements (50 000 commandes Batch + flux Kafka temps réel)
├── requirements.txt                    # Dépendances Python (.venv)
├── README.md                           # Guide de déploiement et d'exécution
├── app/                                # Plateforme Web OrderMesh SaaS (backend Python REST + frontend)
│   ├── run.py
│   ├── backend/
│   └── frontend/
├── data/
│   ├── restaurants.json                # Référentiel statique de 200 restaurants
│   └── graph/                          # Jeu de données graphe multi-tenant (93 sommets, 234 arêtes)
├── notebooks/
│   ├── Jalon1_Parties_1_2_3.ipynb      # Notebook Jalon 1 (Parties 1, 2 et 3)
│   └── Jalon2_Parties_4_5_6.ipynb      # Notebook Jalon 2 (Parties 4, 5 et 6)
├── scripts/
│   ├── init_cluster.sh                 # Initialisation Docker + MinIO + Kafka
│   ├── part1_cluster_check.py          # Partie 1 : Vérification SparkSession et parallélisme
│   ├── part2_rdd_batch.py              # Partie 2 : Traitement Batch SparkCore (RDD)
│   ├── part3_spark_sql.py              # Partie 3 : Spark SQL, DataFrames, UDF, Parquet et explain(True)
│   ├── part4_structured_streaming.py   # Partie 4 : Structured Streaming Kafka + Watermark 10 min
│   ├── part5_production_pipeline.py    # Partie 5 : Pipeline Bronze/Silver/Gold (Delta Lake + fenêtres)
│   ├── part6_generate_graph_data.py    # Partie 6 : Génération sommets/arêtes multi-tenant
│   ├── part6_graphframes.py            # Partie 6 : Motifs, degrés et anomalies GraphFrames (PySpark)
│   └── part6_graphx.scala              # Partie 6 : Degrés, ConnectedComponents et PageRank GraphX (Scala)
├── captures_jalon1/                    # Preuves & captures Spark UI / MinIO (Jalon 1)
├── captures_jalon2/                    # Preuves & captures Kafka / Delta Lake / GraphX (Jalon 2)
├── Jalon1_A_Envoyer.zip                # Archive livrable Jalon 1
└── Jalon2_A_Envoyer.zip                # Archive livrable Jalon 2
```

---

## ⚙️ Versions et dépendances

- **Apache Spark** : `3.5.1` (Scala `2.12`, compatible Java 17 / OpenJDK)
- **Apache Kafka** : `3.7.1` (mode KRaft sans ZooKeeper, 3 partitions sur `orders`)
- **Delta Lake** : `delta-spark==3.2.0` (`io.delta:delta-spark_2.12:3.2.0`)
- **GraphFrames** : `graphframes==0.6` (`graphframes:graphframes:0.8.3-spark3.5-s_2.12`)
- **MinIO** : Stockage objet compatible S3 (`minio/minio:latest` & `quay.io/minio/mc:latest`)
- **Python** : `3.12` (environnement virtuel `.venv` avec `requirements.txt`)

Installation de l'environnement Python :
```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

---

## 🚀 Instructions de lancement

### 1. Démarrer l'infrastructure Docker Compose (Partie 1)
Assurez-vous que **Docker Desktop** est démarré, puis lancez :

```bash
docker compose up -d
```

Les conteneurs `saas-minio-init` et `saas-kafka-init` créent automatiquement :
- Le bucket **`lake`** dans MinIO et y copient `orders_history.jsonl` sous `lake/bronze/history/`.
- Le topic Kafka **`orders`** avec **3 partitions**.

Interfaces Web accessibles :
- **Spark Master UI** (2 Workers actifs) : `http://localhost:8080`
- **MinIO Console** (`minioadmin` / `minioadmin`, bucket `lake`) : `http://localhost:9001`
- **JupyterLab PySpark** : `http://localhost:8888`

Vérifier le contenu du bucket MinIO via `mc` :
```bash
docker run --rm --network saas-multi-tenant_bigdata-net quay.io/minio/mc sh -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc ls --recursive local/lake/"
```

---

### 2. Jalon 1 — Batch (Parties 1, 2 et 3)

Générer l'historique de 50 000 commandes (`data/orders_history.jsonl`) :
```bash
python producer.py --mode file --n 50000
```

Exécuter les scripts (en local ou sur le cluster Docker `spark://spark-master:7077`) :
```bash
# En local
python scripts/part1_cluster_check.py
python scripts/part2_rdd_batch.py
python scripts/part3_spark_sql.py

# Ou dans le cluster Spark Docker
docker exec spark-master spark-submit --master spark://spark-master:7077 /workspace/scripts/part1_cluster_check.py
docker exec spark-master spark-submit --master spark://spark-master:7077 /workspace/scripts/part2_rdd_batch.py
docker exec spark-master spark-submit --master spark://spark-master:7077 /workspace/scripts/part3_spark_sql.py
```

---

### 3. Jalon 2 — Temps réel & Graphes (Parties 4, 5 et 6)

#### Partie 4 — Structured Streaming depuis Kafka :
```bash
# 1. Lancer le producteur Kafka (20 msg/s)
python producer.py --mode kafka --rate 20

# 2. Consommer en streaming (Cluster Kafka)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 scripts/part4_structured_streaming.py --source kafka --bootstrap-servers localhost:9092 --duration 60

# (Ou en mode test local sans Kafka)
python scripts/part4_structured_streaming.py --source file --duration 20
```

#### Partie 5 — Pipeline de production Spark–Kafka & Delta Lake :
```bash
# En mode Cluster Kafka
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0 scripts/part5_production_pipeline.py --source kafka --bootstrap-servers localhost:9092 --duration 60

# (Ou en mode test local sans Kafka)
python scripts/part5_production_pipeline.py --source file --duration 30 --reset

# Vérification consumer groups Kafka (dans Docker)
docker exec saas-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --all-groups --describe
```

#### Partie 6 — Analyse de graphes (GraphFrames PySpark + GraphX Scala) :
```bash
# 1. Générer les sommets/arêtes multi-tenant en Parquet
python scripts/part6_generate_graph_data.py

# 2. Exécuter GraphFrames (PySpark) -> Parquet Gold + visualisation PNG
python scripts/part6_graphframes.py

# 3. Exécuter GraphX (Scala) dans le cluster Docker Spark
docker exec -i spark-master spark-shell --master spark://spark-master:7077 -i /workspace/scripts/part6_graphx.scala
```

---

### 4. Plateforme Web OrderMesh SaaS (Supervision)
```bash
python app/run.py
```
Ouvrir ensuite `http://localhost:8050` dans le navigateur.
