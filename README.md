# Plateforme Big Data pour un SaaS Multi-Tenant — Jalon 1 (Parties 1, 2 et 3)

Projet **Écosystème Big Data 2** (5ème année EMSI — Année Universitaire 2026–2027).  
Ce dépôt contient l'ensemble de l'infrastructure Docker Compose, le générateur d'événements, les scripts PySpark, le notebook Jupyter et le rapport technique correspondant au **Jalon 1** (Parties 1, 2 et 3).

---

## 📁 Structure du dépôt

```text
.
├── docker-compose.yml                  # Cluster Kafka (KRaft), Spark Master + 2 Workers, MinIO, Jupyter
├── producer.py                         # Générateur d'événements (50 000 commandes JSONL + restaurants.json)
├── RAPPORT_JALON1.md                   # Rapport complet du Jalon 1 (réponses théoriques + résultats commentés)
├── README.md                           # Guide de déploiement et d'exécution
├── data/
│   ├── orders_history.jsonl            # 50 000 événements historiques (~5% retards, ~2% doublons)
│   └── restaurants.json                # Référentiel statique de 200 restaurants
├── lake/
│   ├── bronze/history/
│   │   └── orders_history.jsonl        # Couche Bronze : historique brut copié dans le Data Lake
│   └── silver/orders_history/
│       ├── city=Agadir/                # Couche Silver : Parquet nettoyé, enrichi et partitionné par ville
│       ├── city=Casablanca/
│       ├── city=Fès/
│       ├── city=Marrakech/
│       ├── city=Rabat/
│       └── city=Tanger/
├── notebooks/
│   └── Jalon1_Parties_1_2_3.ipynb      # Notebook Jupyter interactif regroupant les Parties 1, 2 et 3
├── results/
│   ├── part2_rdd_results.json          # Résultats chiffrés et lineage toDebugString() de la Partie 2
│   ├── part3_explain_true.txt          # Sortie complète de explain(True) de la Partie 3
│   └── part3_sql_results.json          # Résultats chiffrés et benchmark UDF vs when/otherwise (Partie 3)
└── scripts/
    ├── init_cluster.sh                 # Script d'initialisation automatique (Docker + MinIO + Kafka)
    ├── part1_cluster_check.py          # Partie 1 : Vérification SparkSession et parallélisme
    ├── part2_rdd_batch.py              # Partie 2 : Traitement Batch SparkCore (RDD)
    └── part3_spark_sql.py              # Partie 3 : Spark SQL, DataFrames, UDF, Parquet et explain(True)
```

---

## ⚙️ Versions et dépendances

- **Apache Spark** : `3.5.1` (compatible Java 17 / OpenJDK Temurin 17)
- **Apache Kafka** : `3.7` (mode KRaft sans ZooKeeper)
- **MinIO** : Stockage objet compatible S3 (`minio/minio:latest` & `minio/mc:latest`)
- **Python / PySpark** : Python `3.11` avec `pyspark==3.5.1`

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
- **Spark Master UI** (affiche les 2 Workers actifs) : `http://localhost:8080`
- **MinIO Console** (`minioadmin` / `minioadmin`, affiche le bucket `lake`) : `http://localhost:9001`
- **JupyterLab PySpark** : `http://localhost:8888`

Pour vérifier le contenu du bucket MinIO via `mc` :
```bash
docker run --rm --network saas-multi-tenant_bigdata-net minio/mc sh -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc ls --recursive local/lake/"
```

---

### 2. Générer l'historique de 50 000 commandes (`orders_history.jsonl`)

```bash
python producer.py --mode file --n 50000
```

---

### 3. Exécuter les scripts PySpark du Jalon 1 (en Cluster Docker ou en Local)

#### Option A — Exécution dans le cluster Spark Docker :
```bash
# Partie 1 : Vérification de la SparkSession connectée à spark://spark-master:7077
docker exec spark-master spark-submit --master spark://spark-master:7077 /workspace/scripts/part1_cluster_check.py

# Partie 2 : Traitement batch avec SparkCore (RDD)
docker exec spark-master spark-submit --master spark://spark-master:7077 /workspace/scripts/part2_rdd_batch.py

# Partie 3 : Spark SQL et DataFrames
docker exec spark-master spark-submit --master spark://spark-master:7077 /workspace/scripts/part3_spark_sql.py
```

#### Option B — Exécution directe en local :
```bash
python scripts/part1_cluster_check.py
python scripts/part2_rdd_batch.py
python scripts/part3_spark_sql.py
```

---

### 4. Exécuter le Jalon 2 (Parties 4, 5 et 6)

Dépendances Python installées dans `.venv` (`requirements.txt`) :
- `pyspark==3.5.1`, `delta-spark==3.2.0`, `graphframes==0.6` (`graphframes:graphframes:0.8.3-spark3.5-s_2.12`), `kafka-python-ng==2.2.3`, `matplotlib`, `networkx`, `setuptools`.

#### Partie 4 — Structured Streaming depuis Kafka :
```bash
# 1. Lancer le producteur Kafka (20 msg/s)
.venv/Scripts/python.exe producer.py --mode kafka --rate 20

# 2. Consommer en streaming (Cluster Kafka)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 scripts/part4_structured_streaming.py --source kafka --bootstrap-servers localhost:9092 --duration 60

# (Ou en mode test local sans Kafka)
.venv/Scripts/python.exe scripts/part4_structured_streaming.py --source file --duration 20
```

#### Partie 5 — Pipeline de production Spark–Kafka & Delta Lake :
```bash
# En mode Cluster Kafka
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0 scripts/part5_production_pipeline.py --source kafka --bootstrap-servers localhost:9092 --duration 60

# (Ou en mode test local sans Kafka)
.venv/Scripts/python.exe scripts/part5_production_pipeline.py --source file --duration 30 --reset

# Vérification consumer groups Kafka (dans Docker)
docker exec saas-kafka /opt/bitnami/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --all-groups --describe
```

#### Partie 6 — Analyse de graphes (GraphFrames PySpark + GraphX Scala) :
```bash
# 1. Générer les sommets/arêtes multi-tenant en Parquet
.venv/Scripts/python.exe scripts/part6_generate_graph_data.py

# 2. Exécuter GraphFrames (PySpark) -> Parquet Gold + visualisation PNG
.venv/Scripts/python.exe scripts/part6_graphframes.py

# 3. Exécuter GraphX (Scala) dans le cluster Docker Spark
docker exec -i spark-master spark-shell --master spark://spark-master:7077 -i /workspace/scripts/part6_graphx.scala
```
