#!/usr/bin/env python3
"""
Partie 5 : Pipeline de production Spark–Kafka (Bronze → Silver Parquet → Gold Delta Lake)
Objectif : Produire des indicateurs fiables, durables et exactement-une-fois (exactly-once).

Étapes couvertes (conformément au sujet) :
  1. Nettoyage et dédoublonnage : `withWatermark("event_time", "10 minutes")` + `dropDuplicates(["order_id", "status"])`.
  2. Enrichissement : jointure stream-static avec `data/restaurants.json` + colonne `distance_band` + colonne `date`.
  3. Sink Silver : écriture Parquet dans `lake/silver/orders_clean/`, partitionné par `city` et `date`.
  4. Fenêtrage :
       - Tumbling 10 min par ville : nombre de commandes et CA ;
       - Sliding 10 min glissant toutes les 5 min par ville : taux d'annulation ;
       - Session window (inactivité 5 min) par `courier_id` : durée de la session de travail d'un livreur.
  5. Sink Gold : écriture des KPI de la fenêtre tumbling en Delta Lake dans `lake/gold/kpi_city_10min/`,
     puis relecture en batch et affichage de `DESCRIBE HISTORY`.
  6. Inspection des offsets de checkpoint (`lake/checkpoints/.../offsets`) pour prouver la reprise sans perte ni doublon.

Exécution cluster / Kafka :
  spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0 \
      scripts/part5_production_pipeline.py --source kafka --bootstrap-servers kafka:29092 --duration 60

Exécution test local (sans Kafka, depuis un flux de fichiers JSON) :
  python scripts/part5_production_pipeline.py --source file --duration 30
"""

import argparse
import glob
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
if os.name == "nt" and os.path.exists(r"C:\hadoop\bin"):
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("city", StringType(), False),
    StructField("status", StringType(), False),
    StructField("amount_mad", DoubleType(), False),
    StructField("items_count", IntegerType(), False),
    StructField("distance_km", DoubleType(), False),
    StructField("courier_id", StringType(), False),
    StructField("event_time", StringType(), False),
])

RESTAURANTS_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("category", StringType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
])


def build_spark(source_mode: str) -> SparkSession:
    master_url = os.environ.get("SPARK_MASTER_URL", "local[*]")
    packages = ["io.delta:delta-spark_2.12:3.2.0"]
    if source_mode == "kafka":
        packages.append("org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")

    builder = (
        SparkSession.builder
        .appName("SaaS_MultiTenant_Partie5_Production_Pipeline")
        .master(master_url)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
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


def prepare_local_stream_batches(stream_dir: str, source_jsonl: str, reset: bool = False) -> None:
    """Crée 3 micro-lots de commandes JSONL espacés de 15 min chacun afin de clôturer la fenêtre tumbling 10 min (watermark 10 min)."""
    if reset and os.path.exists(stream_dir):
        shutil.rmtree(stream_dir)
    os.makedirs(stream_dir, exist_ok=True)
    if glob.glob(os.path.join(stream_dir, "*.json")):
        return

    with open(source_jsonl, "r", encoding="utf-8") as f:
        raw_lines = [json.loads(f.readline()) for _ in range(600)]

    batch_times = [
        "2026-11-15T12:02:00Z",
        "2026-11-15T12:18:00Z",
        "2026-11-15T12:35:00Z",
    ]
    for batch_idx in range(3):
        chunk = raw_lines[batch_idx * 200:(batch_idx + 1) * 200]
        for ev in chunk:
            ev["event_time"] = batch_times[batch_idx]
        with open(os.path.join(stream_dir, f"batch_{batch_idx + 1:02d}.json"), "w", encoding="utf-8") as out:
            for ev in chunk:
                out.write(json.dumps(ev, ensure_ascii=False) + "\n")


def read_checkpoint_offsets(checkpoint_dir: str) -> dict:
    """Lit les fichiers du dossier checkpoints/.../offsets pour prouver le suivi des offsets."""
    offsets_dir = os.path.join(checkpoint_dir, "offsets")
    if not os.path.isdir(offsets_dir):
        return {}
    result = {}
    for fname in sorted(os.listdir(offsets_dir)):
        if fname.startswith(".") or fname.endswith(".crc"):
            continue
        fpath = os.path.join(offsets_dir, fname)
        if os.path.isfile(fpath):
            with open(fpath, "r", encoding="utf-8", errors="replace") as f:
                result[fname] = f.read().strip()
    return result


def main():
    parser = argparse.ArgumentParser(description="Partie 5 : Pipeline de production Spark–Kafka")
    parser.add_argument("--source", choices=["kafka", "file"], default="kafka")
    parser.add_argument("--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    parser.add_argument("--trigger", default="5 seconds")
    parser.add_argument("--duration", type=int, default=45, help="Durée en secondes (0 = infini)")
    parser.add_argument("--lake-root", default="lake")
    parser.add_argument("--reset", action="store_true", help="Réinitialiser les checkpoints/sorties locales avant lancement")
    args = parser.parse_args()

    spark = build_spark(args.source)

    silver_path = f"{args.lake_root}/silver/orders_clean"
    gold_delta_path = f"{args.lake_root}/gold/kpi_city_10min"
    ckpt_silver = f"{args.lake_root}/checkpoints/part5_silver_clean"
    ckpt_gold = f"{args.lake_root}/checkpoints/part5_gold_kpi_delta"
    ckpt_sliding = f"{args.lake_root}/checkpoints/part5_sliding_cancel"
    ckpt_session = f"{args.lake_root}/checkpoints/part5_session_courier"

    if args.reset and not args.lake_root.startswith("s3"):
        for p in [silver_path, gold_delta_path, ckpt_silver, ckpt_gold, ckpt_sliding, ckpt_session]:
            if os.path.exists(p):
                shutil.rmtree(p)

    # Référentiel statique restaurants (jointure stream-static)
    restaurants_df = (
        spark.read
        .schema(RESTAURANTS_SCHEMA)
        .json(os.path.join("data", "restaurants.json"))
        .select(
            F.col("restaurant_id"),
            F.col("name").alias("restaurant_name"),
            F.col("category"),
        )
    )

    if args.source == "kafka":
        raw_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "false")
            .load()
            .select(F.from_json(F.col("value").cast("string"), ORDERS_SCHEMA).alias("data"))
            .select("data.*")
            .withColumn("event_time", F.to_timestamp("event_time"))
        )
    else:
        stream_dir = os.path.join(args.lake_root, "stream_input_part5")
        prepare_local_stream_batches(stream_dir, os.path.join("data", "orders_history.jsonl"), reset=args.reset)
        raw_df = (
            spark.readStream
            .schema(ORDERS_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(stream_dir)
            .withColumn("event_time", F.to_timestamp("event_time"))
        )

    # 1. Nettoyage + Watermark 10 min + Dédoublonnage exact sur (order_id, status)
    dedup_df = (
        raw_df
        .filter(F.col("order_id").isNotNull() & F.col("event_time").isNotNull() & (F.col("amount_mad") > 0))
        .withWatermark("event_time", "10 minutes")
        .dropDuplicates(["order_id", "status"])
    )

    # 2. Enrichissement stream-static avec restaurants + distance_band + date
    enriched_df = (
        dedup_df
        .join(F.broadcast(restaurants_df), on="restaurant_id", how="left")
        .withColumn(
            "distance_band",
            F.when(F.col("distance_km") < 2.0, F.lit("court"))
            .when(F.col("distance_km") <= 5.0, F.lit("moyen"))
            .otherwise(F.lit("long")),
        )
        .withColumn("date", F.to_date("event_time"))
    )

    # 3. Sink Silver : Parquet partitionné par city et date
    q_silver = (
        enriched_df
        .writeStream
        .queryName("part5_silver_orders_clean")
        .format("parquet")
        .outputMode("append")
        .partitionBy("city", "date")
        .option("path", silver_path)
        .option("checkpointLocation", ckpt_silver)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 4a. Fenêtre Tumbling 10 min par ville -> Sink Gold Delta Lake
    tumbling_kpi_df = (
        enriched_df
        .groupBy(F.window("event_time", "10 minutes").alias("win"), F.col("city"))
        .agg(
            F.count("*").alias("nb_commandes"),
            F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("nb_livrees"),
            F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad")).otherwise(0.0)), 2).alias("ca_mad"),
        )
        .select(
            F.col("win.start").alias("window_start"),
            F.col("win.end").alias("window_end"),
            "city",
            "nb_commandes",
            "nb_livrees",
            "ca_mad",
        )
    )

    q_gold_delta = (
        tumbling_kpi_df
        .writeStream
        .queryName("part5_gold_kpi_city_10min_delta")
        .format("delta")
        .outputMode("append")
        .option("path", gold_delta_path)
        .option("checkpointLocation", ckpt_gold)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 4b. Fenêtre Sliding 10 min glissant toutes les 5 min : taux d'annulation par ville
    sliding_cancel_df = (
        enriched_df
        .groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("win"), F.col("city"))
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_cancelled"),
        )
        .withColumn("taux_annulation_pct", F.round(F.col("nb_cancelled") * 100.0 / F.col("total_events"), 2))
        .select(
            F.col("win.start").alias("window_start"),
            F.col("win.end").alias("window_end"),
            "city",
            "total_events",
            "nb_cancelled",
            "taux_annulation_pct",
        )
    )

    q_sliding = (
        sliding_cancel_df
        .writeStream
        .queryName("part5_sliding_cancel_rate")
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("numRows", 15)
        .option("checkpointLocation", ckpt_sliding)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 4c. Fenêtre Session (inactivité de 5 minutes) par courier_id : durée de session d'un livreur
    session_courier_df = (
        enriched_df
        .groupBy(F.session_window("event_time", "5 minutes").alias("session"), F.col("courier_id"))
        .agg(
            F.count("*").alias("nb_events_session"),
            F.round(F.sum("distance_km"), 2).alias("distance_totale_km"),
        )
        .withColumn(
            "session_duration_sec",
            F.unix_timestamp(F.col("session.end")) - F.unix_timestamp(F.col("session.start")),
        )
        .withColumn("session_duration_min", F.round(F.col("session_duration_sec") / 60.0, 2))
        .select(
            "courier_id",
            F.col("session.start").alias("session_start"),
            F.col("session.end").alias("session_end"),
            "nb_events_session",
            "distance_totale_km",
            "session_duration_min",
        )
    )

    q_session = (
        session_courier_df
        .writeStream
        .queryName("part5_session_courier")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 15)
        .option("checkpointLocation", ckpt_session)
        .trigger(processingTime=args.trigger)
        .start()
    )

    queries = [q_silver, q_gold_delta, q_sliding, q_session]
    try:
        if args.duration > 0:
            time.sleep(args.duration)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\n[INFO] Arrêt demandé par l'utilisateur.")
    finally:
        for q in queries:
            if q.isActive:
                q.stop()

    # 5. Relecture batch de la couche Silver et de la table Delta Gold + DESCRIBE HISTORY
    results = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "source": args.source,
        "silver_path": silver_path,
        "gold_delta_path": gold_delta_path,
        "silver_count": 0,
        "gold_count": 0,
        "gold_sample": [],
        "delta_history": [],
        "checkpoint_offsets_silver": read_checkpoint_offsets(ckpt_silver),
    }

    if os.path.exists(silver_path):
        silver_batch = spark.read.parquet(silver_path)
        results["silver_count"] = silver_batch.count()
        print(f"\n[SILVER] Nombre de lignes nettoyées dans {silver_path} : {results['silver_count']}")

    if os.path.exists(gold_delta_path):
        gold_batch = spark.read.format("delta").load(gold_delta_path)
        results["gold_count"] = gold_batch.count()
        print(f"\n[GOLD DELTA] Nombre de lignes KPI dans {gold_delta_path} : {results['gold_count']}")
        gold_batch.orderBy("window_start", "city").show(20, truncate=False)
        results["gold_sample"] = [
            {k: str(v) for k, v in row.asDict().items()}
            for row in gold_batch.orderBy("window_start", "city").limit(20).collect()
        ]

        abs_gold = os.path.abspath(gold_delta_path).replace("\\", "/")
        history_df = spark.sql(f"DESCRIBE HISTORY delta.`{abs_gold}`")
        print("\n[GOLD DELTA] DESCRIBE HISTORY :")
        history_df.select("version", "timestamp", "operation", "operationMetrics").show(20, truncate=False)
        results["delta_history"] = [
            {
                "version": row["version"],
                "timestamp": str(row["timestamp"]),
                "operation": row["operation"],
                "operationMetrics": row["operationMetrics"],
            }
            for row in history_df.select("version", "timestamp", "operation", "operationMetrics").collect()
        ]

    os.makedirs("results", exist_ok=True)
    with open(os.path.join("results", "part5_pipeline_results.json"), "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    print("\n[OK] Résultats Partie 5 enregistrés dans results/part5_pipeline_results.json")
    spark.stop()


if __name__ == "__main__":
    main()
