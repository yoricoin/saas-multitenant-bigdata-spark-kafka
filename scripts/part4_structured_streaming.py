#!/usr/bin/env python3
"""
Partie 4 : Structured Streaming depuis Kafka
Objectif : Passer du batch au temps réel en consommant le topic Kafka `orders`
(alimenté par `python producer.py --mode kafka --rate 20`).

Étapes couvertes (conformément au sujet) :
  1. Lire le topic `orders` avec `spark.readStream.format("kafka")` (ou mode `file` pour test local).
  2. Convertir la colonne `value` en colonnes typées avec `from_json` et le schéma explicite de la Partie 3.
  3. Afficher le flux brut dans un sink console (`outputMode("append")`).
  4. Écrire en parallèle le flux brut (JSON) dans `lake/bronze/orders_raw/` avec un checkpoint dédié.
  5. Calculer le nombre de commandes par ville et par statut, affiché en console en `outputMode("complete")`.
  6. Ajouter un watermark de 10 minutes sur `event_time` et tracer l'effet sur un événement arrivant
     avec 15 minutes de retard (rejeté par le watermark).

Exécution cluster / Kafka :
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
      scripts/part4_structured_streaming.py --source kafka --bootstrap-servers kafka:29092 --duration 60

Exécution test local (sans Kafka, depuis un flux de fichiers JSON) :
  python scripts/part4_structured_streaming.py --source file --duration 25
"""

import argparse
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

# Schéma explicite identique à la Partie 3 (sans inférence)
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


def build_spark(source_mode: str) -> SparkSession:
    master_url = os.environ.get("SPARK_MASTER_URL", "local[*]")
    builder = (
        SparkSession.builder
        .appName("SaaS_MultiTenant_Partie4_StructuredStreaming")
        .master(master_url)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
    )
    if source_mode == "kafka":
        builder = builder.config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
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


def prepare_local_stream_batches(stream_dir: str, source_jsonl: str) -> None:
    """Prépare quelques micro-lots JSON dans `stream_dir` (dont un événement en retard de 15 min) pour les tests locaux."""
    if os.path.exists(stream_dir):
        shutil.rmtree(stream_dir)
    os.makedirs(stream_dir, exist_ok=True)

    lines = []
    if os.path.exists(source_jsonl):
        with open(source_jsonl, "r", encoding="utf-8") as f:
            for _ in range(300):
                line = f.readline()
                if not line:
                    break
                lines.append(json.loads(line))

    if not lines:
        raise FileNotFoundError(f"Impossible de trouver {source_jsonl} pour le mode test local.")

    # Injecter explicitement un événement très récent (T0) puis un événement avec 15 min de retard (T0 - 15 min)
    base_ts = "2026-11-15T12:00:00Z"
    late_ts = "2026-11-15T11:45:00Z"  # 15 minutes de retard (> watermark 10 min)
    for idx, ev in enumerate(lines):
        ev["event_time"] = base_ts if idx < 299 else late_ts
        if idx == 299:
            ev["order_id"] = "ORD-LATE-15MIN"
            ev["status"] = "DELIVERED"
            ev["city"] = "Casablanca"

    for batch_idx in range(3):
        chunk = lines[batch_idx * 100:(batch_idx + 1) * 100]
        batch_path = os.path.join(stream_dir, f"batch_{batch_idx + 1:02d}.json")
        with open(batch_path, "w", encoding="utf-8") as out:
            for item in chunk:
                out.write(json.dumps(item, ensure_ascii=False) + "\n")


def main():
    parser = argparse.ArgumentParser(description="Partie 4 : Structured Streaming depuis Kafka")
    parser.add_argument("--source", choices=["kafka", "file"], default="kafka", help="Source streaming : kafka ou file")
    parser.add_argument("--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--starting-offsets", default="latest", choices=["earliest", "latest"])
    parser.add_argument("--trigger", default="5 seconds", help="Intervalle micro-batch (ex: '5 seconds')")
    parser.add_argument("--duration", type=int, default=45, help="Durée d'exécution en secondes (0 = infini)")
    parser.add_argument("--lake-root", default="lake", help="Racine du Data Lake (local ou s3a://lake)")
    args = parser.parse_args()

    spark = build_spark(args.source)
    bronze_raw_path = f"{args.lake_root}/bronze/orders_raw"
    checkpoint_bronze = f"{args.lake_root}/checkpoints/part4_bronze_raw"
    checkpoint_watermark = f"{args.lake_root}/checkpoints/part4_watermark_demo"

    print("=" * 72)
    print("PARTIE 4 : STRUCTURED STREAMING DEPUIS KAFKA")
    print("=" * 72)
    print(f"Source            : {args.source}")
    print(f"Topic / Chemin    : {args.topic if args.source == 'kafka' else 'lake/stream_input_part4'}")
    print(f"Sink Bronze JSON  : {bronze_raw_path}")
    print(f"Watermark         : 10 minutes sur event_time")
    print("=" * 72)

    # 1 & 2. Lecture du flux et parsing typé (from_json + TimestampType)
    if args.source == "kafka":
        raw_kafka_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "false")
            .load()
        )
        parsed_df = (
            raw_kafka_df
            .select(
                F.col("topic"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("kafka_timestamp"),
                F.from_json(F.col("value").cast("string"), ORDERS_SCHEMA).alias("data"),
            )
            .select(
                "data.*",
                "kafka_partition",
                "kafka_offset",
                "kafka_timestamp",
            )
            .withColumn("event_time", F.to_timestamp("event_time"))
        )
    else:
        stream_dir = os.path.join(args.lake_root, "stream_input_part4")
        prepare_local_stream_batches(stream_dir, os.path.join("data", "orders_history.jsonl"))
        parsed_df = (
            spark.readStream
            .schema(ORDERS_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(stream_dir)
            .withColumn("event_time", F.to_timestamp("event_time"))
        )

    # 3. Flux brut dans un sink console (outputMode="append")
    q_console_raw = (
        parsed_df
        .select("order_id", "restaurant_id", "city", "status", "amount_mad", "distance_km", "event_time")
        .writeStream
        .queryName("part4_console_raw_append")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 10)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 4. Écriture en parallèle du flux brut (JSON) dans lake/bronze/orders_raw/ avec checkpoint dédié
    q_bronze_json = (
        parsed_df
        .writeStream
        .queryName("part4_bronze_orders_raw")
        .format("json")
        .outputMode("append")
        .option("path", bronze_raw_path)
        .option("checkpointLocation", checkpoint_bronze)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 5. Nombre de commandes par ville et par statut (outputMode="complete")
    counts_by_city_status = (
        parsed_df
        .groupBy("city", "status")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_total_mad"),
        )
        .orderBy("city", "status")
    )

    q_console_complete = (
        counts_by_city_status
        .writeStream
        .queryName("part4_city_status_complete")
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .option("numRows", 30)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 6. Watermark de 10 minutes sur event_time + fenêtrage 5 min (update)
    # Tout événement arrivant avec 15 min de retard (event_time < max_event_time - 10 min) est ignoré.
    watermarked_counts = (
        parsed_df
        .withWatermark("event_time", "10 minutes")
        .groupBy(
            F.window("event_time", "5 minutes"),
            F.col("city"),
            F.col("status"),
        )
        .agg(F.count("*").alias("nb_commandes"))
    )

    q_watermark = (
        watermarked_counts
        .writeStream
        .queryName("part4_watermark_10min")
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("numRows", 20)
        .option("checkpointLocation", checkpoint_watermark)
        .trigger(processingTime=args.trigger)
        .start()
    )

    queries = [q_console_raw, q_bronze_json, q_console_complete, q_watermark]
    progress_snapshots = []

    try:
        if args.duration > 0:
            start = time.time()
            while time.time() - start < args.duration:
                time.sleep(3)
                for q in queries:
                    lp = q.lastProgress
                    if lp:
                        progress_snapshots.append({
                            "query": q.name,
                            "batchId": lp.get("batchId"),
                            "numInputRows": lp.get("numInputRows"),
                            "inputRowsPerSecond": lp.get("inputRowsPerSecond"),
                            "processedRowsPerSecond": lp.get("processedRowsPerSecond"),
                            "eventTime": lp.get("eventTime", {}),
                            "stateOperators": [
                                {
                                    "numRowsTotal": s.get("numRowsTotal"),
                                    "numRowsDroppedByWatermark": s.get("numRowsDroppedByWatermark"),
                                }
                                for s in lp.get("stateOperators", [])
                            ],
                        })
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\n[INFO] Arrêt demandé par l'utilisateur.")
    finally:
        for q in queries:
            if q.isActive:
                q.stop()

    os.makedirs("results", exist_ok=True)
    summary = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "source": args.source,
        "bronze_raw_path": bronze_raw_path,
        "watermark": "10 minutes",
        "late_event_15min_behavior": (
            "Un événement arrivant avec 15 minutes de retard a un event_time inférieur au watermark "
            "(max_event_time - 10 minutes). Spark le comptabilise dans numRowsDroppedByWatermark "
            "et ne met pas à jour l'état de la fenêtre correspondante."
        ),
        "progress_snapshots": progress_snapshots[-20:],
    }
    with open(os.path.join("results", "part4_streaming_results.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    print("[OK] Résumé Partie 4 enregistré dans results/part4_streaming_results.json")
    spark.stop()


if __name__ == "__main__":
    main()
