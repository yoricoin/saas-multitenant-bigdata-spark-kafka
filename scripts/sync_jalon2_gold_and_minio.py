#!/usr/bin/env python3
"""
1. Complète la table Delta Gold `lake/gold/kpi_city_10min/` avec les agrégats tumbling 10 min
   calculés depuis `lake/silver/orders_clean/` et enregistre `DESCRIBE HISTORY`.
2. Synchronise les couches Bronze, Silver, Gold et Checkpoints dans MinIO (`http://localhost:9000/lake`).
"""

import json
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path("scripts").resolve()))
import upload_to_minio_s3 as s3

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
if os.name == "nt" and os.path.exists(r"C:\hadoop\bin"):
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")


def materialize_delta_gold():
    spark = (
        SparkSession.builder
        .appName("SaaS_MultiTenant_Partie5_GoldDelta_Verify")
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    silver_df = spark.read.parquet("lake/silver/orders_clean")
    kpi_df = (
        silver_df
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

    gold_path = "lake/gold/kpi_city_10min"
    kpi_df.write.format("delta").mode("append").save(gold_path)

    gold_read = spark.read.format("delta").load(gold_path)
    print("\n=== GOLD DELTA TABLE (lake/gold/kpi_city_10min) ===")
    gold_read.orderBy("window_start", "city").show(20, truncate=False)

    abs_gold = os.path.abspath(gold_path).replace("\\", "/")
    hist_df = spark.sql(f"DESCRIBE HISTORY delta.`{abs_gold}`")
    print("=== DESCRIBE HISTORY ===")
    hist_df.select("version", "timestamp", "operation", "operationMetrics").show(20, truncate=False)

    payload = {
        "gold_row_count": gold_read.count(),
        "gold_rows": [
            {k: str(v) for k, v in r.asDict().items()}
            for r in gold_read.orderBy("window_start", "city").collect()
        ],
        "describe_history": [
            {
                "version": r["version"],
                "timestamp": str(r["timestamp"]),
                "operation": r["operation"],
                "operationMetrics": r["operationMetrics"],
            }
            for r in hist_df.select("version", "timestamp", "operation", "operationMetrics").collect()
        ],
    }
    Path("results/part5_delta_gold_verified.json").write_text(
        json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    spark.stop()


def sync_lake_to_minio():
    try:
        s3.s3_put("", b"")
    except Exception:
        pass

    lake_root = Path("lake")
    prefixes = [
        "bronze/orders_raw",
        "silver/orders_clean",
        "gold/kpi_city_10min",
        "gold/graph_analysis",
        "checkpoints/part5_silver_clean/offsets",
    ]
    uploaded = []
    for pref in prefixes:
        folder = lake_root / pref
        if not folder.exists():
            continue
        for fpath in sorted(folder.rglob("*")):
            if fpath.is_file() and not fpath.name.endswith(".crc"):
                rel_key = fpath.relative_to(lake_root).as_posix()
                s3.s3_put(rel_key, fpath.read_bytes())
                uploaded.append(f"{fpath.stat().st_size:>10d} B  lake/{rel_key}")

    listing_path = Path("results/minio_lake_recursive.txt")
    listing_path.write_text("\n".join(uploaded), encoding="utf-8")
    print(f"\n[OK] {len(uploaded)} objets synchronisés dans MinIO (bucket 'lake') -> {listing_path}")


if __name__ == "__main__":
    materialize_delta_gold()
    sync_lake_to_minio()
