#!/usr/bin/env python3
"""
Exécute toutes les opérations des Parties 1, 2 (RDD) et 3 (Spark SQL / DataFrames)
et garde la SparkSession ouverte en arrière-plan pour que vous puissiez naviguer
et prendre vos captures d'écran réelles sur http://localhost:4040 (Jobs, Stages, DAG, SQL/DataFrame).
"""

import json
import os
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
if os.name == "nt" and os.path.exists(r"C:\hadoop\bin"):
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")


def main():
    spark = (
        SparkSession.builder
        .appName("SaaS_MultiTenant_Jalon1_Parties_1_2_3")
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.port", "4040")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.python.worker.reuse", "false")
        .config("spark.driver.extraJavaOptions", "-Djava.library.path=C:/hadoop/bin")
        .config("spark.executor.extraJavaOptions", "-Djava.library.path=C:/hadoop/bin")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    orders_path = "lake/bronze/history/orders_history.jsonl"
    restaurants_path = "data/restaurants.json"

    # --- PARTIE 2 : RDD ---
    sc.setJobGroup("Partie2_RDD", "Partie 2 : Traitement Batch SparkCore (RDD - reduceByKey & takeOrdered)")
    raw_rdd = sc.textFile(orders_path)
    orders_rdd = raw_rdd.map(lambda line: json.loads(line))
    delivered_rdd = orders_rdd.filter(lambda o: o.get("status") == "DELIVERED")

    stats_by_city_rdd = (
        delivered_rdd
        .map(lambda o: (o["city"], (float(o["amount_mad"]), 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda sc_pair: (round(sc_pair[0], 2), sc_pair[1], round(sc_pair[0] / sc_pair[1], 2)))
    )
    _ = stats_by_city_rdd.collect()

    top5_rest = (
        delivered_rdd
        .map(lambda o: (o["restaurant_id"], 1))
        .reduceByKey(lambda a, b: a + b)
        .takeOrdered(5, key=lambda x: -x[1])
    )

    # --- PARTIE 3 : Spark SQL & DataFrames ---
    sc.setJobGroup("Partie3_SQL", "Partie 3 : Spark SQL, BroadcastHashJoin & Parquet Partitionné")
    orders_schema = StructType([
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
    restaurants_schema = StructType([
        StructField("restaurant_id", StringType(), False),
        StructField("name", StringType(), False),
        StructField("city", StringType(), False),
        StructField("category", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
    ])

    orders_df = spark.read.schema(orders_schema).json(orders_path)
    restaurants_df = spark.read.schema(restaurants_schema).json(restaurants_path)

    ca_city_df = (
        orders_df.filter(F.col("status") == "DELIVERED")
        .groupBy("city")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_total_mad"),
            F.round(F.avg("amount_mad"), 2).alias("panier_moyen_mad"),
        )
        .orderBy(F.col("ca_total_mad").desc())
    )
    _ = ca_city_df.collect()

    joined_df = (
        orders_df.filter(F.col("status") == "DELIVERED")
        .join(restaurants_df.select("restaurant_id", "name", "category"), on="restaurant_id", how="inner")
        .groupBy("city", "category")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_total_mad"),
            F.round(F.avg("amount_mad"), 2).alias("panier_moyen_mad"),
        )
        .orderBy("city", F.col("ca_total_mad").desc())
    )
    _ = joined_df.collect()

    cleaned_df = (
        orders_df.dropDuplicates(["order_id", "status"])
        .withColumn(
            "distance_band",
            F.when(F.col("distance_km") < 2.0, "court")
             .when(F.col("distance_km") <= 5.0, "moyen")
             .otherwise("long"),
        )
    )
    cleaned_df.write.mode("overwrite").partitionBy("city").parquet("lake/silver/orders_history")

    print("=" * 75)
    print("[SPARK UI PRÊT] Spark UI est maintenant actif sur : http://localhost:4040")
    print("Vous pouvez ouvrir votre navigateur et prendre toutes vos captures !")
    print("=" * 75, flush=True)

    # Garder la session ouverte pendant 1 heure pour les captures d'écran
    time.sleep(3600)


if __name__ == "__main__":
    main()
