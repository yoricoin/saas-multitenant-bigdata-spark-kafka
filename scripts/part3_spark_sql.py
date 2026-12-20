#!/usr/bin/env python3
"""
Partie 3 : Spark SQL et DataFrames
Objectif : Refaire et enrichir l'analyse avec l'API structurée.

Étapes :
  1. Lire orders_history.jsonl et restaurants.json en DataFrames avec un schéma explicite (StructType), sans inférence.
  2. Refaire le calcul de la Partie 2 (CA par ville) avec l'API DataFrame, puis en SQL (createOrReplaceTempView + spark.sql).
  3. Joindre les commandes au référentiel restaurants et calculer le CA par catégorie et par ville.
  4. Écrire une UDF distance_band(distance_km) qui retourne 'court' (< 2 km), 'moyen' (2 à 5 km) ou 'long' (> 5 km).
     Comparer ensuite avec une version sans UDF (when/otherwise) et mesurer la différence de performance.
  5. Écrire le résultat nettoyé en Parquet dans lake/silver/orders_history/, partitionné par city.
  6. Exécuter explain(True) sur la jointure et identifier : plan logique, plan optimisé par Catalyst et stratégie physique.
"""

import io
import json
import os
import sys
import time
from contextlib import redirect_stdout
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
if os.name == "nt" and os.path.exists(r"C:\hadoop\bin"):
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


# 1. Schémas explicites (StructType), sans inférence (inferSchema=False)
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


def main():
    master_url = os.environ.get("SPARK_MASTER_URL", "local[*]")
    spark = (
        SparkSession.builder
        .appName("SaaS_MultiTenant_Partie3_SparkSQL_DataFrames")
        .master(master_url)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.python.worker.reuse", "false")
        .config("spark.driver.extraJavaOptions", "-Djava.library.path=C:/hadoop/bin")
        .config("spark.executor.extraJavaOptions", "-Djava.library.path=C:/hadoop/bin")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    orders_path = os.environ.get("ORDERS_HISTORY_PATH", os.path.join("lake", "bronze", "history", "orders_history.jsonl"))
    if not os.path.exists(orders_path):
        orders_path = os.path.join("data", "orders_history.jsonl")

    restaurants_path = os.environ.get("RESTAURANTS_PATH", os.path.join("data", "restaurants.json"))
    silver_output_path = os.environ.get("SILVER_HISTORY_PATH", os.path.join("lake", "silver", "orders_history"))

    print("=" * 80)
    print("PARTIE 3 : SPARK SQL ET DATAFRAMES")
    print("=" * 80)

    t0 = time.perf_counter()

    # 1. Lecture avec schéma explicite (StructType)
    orders_df = spark.read.schema(ORDERS_SCHEMA).json(orders_path)
    restaurants_df = spark.read.schema(RESTAURANTS_SCHEMA).json(restaurants_path)

    print("\n[1] Schémas explicites chargés sans inférence :")
    orders_df.printSchema()
    restaurants_df.printSchema()

    # 2a. Calcul du CA et Panier Moyen par ville avec l'API DataFrame
    t_df_start = time.perf_counter()
    ca_city_df = (
        orders_df
        .filter(F.col("status") == "DELIVERED")
        .groupBy("city")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_total_mad"),
            F.round(F.avg("amount_mad"), 2).alias("panier_moyen_mad"),
        )
        .orderBy(F.col("ca_total_mad").desc())
    )
    print("\n[2a] CA et Panier Moyen par ville (API DataFrame) :")
    ca_city_df.show(truncate=False)
    t_df_elapsed = time.perf_counter() - t_df_start

    # 2b. Même calcul en Spark SQL (createOrReplaceTempView + spark.sql)
    orders_df.createOrReplaceTempView("orders")
    restaurants_df.createOrReplaceTempView("restaurants")

    ca_city_sql = spark.sql("""
        SELECT
            city,
            COUNT(*) AS nb_commandes,
            ROUND(SUM(amount_mad), 2) AS ca_total_mad,
            ROUND(AVG(amount_mad), 2) AS panier_moyen_mad
        FROM orders
        WHERE status = 'DELIVERED'
        GROUP BY city
        ORDER BY ca_total_mad DESC
    """)
    print("[2b] CA et Panier Moyen par ville (Spark SQL) :")
    ca_city_sql.show(truncate=False)

    # 3. Jointure des commandes au référentiel restaurants + CA par catégorie et par ville
    delivered_orders_df = orders_df.filter(F.col("status") == "DELIVERED")
    joined_df = delivered_orders_df.join(
        restaurants_df.select("restaurant_id", "name", "category", "latitude", "longitude"),
        on="restaurant_id",
        how="inner",
    )

    ca_category_city_df = (
        joined_df
        .groupBy("city", "category")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_total_mad"),
            F.round(F.avg("amount_mad"), 2).alias("panier_moyen_mad"),
        )
        .orderBy("city", F.col("ca_total_mad").desc())
    )
    print("[3] Chiffre d'affaires par ville et par catégorie (Top 15 lignes) :")
    ca_category_city_df.show(15, truncate=False)

    # 4. UDF distance_band(distance_km) vs expressions natives Catalyst (when/otherwise)
    def py_distance_band(distance_km):
        if distance_km is None:
            return "inconnu"
        if distance_km < 2.0:
            return "court"
        elif distance_km <= 5.0:
            return "moyen"
        else:
            return "long"

    distance_band_udf = F.udf(py_distance_band, StringType())

    # Benchmark avec UDF Python
    t_udf_0 = time.perf_counter()
    df_with_udf = orders_df.withColumn("distance_band", distance_band_udf(F.col("distance_km")))
    udf_counts = df_with_udf.groupBy("distance_band").count().collect()
    t_udf = time.perf_counter() - t_udf_0

    # Benchmark sans UDF (expressions natives when / otherwise)
    t_native_0 = time.perf_counter()
    df_with_native = orders_df.withColumn(
        "distance_band",
        F.when(F.col("distance_km") < 2.0, F.lit("court"))
         .when(F.col("distance_km") <= 5.0, F.lit("moyen"))
         .otherwise(F.lit("long"))
    )
    native_counts = df_with_native.groupBy("distance_band").count().collect()
    t_native = time.perf_counter() - t_native_0

    print("\n[4] Comparaison UDF Python vs Expressions Natives (when/otherwise) :")
    print(f"    - Temps avec UDF Python       : {t_udf:.3f} s  -> {[(r['distance_band'], r['count']) for r in udf_counts]}")
    print(f"    - Temps avec when/otherwise   : {t_native:.3f} s  -> {[(r['distance_band'], r['count']) for r in native_counts]}")
    speedup = t_udf / t_native if t_native > 0 else 1.0
    print(f"    - Accélération (when/otherwise) : x{speedup:.2f}")

    # 5. Écriture du résultat nettoyé et enrichi en Parquet dans lake/silver/orders_history/, partitionné par city
    cleaned_enriched_df = (
        orders_df
        .dropDuplicates(["order_id", "status"])
        .join(
            restaurants_df.select("restaurant_id", F.col("name").alias("restaurant_name"), "category"),
            on="restaurant_id",
            how="left",
        )
        .withColumn(
            "distance_band",
            F.when(F.col("distance_km") < 2.0, F.lit("court"))
             .when(F.col("distance_km") <= 5.0, F.lit("moyen"))
             .otherwise(F.lit("long"))
        )
        .withColumn("event_timestamp", F.to_timestamp("event_time"))
    )

    (
        cleaned_enriched_df
        .write
        .mode("overwrite")
        .partitionBy("city")
        .parquet(silver_output_path)
    )
    print(f"\n[5] Données nettoyées écrites en Parquet partitionné par 'city' dans : {silver_output_path}")

    # 6. Exécution de explain(True) sur la jointure
    print("\n[6] Plan d'exécution détaillé explain(True) sur la jointure commandes <-> restaurants :")
    print("-" * 80)
    buf = io.StringIO()
    with redirect_stdout(buf):
        ca_category_city_df.explain(True)
    explain_output = buf.getvalue()
    print(explain_output)
    print("-" * 80)

    total_elapsed = time.perf_counter() - t0
    print(f"[TEMPS D'EXÉCUTION GLOBAL PARTIE 3 (DataFrames/SQL)] : {total_elapsed:.3f} s (calcul CA seul : {t_df_elapsed:.3f} s)")

    # Sauvegarde des résultats et de la sortie explain(True)
    os.makedirs("results", exist_ok=True)
    with open("results/part3_explain_true.txt", "w", encoding="utf-8") as f:
        f.write(explain_output)

    part3_summary = {
        "ca_city_dataframe_time_sec": round(t_df_elapsed, 3),
        "total_part3_time_sec": round(total_elapsed, 3),
        "udf_time_sec": round(t_udf, 3),
        "native_when_time_sec": round(t_native, 3),
        "speedup_native_vs_udf": round(speedup, 2),
        "silver_output_path": silver_output_path,
        "ca_by_city": [row.asDict() for row in ca_city_df.collect()],
        "ca_by_category_city_top15": [row.asDict() for row in ca_category_city_df.limit(15).collect()],
    }
    with open("results/part3_sql_results.json", "w", encoding="utf-8") as f:
        json.dump(part3_summary, f, indent=2, ensure_ascii=False)

    spark.stop()


if __name__ == "__main__":
    main()
