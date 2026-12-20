#!/usr/bin/env python3
"""
Partie 1 : Mise en place du cluster et positionnement
- Lance une SparkSession connectée au Master (spark://spark-master:7077 par défaut en cluster,
  ou local[*] avec repli automatique en test hors conteneur).
- Affiche :
    * la version de Spark
    * le master
    * l'appName
    * le nombre de cœurs disponibles (sc.defaultParallelism)
"""

import os
import socket
import sys
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def is_master_reachable(host="spark-master", port=7077, timeout=1.5):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def create_spark_session(app_name="Partie1_Cluster_Positionnement"):
    master_url = os.environ.get("SPARK_MASTER_URL")
    if not master_url:
        master_url = "spark://spark-master:7077" if is_master_reachable() else "local[*]"
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master_url)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.python.worker.reuse", "false")
    )
    if master_url.startswith("spark://"):
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
            .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    return builder.getOrCreate()


def main():
    spark = create_spark_session("SaaS_MultiTenant_Partie1_Cluster")
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    print("=" * 72)
    print("PARTIE 1 : MISE EN PLACE DU CLUSTER ET POSITIONNEMENT")
    print("=" * 72)
    print(f"Version de Spark               : {spark.version}")
    print(f"Master configuré               : {sc.master}")
    print(f"Nom de l'application (appName) : {sc.appName}")
    print(f"Nombre de cœurs disponibles    : {sc.defaultParallelism} (sc.defaultParallelism)")
    print("=" * 72)

    # Test rapide de parallélisme distribué
    test_rdd = sc.parallelize(range(1, 1001), sc.defaultParallelism)
    total = test_rdd.sum()
    print(f"[TEST RDD] Somme de 1..1000 sur {test_rdd.getNumPartitions()} partitions = {total}")

    spark.stop()


if __name__ == "__main__":
    main()
