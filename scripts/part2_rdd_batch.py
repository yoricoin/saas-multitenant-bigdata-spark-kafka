#!/usr/bin/env python3
"""
Partie 2 : Traitement batch avec SparkCore (RDD)
Objectif : Manipuler l'API bas niveau (RDD) sur l'historique de 50 000 commandes (orders_history.jsonl).

Étapes :
  1. Charger le fichier en RDD avec sc.textFile() et parser chaque ligne (json.loads).
  2. Avec filter, garder uniquement les commandes DELIVERED.
  3. Avec map + reduceByKey, calculer le chiffre d'affaires total par ville.
  4. Calculer le panier moyen par ville (somme et nombre en un seul passage avec reduceByKey / aggregateByKey).
  5. Afficher le top 5 des restaurants par nombre de commandes livrées (takeOrdered).
  6. Afficher le lineage avec toDebugString() et distinguer les transformations (lazy) des actions.
"""

import json
import os
import shutil
import sys
import time
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def get_orders_path():
    """Retourne le chemin du fichier orders_history.jsonl (dans lake/bronze/history/ ou data/)."""
    lake_local = os.path.join("lake", "bronze", "history", "orders_history.jsonl")
    data_local = os.path.join("data", "orders_history.jsonl")
    os.makedirs(os.path.dirname(lake_local), exist_ok=True)
    if not os.path.exists(lake_local) and os.path.exists(data_local):
        shutil.copy2(data_local, lake_local)
    return os.environ.get("ORDERS_HISTORY_PATH", lake_local)


def main():
    master_url = os.environ.get("SPARK_MASTER_URL", "local[*]")
    spark = (
        SparkSession.builder
        .appName("SaaS_MultiTenant_Partie2_SparkCore_RDD")
        .master(master_url)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.python.worker.reuse", "false")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    orders_path = get_orders_path()
    print("=" * 80)
    print("PARTIE 2 : TRAITEMENT BATCH AVEC SPARKCORE (RDD)")
    print(f"Fichier source : {orders_path}")
    print("=" * 80)

    t0 = time.perf_counter()

    # 1. Charger le fichier en RDD avec sc.textFile() et parser chaque ligne (json.loads)
    raw_lines_rdd = sc.textFile(orders_path)
    orders_rdd = raw_lines_rdd.map(lambda line: json.loads(line))

    total_events = orders_rdd.count()

    # 2. Avec filter, garder uniquement les commandes DELIVERED
    delivered_rdd = orders_rdd.filter(lambda order: order.get("status") == "DELIVERED")
    delivered_count = delivered_rdd.count()

    print(f"\n[1 & 2] Nombre total d'événements : {total_events:,}")
    print(f"        Commandes DELIVERED       : {delivered_count:,} ({delivered_count / total_events * 100:.2f}%)")

    # 3. Avec map + reduceByKey, calculer le chiffre d'affaires total par ville
    ca_by_city_rdd = (
        delivered_rdd
        .map(lambda o: (o["city"], float(o["amount_mad"])))
        .reduceByKey(lambda a, b: a + b)
    )
    ca_by_city = sorted(ca_by_city_rdd.collect(), key=lambda x: x[1], reverse=True)

    # 4. Calculer le panier moyen par ville (somme et nombre en un seul passage avec reduceByKey)
    sum_count_by_city_rdd = (
        delivered_rdd
        .map(lambda o: (o["city"], (float(o["amount_mad"]), 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda sc_pair: (round(sc_pair[0], 2), sc_pair[1], round(sc_pair[0] / sc_pair[1], 2)))
    )
    panier_stats = sorted(sum_count_by_city_rdd.collect(), key=lambda x: x[1][0], reverse=True)

    # Alternative avec aggregateByKey (pour démonstration complète)
    agg_by_city_rdd = (
        delivered_rdd
        .map(lambda o: (o["city"], float(o["amount_mad"])))
        .aggregateByKey(
            (0.0, 0),
            lambda acc, val: (acc[0] + val, acc[1] + 1),
            lambda acc1, acc2: (acc1[0] + acc2[0], acc1[1] + acc2[1]),
        )
        .mapValues(lambda sc_pair: round(sc_pair[0] / sc_pair[1], 2))
    )
    _ = agg_by_city_rdd.collect()

    print("\n[3 & 4] Tableau du Chiffre d'Affaires (CA) et du Panier Moyen par ville :")
    print("-" * 72)
    print(f"{'Ville':<16} | {'Nb Commandes':>14} | {'CA Total (MAD)':>18} | {'Panier Moyen (MAD)':>18}")
    print("-" * 72)
    for city, (ca_total, nb_cmd, panier_moy) in panier_stats:
        print(f"{city:<16} | {nb_cmd:>14,} | {ca_total:>18,.2f} | {panier_moy:>18,.2f}")
    print("-" * 72)

    # 5. Afficher le top 5 des restaurants par nombre de commandes livrées (takeOrdered)
    orders_per_rest_rdd = (
        delivered_rdd
        .map(lambda o: (o["restaurant_id"], 1))
        .reduceByKey(lambda a, b: a + b)
    )
    top5_restaurants = orders_per_rest_rdd.takeOrdered(5, key=lambda x: -x[1])

    print("\n[5] Top 5 des restaurants par nombre de commandes livrées (DELIVERED) :")
    print("-" * 45)
    print(f"{'Rang':<6} | {'Restaurant ID':<16} | {'Commandes Livrées':>17}")
    print("-" * 45)
    for rank, (rest_id, count) in enumerate(top5_restaurants, start=1):
        print(f"#{rank:<5} | {rest_id:<16} | {count:>17,}")
    print("-" * 45)

    # 6. Afficher le lineage avec toDebugString()
    lineage_bytes = sum_count_by_city_rdd.toDebugString()
    lineage_str = lineage_bytes.decode("utf-8") if isinstance(lineage_bytes, bytes) else str(lineage_bytes)

    print("\n[6] Lineage RDD (toDebugString()) :")
    print("-" * 80)
    print(lineage_str)
    print("-" * 80)

    print("Classification des opérations utilisées :")
    print("  * Transformations (Lazy - construisent le DAG sans exécution immédiate) :")
    print("      - sc.textFile()      : Crée le HadoopRDD initial")
    print("      - map()              : Applique json.loads ou projette (city, amount_mad)")
    print("      - filter()           : Filtre status == 'DELIVERED' (Narrow Transformation)")
    print("      - reduceByKey()      : Agrège par clé avec pré-agrégation map-side + Shuffle (Wide Transformation)")
    print("      - aggregateByKey()   : Agrège (somme, compte) en un seul passage (Wide Transformation)")
    print("      - mapValues()        : Calcule le panier moyen sans modifier le partitionnement")
    print("  * Actions (Eager - déclenchent la soumission d'un Job au DAGScheduler) :")
    print("      - count()            : Compte le nombre d'éléments")
    print("      - collect()          : Rapatrie les résultats agrégés vers le Driver")
    print("      - takeOrdered(5, ..) : Retourne les 5 meilleurs éléments triés")

    elapsed = time.perf_counter() - t0
    print(f"\n[TEMPS D'EXÉCUTION PARTIE 2 (RDD)] : {elapsed:.3f} secondes")

    # Sauvegarde des métriques pour la comparaison avec la Partie 3
    os.makedirs("results", exist_ok=True)
    summary = {
        "total_events": total_events,
        "delivered_count": delivered_count,
        "ca_panier_by_city": [
            {"city": city, "ca_total_mad": stats[0], "nb_commandes": stats[1], "panier_moyen_mad": stats[2]}
            for city, stats in panier_stats
        ],
        "top5_restaurants": [{"restaurant_id": r, "delivered_orders": c} for r, c in top5_restaurants],
        "lineage": lineage_str,
        "execution_time_seconds": round(elapsed, 3),
    }
    with open("results/part2_rdd_results.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    spark.stop()


if __name__ == "__main__":
    main()
