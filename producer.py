#!/usr/bin/env python3
"""
Générateur d'événements de commandes (orders) et du référentiel restaurants.json
pour le projet Écosystème Big Data 2 (SaaS Multi-Tenant).

Modes supportés :
  - --mode file --n 50000 : Génère orders_history.jsonl et restaurants.json
  - --mode kafka --rate 20 : Envoie les événements en continu dans le topic Kafka 'orders'

Simule volontairement :
  - ~5 % d'événements en retard (jusqu'à 15 minutes)
  - ~2 % de doublons (même order_id et même status)
"""

import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

CITIES = [
    ("Casablanca", 33.5731, -7.5898, "CAS"),
    ("Rabat", 34.0209, -6.8416, "RAB"),
    ("Marrakech", 31.6295, -7.9811, "MAR"),
    ("Tanger", 35.7595, -5.8340, "TAN"),
    ("Fès", 34.0181, -5.0078, "FES"),
    ("Agadir", 30.4278, -9.5981, "AGA"),
]

CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "salade", "dessert", "asiatique"]
STATUSES = ["CREATED", "PICKED_UP", "DELIVERED", "CANCELLED"]
STATUS_WEIGHTS = [0.20, 0.20, 0.50, 0.10]

RESTAURANT_PREFIXES = [
    "Dar", "Le Comptoir", "Maison", "Chez", "O'", "La Table", "Saveurs", "Bistro",
    "Royal", "Express", "Délices", "Palais", "Kiosque", "Corner", "Atelier"
]
RESTAURANT_SUFFIXES = [
    "Atlas", "Medina", "Océan", "Gourmet", "Bacha", "Zitoune", "Anfa", "Majorelle",
    "Kasbah", "Marina", "Oasis", "Sultan", "Détroit", "Menara", "Corniche"
]


def generate_restaurants(path="data/restaurants.json", count=200, seed=42):
    """Génère le fichier statique restaurants.json (200 lignes JSON Lines)."""
    os.makedirs(os.path.dirname(path) if os.path.dirname(path) else ".", exist_ok=True)
    rng = random.Random(seed)
    restaurants = []

    for i in range(1, count + 1):
        city_name, base_lat, base_lon, _ = rng.choice(CITIES)
        category = rng.choice(CATEGORIES)
        prefix = rng.choice(RESTAURANT_PREFIXES)
        suffix = rng.choice(RESTAURANT_SUFFIXES)
        rest_id = f"R-{i:03d}"
        record = {
            "restaurant_id": rest_id,
            "name": f"{prefix} {suffix} #{i}",
            "city": city_name,
            "category": category,
            "latitude": round(base_lat + rng.uniform(-0.04, 0.04), 6),
            "longitude": round(base_lon + rng.uniform(-0.04, 0.04), 6),
        }
        restaurants.append(record)

    with open(path, "w", encoding="utf-8") as f:
        for r in restaurants:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

    # Copier également à la racine si demandé
    if path != "restaurants.json":
        with open("restaurants.json", "w", encoding="utf-8") as f:
            for r in restaurants:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")

    print(f"[OK] {len(restaurants)} restaurants générés dans '{path}' et 'restaurants.json'.")
    return restaurants


def make_order_event(idx, restaurants, base_time, rng):
    """Crée un événement JSON conforme au schéma du sujet."""
    rest = rng.choice(restaurants)
    city_name = rest["city"]
    city_code = next(c[3] for c in CITIES if c[0] == city_name)

    order_id = f"ORD-{idx:07d}"
    customer_id = f"C-{rng.randint(1, 15000):05d}"
    status = rng.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0]
    items_count = rng.randint(1, 8)
    amount_mad = round(items_count * rng.uniform(28.0, 95.0), 2)
    distance_km = round(rng.uniform(0.5, 12.0), 2)
    courier_id = f"L-{city_code}-{rng.randint(1, 40):02d}"

    # Simulation d'environ 5 % d'événements en retard (jusqu'à 15 minutes)
    event_dt = base_time
    if rng.random() < 0.05:
        delay_seconds = rng.randint(60, 15 * 60)
        event_dt = base_time - timedelta(seconds=delay_seconds)

    return {
        "order_id": order_id,
        "restaurant_id": rest["restaurant_id"],
        "customer_id": customer_id,
        "city": city_name,
        "status": status,
        "amount_mad": amount_mad,
        "items_count": items_count,
        "distance_km": distance_km,
        "courier_id": courier_id,
        "event_time": event_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def generate_history_file(n=50000, output_path="data/orders_history.jsonl", seed=42):
    """Génère un fichier historique de n événements (avec ~5% retards et ~2% doublons)."""
    restaurants = generate_restaurants("data/restaurants.json", count=200, seed=seed)
    os.makedirs(os.path.dirname(output_path) if os.path.dirname(output_path) else ".", exist_ok=True)

    rng = random.Random(seed)
    start_time = datetime(2026, 11, 15, 8, 0, 0, tzinfo=timezone.utc)
    events = []
    recent_buffer = []

    idx = 1
    while len(events) < n:
        current_time = start_time + timedelta(seconds=idx * 2)
        # ~2 % de doublons (même order_id et même status)
        if recent_buffer and rng.random() < 0.02:
            dup_event = dict(rng.choice(recent_buffer))
            events.append(dup_event)
        else:
            ev = make_order_event(idx, restaurants, current_time, rng)
            events.append(ev)
            recent_buffer.append(ev)
            if len(recent_buffer) > 200:
                recent_buffer.pop(0)
            idx += 1

    with open(output_path, "w", encoding="utf-8") as f:
        for ev in events:
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")

    if output_path != "orders_history.jsonl":
        with open("orders_history.jsonl", "w", encoding="utf-8") as f:
            for ev in events:
                f.write(json.dumps(ev, ensure_ascii=False) + "\n")

    print(f"[OK] {len(events)} événements générés dans '{output_path}' et 'orders_history.jsonl'.")


def run_kafka_producer(bootstrap_servers, topic, rate=20, max_events=None):
    """Envoie les événements en continu dans Kafka à la cadence `rate` msg/s."""
    from kafka import KafkaProducer

    restaurants = generate_restaurants("data/restaurants.json", count=200)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )

    rng = random.Random()
    recent_buffer = []
    idx = 1
    sent = 0
    interval = 1.0 / float(rate) if rate > 0 else 0.05

    print(f"[KAFKA] Démarrage de l'envoi vers {bootstrap_servers} (topic='{topic}', rate={rate}/s)...")
    try:
        while max_events is None or sent < max_events:
            now_utc = datetime.now(timezone.utc)
            if recent_buffer and rng.random() < 0.02:
                ev = dict(rng.choice(recent_buffer))
            else:
                ev = make_order_event(idx, restaurants, now_utc, rng)
                recent_buffer.append(ev)
                if len(recent_buffer) > 200:
                    recent_buffer.pop(0)
                idx += 1

            producer.send(topic, key=ev["city"], value=ev)
            sent += 1
            if sent % (rate * 5) == 0:
                producer.flush()
                print(f"[KAFKA] {sent} événements envoyés (dernier order_id={ev['order_id']}, status={ev['status']})")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\n[KAFKA] Arrêt demandé par l'utilisateur.")
    finally:
        producer.flush()
        producer.close()
        print(f"[KAFKA] Total envoyé : {sent} événements.")


def main():
    parser = argparse.ArgumentParser(description="Générateur de commandes SaaS Multi-Tenant")
    parser.add_argument("--mode", choices=["file", "kafka"], default="file", help="Mode de génération: file ou kafka")
    parser.add_argument("--n", type=int, default=50000, help="Nombre d'événements à générer en mode file")
    parser.add_argument("--rate", type=int, default=20, help="Nombre d'événements par seconde en mode kafka")
    parser.add_argument("--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                        help="Serveur Kafka bootstrap")
    parser.add_argument("--topic", default="orders", help="Nom du topic Kafka")
    parser.add_argument("--output", default="data/orders_history.jsonl", help="Chemin du fichier de sortie en mode file")
    parser.add_argument("--max-events", type=int, default=None, help="Limite optionnelle d'événements en mode kafka")

    args = parser.parse_args()
    if args.mode == "file":
        generate_history_file(n=args.n, output_path=args.output)
    else:
        run_kafka_producer(
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            rate=args.rate,
            max_events=args.max_events,
        )


if __name__ == "__main__":
    main()
