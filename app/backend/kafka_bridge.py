"""Pont optionnel vers Apache Kafka et vérification TCP des services du cluster."""

import json
import socket


def check_tcp(host: str, port: int, timeout: float = 0.2) -> bool:
    """Retourne True si le port TCP répond localement."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def publish_to_kafka(events: list[dict], topic: str = "orders", bootstrap: str = "localhost:9092") -> bool:
    """Publie les événements sur Kafka si le broker est joignable, sinon retourne False."""
    if not check_tcp("127.0.0.1", 9092, timeout=0.2):
        return False
    try:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            request_timeout_ms=1500,
        )
        for ev in events:
            producer.send(topic, value=ev)
        producer.flush(timeout=2)
        producer.close()
        return True
    except Exception:
        return False
