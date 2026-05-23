import os
import json
import time
import random
import uuid
import logging
from datetime import datetime, timezone, timedelta
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s [cargo] %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = [
    broker.strip()
    for broker in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
    if broker.strip()
]
TOPIC                = os.getenv("KAFKA_TOPIC", "cargo.orders")
ORDER_INTERVAL_MIN   = float(os.getenv("ORDER_INTERVAL_MIN", 1))
ORDER_INTERVAL_MAX   = float(os.getenv("ORDER_INTERVAL_MAX", 5))

DESTINATIONS = [
    "Shanghai", "Singapore", "Rotterdam", "Hamburg", "Antwerp",
    "Los Angeles", "Busan", "Dubai", "New York", "Barcelona",
]

CARGO_CATEGORIES = [
    "Electronics", "Automotive parts", "Textiles", "Food & beverages",
    "Chemicals", "Machinery", "Raw materials", "Consumer goods",
    "Pharmaceuticals", "Steel coils", "Furniture", "Plastics",
]

URGENCY_LEVELS = ["low", "medium", "high", "critical"]
URGENCY_WEIGHTS = [30, 40, 20, 10]

COMPANIES = [
    "GlobalTrade Co.", "EuroFreight AG", "AsiaPacific Logistics",
    "TransOcean Inc.", "BlueSea Shipping", "NovaCargo Ltd.",
    "AlphaFreight Group", "OceanBridge Srl", "PolarRoute BV",
    "MedLink Carriers",
]


def generate_order() -> dict:
    containers     = random.randint(1, 500)
    weight_per_ctr = random.uniform(2, 30)           # tonnes per container
    total_weight   = round(containers * weight_per_ctr, 2)
    urgency        = random.choices(URGENCY_LEVELS, URGENCY_WEIGHTS)[0]

    # Deadline depends on urgency
    urgency_days = {"low": 30, "medium": 14, "high": 7, "critical": 2}
    deadline = (datetime.now(timezone.utc) + timedelta(days=urgency_days[urgency])).isoformat()

    origin      = random.choice(DESTINATIONS)
    destination = random.choice([d for d in DESTINATIONS if d != origin])

    return {
        "event_type":   "cargo_order",
        "timestamp":    datetime.now(timezone.utc).isoformat(),
        "order_id":     str(uuid.uuid4()),
        "company":      random.choice(COMPANIES),
        "origin":       origin,
        "destination":  destination,
        "cargo": {
            "category":   random.choice(CARGO_CATEGORIES),
            "containers": containers,
            "weight_tons": total_weight,
        },
        "urgency":      urgency,
        "deadline":     deadline,
        "special_handling": random.choices(
            [None, "refrigerated", "hazmat", "fragile", "oversized"],
            [60, 15, 10, 10, 5]
        )[0],
    }


def wait_for_kafka(servers: str, retries: int = 20, delay: float = 5.0) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode() if k else None,
                acks="all",
                retries=3,
            )
            log.info("Connected to Kafka at %s", servers)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (attempt %d/%d) — retrying in %.0fs", attempt, retries, delay)
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after %d attempts" % retries)


def main():
    producer = wait_for_kafka(BOOTSTRAP_SERVERS)
    log.info("CargoSimulator started — publishing to '%s'", TOPIC)

    while True:
        order = generate_order()
        producer.send(TOPIC, key=order["order_id"], value=order)
        producer.flush()
        log.info("Order %s | %s → %s | %d ctr | %.1ft | urgency=%s",
                 order["order_id"][:8],
                 order["origin"], order["destination"],
                 order["cargo"]["containers"],
                 order["cargo"]["weight_tons"],
                 order["urgency"])
        interval = random.uniform(ORDER_INTERVAL_MIN, ORDER_INTERVAL_MAX)
        time.sleep(interval)


if __name__ == "__main__":
    main()
