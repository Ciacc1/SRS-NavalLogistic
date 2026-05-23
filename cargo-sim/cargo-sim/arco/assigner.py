"""
RouteAssigner
=============
Consuma:
  - fleet.positions   → mantiene lo stato aggiornato della flotta
  - cargo.orders      → riceve le richieste di consegna

Per ogni ordine sceglie la nave migliore tramite uno score composito e pubblica
su fleet.assignments un messaggio che il FleetSimulator consumerà per aggiornare
rotta e destinazione.

Logica di diversion (deviazione nave in transito)
--------------------------------------------------
Una nave in transito può essere deviata solo se:
  1. Ha completato meno del MAX_DIVERSION_PROGRESS % della rotta attuale
  2. Ha capacità residua sufficiente per il carico dell'ordine
  3. Lo score della deviazione supera quello di qualunque nave disponibile (docked)

Score composito (più basso = migliore):
  score = dist_to_origin * W_DIST
        + urgency_penalty(urgency) * W_URGENCY
        + diversion_penalty (solo se nave in transito) * W_DIVERSION
"""

import os
import json
import time
import math
import uuid
import logging
import threading
from datetime import datetime, timezone
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s [assigner] %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
POSITIONS_TOPIC     = os.getenv("FLEET_TOPIC",       "fleet.positions")
ORDERS_TOPIC        = os.getenv("CARGO_TOPIC",        "cargo.orders")
ASSIGNMENTS_TOPIC   = os.getenv("ASSIGNMENTS_TOPIC",  "fleet.assignments")

# ── Tuning knobs ──────────────────────────────────────────────────────────────
W_DIST              = 1.0    # peso distanza nave→porto carico
W_URGENCY           = 0.8    # peso urgenza ordine
W_DIVERSION         = 2.5    # penalità extra per deviare nave in transito
MAX_DIVERSION_PROGRESS = 0.40  # devia solo se ha completato < 40% del tragitto
MAX_CAPACITY_TONS   = 80_000   # capacità massima per nave (simulazione)

URGENCY_WEIGHT = {"low": 3.0, "medium": 1.5, "high": 0.5, "critical": 0.0}

# ── Shared fleet state ────────────────────────────────────────────────────────
fleet: dict[str, dict] = {}   # ship_id → latest position event
fleet_lock = threading.Lock()


def haversine_deg(lat1, lon1, lat2, lon2) -> float:
    """Fast approximate distance in degrees (good enough for scoring)."""
    return math.hypot(lat2 - lat1, lon2 - lon1)


def progress_ratio(ship: dict) -> float:
    """
    Estimate how far along the current voyage a ship is, as a fraction 0-1.
    Uses waypoints_left reported by the simulator as a proxy.
    Ships typically start with 15-20 waypoints; docked ships have 0.
    """
    wps = ship.get("waypoints_left", 0)
    # Heuristic: max route length ≈ 20 waypoints
    return max(0.0, 1.0 - wps / 20.0)


def score_ship(ship: dict, order: dict) -> tuple[float, bool]:
    """
    Return (score, is_diversion).
    Lower score = better candidate.
    Returns (inf, False) if the ship is ineligible.
    """
    if ship["status"] == "docked":
        # Available ship at a port
        pos     = ship["position"]
        o_lat, o_lon = _port_coords(order["origin"])
        dist    = haversine_deg(pos["lat"], pos["lon"], o_lat, o_lon)
        urgency = URGENCY_WEIGHT.get(order["urgency"], 1.0)
        score   = dist * W_DIST + urgency * W_URGENCY
        return score, False

    # Ship underway — evaluate diversion
    prog = progress_ratio(ship)
    if prog > MAX_DIVERSION_PROGRESS:
        return float("inf"), False

    # Capacity check: simple heuristic using cargo tons
    current_load = ship.get("cargo", {}).get("tons", 0)
    order_weight = order["cargo"]["weight_tons"]
    if current_load + order_weight > MAX_CAPACITY_TONS:
        return float("inf"), False

    pos     = ship["position"]
    o_lat, o_lon = _port_coords(order["origin"])
    dist    = haversine_deg(pos["lat"], pos["lon"], o_lat, o_lon)
    urgency = URGENCY_WEIGHT.get(order["urgency"], 1.0)
    score   = dist * W_DIST + urgency * W_URGENCY + W_DIVERSION
    return score, True


PORTS = {
    "Shanghai":    (31.23,  121.47),
    "Singapore":   (1.29,   103.85),
    "Rotterdam":   (51.92,    4.48),
    "Hamburg":     (53.55,    9.99),
    "Antwerp":     (51.22,    4.40),
    "Los Angeles": (33.73, -118.26),
    "Busan":       (35.10,  129.04),
    "Dubai":       (25.27,   55.30),
    "New York":    (40.67,  -74.01),
    "Barcelona":   (41.35,    2.16),
}

def _port_coords(name: str) -> tuple[float, float]:
    return PORTS.get(name, (0.0, 0.0))


def pick_best_ship(order: dict) -> tuple[dict | None, bool]:
    """Return (best_ship_event, is_diversion) or (None, False) if no ship available."""
    with fleet_lock:
        candidates = list(fleet.values())

    if not candidates:
        return None, False

    best_ship  = None
    best_score = float("inf")
    best_div   = False

    for ship in candidates:
        s, diversion = score_ship(ship, order)
        if s < best_score:
            best_score = s
            best_ship  = ship
            best_div   = diversion

    return best_ship, best_div


def build_assignment(order: dict, ship: dict, is_diversion: bool) -> dict:
    return {
        "event_type":    "route_assignment",
        "timestamp":     datetime.now(timezone.utc).isoformat(),
        "assignment_id": str(uuid.uuid4()),
        "ship_id":       ship["ship_id"],
        "ship_name":     ship["name"],
        "order_id":      order["order_id"],
        "company":       order["company"],
        "pickup":        order["origin"],
        "delivery":      order["destination"],
        "cargo":         order["cargo"],
        "urgency":       order["urgency"],
        "is_diversion":  is_diversion,
        "ship_was_at":   ship["origin"] if not is_diversion else "en-route",
        "reason":        (
            f"Diversion from {ship['origin']}→{ship['destination']} "
            f"({int(100*( 1 - ship.get('waypoints_left',0)/20 ))}% complete)"
            if is_diversion else
            f"Ship docked at {ship['origin']}, assigned to new voyage"
        ),
    }


# ── Kafka helpers ─────────────────────────────────────────────────────────────

def wait_for_kafka_producer(servers, retries=20, delay=5.0) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            p = KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode() if k else None,
                acks="all", retries=3,
            )
            log.info("Producer connected.")
            return p
        except NoBrokersAvailable:
            log.warning("Kafka not ready (%d/%d), retry in %.0fs", attempt, retries, delay)
            time.sleep(delay)
    raise RuntimeError("Cannot connect producer to Kafka")


def fleet_listener_thread():
    """Background thread: keeps `fleet` dict up to date from fleet.positions."""
    consumer = None
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                POSITIONS_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode()),
                group_id="assigner-fleet-listener",
                auto_offset_reset="latest",
                enable_auto_commit=True,
            )
            log.info("Fleet listener connected.")
            break
        except NoBrokersAvailable:
            log.warning("Fleet listener: Kafka not ready (%d/30)", attempt + 1)
            time.sleep(5)

    if consumer is None:
        log.error("Fleet listener could not connect — assigner will have no fleet state.")
        return

    for msg in consumer:
        event = msg.value
        if event.get("event_type") == "ship_position":
            with fleet_lock:
                fleet[event["ship_id"]] = event


def orders_consumer_loop(producer: KafkaProducer):
    """Main loop: consume cargo.orders, assign ships, publish assignments."""
    consumer = None
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                ORDERS_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode()),
                group_id="route-assigner",
                auto_offset_reset="latest",
                enable_auto_commit=True,
            )
            log.info("Orders consumer connected.")
            break
        except NoBrokersAvailable:
            log.warning("Orders consumer: Kafka not ready (%d/30)", attempt + 1)
            time.sleep(5)

    if consumer is None:
        log.error("Orders consumer could not connect.")
        return

    for msg in consumer:
        order = msg.value
        if order.get("event_type") != "cargo_order":
            continue

        log.info("New order %s | %s→%s | urgency=%s | %.0ft",
                 order["order_id"][:8],
                 order["origin"], order["destination"],
                 order["urgency"],
                 order["cargo"]["weight_tons"])

        # Wait briefly for fleet state to populate on startup
        if not fleet:
            log.info("Fleet state empty, waiting 3s...")
            time.sleep(3)

        ship, is_diversion = pick_best_ship(order)

        if ship is None:
            log.warning("No eligible ship for order %s — discarding", order["order_id"][:8])
            continue

        assignment = build_assignment(order, ship, is_diversion)

        producer.send(ASSIGNMENTS_TOPIC, key=ship["ship_id"], value=assignment)
        producer.flush()

        div_tag = "[DIVERSION]" if is_diversion else "[NEW VOYAGE]"
        log.info("%s → %s assigned to %s | pickup: %s | delivery: %s",
                 div_tag,
                 order["order_id"][:8],
                 ship["name"],
                 order["origin"],
                 order["destination"])


def main():
    producer = wait_for_kafka_producer(BOOTSTRAP_SERVERS)

    # Start fleet state listener in background
    t = threading.Thread(target=fleet_listener_thread, daemon=True)
    t.start()

    log.info("RouteAssigner started. Waiting for orders...")
    # Give the fleet listener a moment to populate initial state
    time.sleep(8)
    orders_consumer_loop(producer)


if __name__ == "__main__":
    main()
