import os
import json
import time
import random
import uuid
import logging
import threading
from datetime import datetime, timezone, timedelta
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s [disaster] %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = [
    broker.strip()
    for broker in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
    if broker.strip()
]
TOPIC                   = os.getenv("KAFKA_TOPIC", "disaster.events")
DISASTER_INTERVAL_MIN   = float(os.getenv("DISASTER_INTERVAL_MIN", 20))
DISASTER_INTERVAL_MAX   = float(os.getenv("DISASTER_INTERVAL_MAX", 60))

# ── Geographic anchors ────────────────────────────────────────────────────────
# Every subject has a real (lat, lon) center and a spread radius in degrees.
# Spread is added as gaussian jitter so repeated events feel organic.

PORT_COORDS = {
    "Shanghai":    (31.23,  121.47, 0.3),
    "Singapore":   (1.29,   103.85, 0.2),
    "Rotterdam":   (51.92,    4.48, 0.2),
    "Hamburg":     (53.55,    9.99, 0.2),
    "Antwerp":     (51.22,    4.40, 0.2),
    "Los Angeles": (33.73, -118.26, 0.3),
    "Busan":       (35.10,  129.04, 0.2),
    "Dubai":       (25.27,   55.30, 0.2),
    "New York":    (40.67,  -74.01, 0.3),
    "Barcelona":   (41.35,    2.16, 0.2),
}

STRAIT_COORDS = {
    "Strait of Hormuz":    (26.57,  56.50, 0.8),
    "Strait of Malacca":   (2.50,  101.50, 1.5),
    "Bab-el-Mandeb":       (12.60,  43.50, 0.8),
    "Strait of Gibraltar": (35.97,  -5.45, 0.5),
    "English Channel":     (50.50,   1.00, 1.2),
    "Danish Straits":      (57.00,  10.50, 0.8),
    "Bosphorus":           (41.12,  29.05, 0.3),
    "Suez Canal":          (30.50,  32.35, 0.5),
    "Panama Canal":        (9.10,  -79.75, 0.4),
}

ROUTE_COORDS = {
    "North Atlantic route":       (45.00, -30.00, 5.0),
    "Trans-Pacific route":        (30.00, 170.00, 8.0),
    "Cape of Good Hope route":    (-35.00, 18.50, 4.0),
    "Indian Ocean route":         (5.00,   75.00, 6.0),
    "Mediterranean route":        (36.00,  15.00, 4.0),
    "Arctic route":               (75.00,  30.00, 5.0),
}

SEA_COORDS = {
    "North Sea":         (56.00,   3.00, 3.0),
    "Bay of Biscay":     (45.50,  -8.00, 3.0),
    "South China Sea":   (12.00, 114.00, 4.0),
    "Gulf of Aden":      (12.50,  47.00, 3.0),
    "Arabian Sea":       (16.00,  64.00, 5.0),
    "Philippine Sea":    (15.00, 130.00, 4.0),
    "Caribbean Sea":     (15.00, -75.00, 4.0),
    "Gulf of Mexico":    (24.00, -90.00, 3.5),
    "Tasman Sea":        (-35.00, 157.00, 4.0),
    "Mediterranean Sea": (36.00,  15.00, 5.0),
    "Red Sea":           (20.00,  38.00, 3.0),
}

TERMINAL_COORDS = {
    "Shanghai terminal":   (31.30, 121.90, 0.2),
    "Singapore terminal":  (1.26,  103.82, 0.2),
    "Rotterdam terminal":  (51.88,   4.05, 0.2),
    "Hamburg terminal":    (53.53,   9.95, 0.2),
    "Dubai terminal":      (25.01,  55.07, 0.2),
}

CYBER_COORDS = {
    "Port Management System — Rotterdam":   (51.92,  4.48, 0.1),
    "Booking Platform — Maersk Line":       (55.68,  12.57, 0.1),
    "Customs Clearance System — Singapore": (1.29,  103.85, 0.1),
    "Vessel Traffic System — Hamburg":      (53.55,   9.99, 0.1),
}

SHIP_COORDS = {}   # dynamic — filled from fleet topic if available; fallback random ocean


def _jitter(lat, lon, spread):
    return (
        lat + random.gauss(0, spread),
        lon + random.gauss(0, spread),
    )


# ── Disaster catalogue ────────────────────────────────────────────────────────
DISASTER_TYPES = {

    "port_closure": {
        "severity_range": (1, 5),
        "duration_hours_range": (4, 72),
        "coord_map": PORT_COORDS,
        "descriptions": [
            "Port {subject} closed due to labour strike.",
            "Port {subject} temporarily suspended due to equipment failure.",
            "Port {subject} under lockdown following security incident.",
            "Port {subject} operations halted for emergency dredging.",
        ],
    },

    "route_closure": {
        "severity_range": (2, 5),
        "duration_hours_range": (12, 168),
        "coord_map": ROUTE_COORDS,
        "descriptions": [
            "Commercial route '{subject}' suspended due to military activity.",
            "Route '{subject}' restricted: naval exercise in progress.",
            "Route '{subject}' blocked by grounded vessel.",
        ],
    },

    "strait_closure": {
        "severity_range": (3, 5),
        "duration_hours_range": (6, 96),
        "coord_map": STRAIT_COORDS,
        "descriptions": [
            "{subject} partially blocked by grounded bulk carrier.",
            "{subject} closed to transit: heightened geopolitical tensions.",
            "{subject} restricted to one-way traffic following collision.",
            "{subject} temporarily closed for emergency dredging operations.",
        ],
    },

    "severe_weather": {
        "severity_range": (1, 4),
        "duration_hours_range": (6, 48),
        "coord_map": SEA_COORDS,
        "descriptions": [
            "Severe storm warning issued for {subject} — Beaufort 10+.",
            "Tropical cyclone approaching {subject}: all vessels advised to shelter.",
            "Dense fog advisory in {subject}: reduced visibility to < 0.5 nm.",
            "Ice floe hazard reported in {subject}: icebreaker escort required.",
        ],
    },

    "ship_breakdown": {
        "severity_range": (1, 3),
        "duration_hours_range": (2, 48),
        "coord_map": None,   # dynamic: random ocean position (ship could be anywhere)
        "subjects": [
            "MSC Fortuna", "Ever Given", "Maersk Elba", "CMA CGM Titan",
            "OOCL Berlin", "Hapag Hamburg", "Evergreen Pearl", "NYK Olympus",
        ],
        "descriptions": [
            "Vessel {subject} reports main engine failure; drifting at {lat:.2f}°N {lon:.2f}°E.",
            "Vessel {subject} declaring emergency: electrical blackout.",
            "Vessel {subject} reports rudder damage; tug assistance requested.",
            "Vessel {subject} adrift after propeller entanglement.",
        ],
    },

    "cargo_incident": {
        "severity_range": (2, 5),
        "duration_hours_range": (1, 24),
        "coord_map": TERMINAL_COORDS,
        "descriptions": [
            "Dangerous goods fire reported at {subject}.",
            "Container spill at {subject}: hazmat team deployed.",
            "Crane collapse at {subject}: berths 3-7 temporarily closed.",
            "Reefer malfunction at {subject}: perishable cargo at risk.",
        ],
    },

    "cyber_attack": {
        "severity_range": (3, 5),
        "duration_hours_range": (12, 96),
        "coord_map": CYBER_COORDS,
        "descriptions": [
            "Ransomware attack on {subject}: manual operations in effect.",
            "DDoS attack disrupting {subject}: expect significant delays.",
            "Data breach detected in {subject}: system isolated for investigation.",
        ],
    },
}


def _random_ocean_pos():
    """Return a random position roughly in open ocean (for ship_breakdown)."""
    oceans = [
        (30.0, 160.0), (5.0, 80.0), (0.0, -30.0),
        (20.0, -40.0), (45.0, -25.0), (-20.0, 60.0),
    ]
    base_lat, base_lon = random.choice(oceans)
    return base_lat + random.gauss(0, 8), base_lon + random.gauss(0, 8)


def generate_disaster() -> dict:
    disaster_type = random.choice(list(DISASTER_TYPES.keys()))
    cfg           = DISASTER_TYPES[disaster_type]

    severity     = random.randint(*cfg["severity_range"])
    duration_h   = random.randint(*cfg["duration_hours_range"])
    coord_map    = cfg.get("coord_map")

    if coord_map is not None:
        subject = random.choice(list(coord_map.keys()))
        base_lat, base_lon, spread = coord_map[subject]
        center_lat, center_lon = _jitter(base_lat, base_lon, spread * 0.3)
    else:
        # ship_breakdown: random ocean, ship name as subject
        subject = random.choice(cfg["subjects"])
        center_lat, center_lon = _random_ocean_pos()

    description = random.choice(cfg["descriptions"]).format(
        subject=subject,
        lat=center_lat,
        lon=center_lon,
    )

    return {
        "event_type":     "disaster_event",
        "timestamp":      datetime.now(timezone.utc).isoformat(),
        "event_id":       str(uuid.uuid4()),
        "disaster_type":  disaster_type,
        "subject":        subject,
        "description":    description,
        "severity":       severity,
        "duration_hours": duration_h,
        "estimated_end":  (
            datetime.now(timezone.utc) + timedelta(hours=duration_h)
        ).isoformat(),
        "affected_area": {
            "center_lat": round(center_lat, 3),
            "center_lon": round(center_lon, 3),
            "radius_nm":  severity * random.randint(30, 150),
        },
        "advisory": _severity_advisory(severity),
    }


# Realtime timer: how many seconds before the disaster is resolved
SEVERITY_TIMER_SECS = {1: 5, 2: 15, 3: 30, 4: 45, 5: 60}

def _severity_advisory(severity: int) -> str:
    return {
        1: "Monitor situation. No rerouting expected.",
        2: "Minor delays possible. Review schedules.",
        3: "Moderate disruption. Consider alternative routes.",
        4: "Significant disruption. Rerouting strongly advised.",
        5: "Critical event. All transits suspended until further notice.",
    }[severity]


def wait_for_kafka(servers, retries=20, delay=5.0) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode() if k else None,
                acks="all", retries=3,
            )
            log.info("Connected to Kafka at %s", servers)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (%d/%d) — retrying in %.0fs", attempt, retries, delay)
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after %d attempts" % retries)


def publish_resolved(producer: KafkaProducer, original: dict):
    """Publish a disaster_resolved event for the given disaster."""
    resolved = {
        "event_type":    "disaster_resolved",
        "timestamp":     datetime.now(timezone.utc).isoformat(),
        "event_id":      original["event_id"],
        "disaster_type": original["disaster_type"],
        "subject":       original["subject"],
        "severity":      original["severity"],
        "affected_area": original["affected_area"],
        "message":       (
            f"[RESOLVED] {original['subject']} — "
            f"{original['disaster_type'].replace('_',' ').upper()} "
            f"(sev {original['severity']}) cleared after "
            f"{SEVERITY_TIMER_SECS[original['severity']]}s."
        ),
    }
    producer.send(TOPIC, key=resolved["event_id"], value=resolved)
    producer.flush()
    log.info("[RESOLVED] sev=%d | %s | %s — emergency cleared",
             resolved["severity"],
             resolved["disaster_type"].upper(),
             resolved["subject"])


def main():
    producer = wait_for_kafka(BOOTSTRAP_SERVERS)
    log.info("DisasterSimulator started — publishing to '%s'", TOPIC)

    while True:
        event = generate_disaster()
        producer.send(TOPIC, key=event["event_id"], value=event)
        producer.flush()
        # Schedule automatic resolution based on severity
        timer_secs = SEVERITY_TIMER_SECS[event["severity"]]
        t = threading.Timer(timer_secs, publish_resolved, args=(producer, event))
        t.daemon = True
        t.start()
        log.info("[SEV %d] %s | %s | center: %.2f,%.2f | %dh | %s",
                 event["severity"],
                 event["disaster_type"].upper(),
                 event["subject"],
                 event["affected_area"]["center_lat"],
                 event["affected_area"]["center_lon"],
                 event["duration_hours"],
                 event["advisory"])
        interval = random.uniform(DISASTER_INTERVAL_MIN, DISASTER_INTERVAL_MAX)
        log.info("Next event in %.0fs", interval)
        time.sleep(interval)


if __name__ == "__main__":
    main()
