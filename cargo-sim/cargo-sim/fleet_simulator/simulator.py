"""
FleetSimulator — demand-driven
===============================
Le navi NON si muovono in modo random. Ricevono le rotte dal RouteAssigner
tramite il topic fleet.assignments e navigano solo verso destinazioni assegnate.

Comportamento:
  - All'avvio ogni nave è docked nel suo porto di origine.
  - Quando arriva un assignment (ship_id corrisponde) la nave:
      * Se docked: parte immediatamente verso il porto di pickup,
        poi (automaticamente) verso il porto di delivery.
      * Se underway (diversion): aggiorna il prossimo waypoint target
        inserendo il porto di pickup come prossima tappa, poi delivery.
  - Le posizioni vengono sempre pubblicate su fleet.positions ogni secondo.
"""

import os
import json
import time
import math
import random
import logging
import threading
from datetime import datetime, timezone
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s [fleet] %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS   = os.getenv("KAFKA_BOOTSTRAP_SERVERS",  "kafka:29092")
POSITIONS_TOPIC     = os.getenv("KAFKA_TOPIC",              "fleet.positions")
ASSIGNMENTS_TOPIC   = os.getenv("ASSIGNMENTS_TOPIC",         "fleet.assignments")
NUM_SHIPS           = int(os.getenv("NUM_SHIPS",             5))
PUBLISH_INTERVAL    = float(os.getenv("PUBLISH_INTERVAL",   1.0))

# ── Ports ─────────────────────────────────────────────────────────────────────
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

SHIP_NAMES = [
    "MSC Fortuna", "Ever Given", "Maersk Elba", "CMA CGM Titan",
    "OOCL Berlin", "Hapag Hamburg", "Evergreen Pearl", "NYK Olympus",
    "Yang Ming Mars", "Cosco Horizon",
]

CARGO_TYPES = [
    "Electronics", "Automotive parts", "Textiles", "Food & beverages",
    "Chemicals", "Machinery", "Raw materials", "Consumer goods",
    "Pharmaceuticals", "Steel coils",
]

# ── Maritime waypoints (same as before) ───────────────────────────────────────
WP = {
    "malacca_s":     (1.20,   103.50),
    "malacca_n":     (5.60,   100.30),
    "suez_s":        (29.90,   32.55),
    "suez_n":        (31.25,   32.32),
    "hormuz":        (26.57,   56.50),
    "bab_el_mandeb": (12.60,   43.50),
    "gibraltar":     (35.97,   -5.45),
    "skagerrak":     (57.50,    9.50),
    "panama_p":      (8.90,   -79.60),
    "panama_a":      (9.37,   -79.90),
    "cape_good_hope":(-34.36,  18.48),
    "cape_agulhas":  (-34.83,  20.00),
    "indian_w":      (5.00,    65.00),
    "indian_e":      (5.00,    85.00),
    "indian_sw":     (-15.00,  55.00),
    "arabian_sea":   (15.00,   60.00),
    "red_sea_n":     (28.00,   34.50),
    "med_e":         (33.50,   28.00),
    "med_w":         (38.00,    5.00),
    "med_cen":       (35.50,   14.00),
    "atlantic_n":    (45.00,  -20.00),
    "atlantic_s":    (10.00,  -25.00),
    "atlantic_sw":   (-30.00, -30.00),
    "bay_biscay":    (45.50,   -8.00),
    "north_sea":     (56.00,    3.00),
    "pacific_n":     (35.00,  160.00),
    "pacific_ne":    (35.00, -150.00),
    "pacific_nw":    (30.00,  135.00),
    "pacific_e":     (10.00, -100.00),
    "pacific_eq":    (0.00,   170.00),
    "south_china":   (15.00,  115.00),
    "east_china":    (28.00,  125.00),
    "java_sea":      (-6.50,  112.00),
}

def wp(*names): return [WP[n] for n in names]

ROUTES = {
    ("Shanghai","Rotterdam"):    wp("east_china","south_china","malacca_s","malacca_n","indian_e","indian_w","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w","gibraltar","bay_biscay","atlantic_n","north_sea"),
    ("Shanghai","Hamburg"):      wp("east_china","south_china","malacca_s","malacca_n","indian_e","indian_w","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w","gibraltar","bay_biscay","atlantic_n","north_sea","skagerrak"),
    ("Shanghai","Antwerp"):      wp("east_china","south_china","malacca_s","malacca_n","indian_e","indian_w","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w","gibraltar","bay_biscay","atlantic_n","north_sea"),
    ("Shanghai","Barcelona"):    wp("east_china","south_china","malacca_s","malacca_n","indian_e","indian_w","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w"),
    ("Shanghai","Dubai"):        wp("east_china","south_china","malacca_s","malacca_n","indian_e","indian_w","arabian_sea","hormuz"),
    ("Shanghai","Los Angeles"):  wp("pacific_nw","pacific_n","pacific_ne"),
    ("Shanghai","New York"):     wp("pacific_nw","pacific_n","pacific_ne","pacific_e","panama_p","panama_a","atlantic_s","atlantic_n"),
    ("Shanghai","Singapore"):    wp("east_china","south_china","malacca_s"),
    ("Shanghai","Busan"):        wp("east_china",),
    ("Busan","Rotterdam"):       wp("east_china","south_china","malacca_s","malacca_n","indian_e","indian_w","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w","gibraltar","bay_biscay","atlantic_n","north_sea"),
    ("Busan","Hamburg"):         wp("east_china","south_china","malacca_s","malacca_n","indian_e","indian_w","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w","gibraltar","bay_biscay","atlantic_n","north_sea","skagerrak"),
    ("Busan","Los Angeles"):     wp("pacific_nw","pacific_n","pacific_ne"),
    ("Busan","New York"):        wp("pacific_nw","pacific_n","pacific_ne","pacific_e","panama_p","panama_a","atlantic_s","atlantic_n"),
    ("Busan","Dubai"):           wp("east_china","south_china","malacca_s","malacca_n","indian_e","indian_w","arabian_sea","hormuz"),
    ("Busan","Singapore"):       wp("east_china","south_china","malacca_s"),
    ("Singapore","Rotterdam"):   wp("malacca_n","indian_e","indian_w","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w","gibraltar","bay_biscay","atlantic_n","north_sea"),
    ("Singapore","Barcelona"):   wp("malacca_n","indian_e","indian_w","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w"),
    ("Singapore","Dubai"):       wp("malacca_n","indian_e","indian_w","arabian_sea","hormuz"),
    ("Singapore","Los Angeles"): wp("south_china","pacific_eq","pacific_ne"),
    ("Singapore","New York"):    wp("south_china","pacific_eq","pacific_e","panama_p","panama_a","atlantic_s","atlantic_n"),
    ("Dubai","Rotterdam"):       wp("hormuz","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w","gibraltar","bay_biscay","atlantic_n","north_sea"),
    ("Dubai","Hamburg"):         wp("hormuz","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w","gibraltar","bay_biscay","atlantic_n","north_sea","skagerrak"),
    ("Dubai","Barcelona"):       wp("hormuz","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w"),
    ("Dubai","New York"):        wp("hormuz","arabian_sea","bab_el_mandeb","red_sea_n","suez_s","suez_n","med_e","med_cen","med_w","gibraltar","atlantic_n"),
    ("Rotterdam","New York"):    wp("north_sea","atlantic_n"),
    ("Rotterdam","Los Angeles"): wp("north_sea","bay_biscay","atlantic_n","atlantic_s","atlantic_sw","panama_a","panama_p","pacific_e","pacific_ne"),
    ("Rotterdam","Barcelona"):   wp("north_sea","bay_biscay","atlantic_n","gibraltar","med_w"),
    ("Rotterdam","Hamburg"):     wp("north_sea","skagerrak"),
    ("Hamburg","New York"):      wp("skagerrak","north_sea","atlantic_n"),
    ("Hamburg","Los Angeles"):   wp("skagerrak","north_sea","bay_biscay","atlantic_n","atlantic_s","atlantic_sw","panama_a","panama_p","pacific_e","pacific_ne"),
    ("Hamburg","Antwerp"):       wp("skagerrak","north_sea"),
    ("Hamburg","Barcelona"):     wp("skagerrak","north_sea","bay_biscay","atlantic_n","gibraltar","med_w"),
    ("Antwerp","New York"):      wp("north_sea","atlantic_n"),
    ("Barcelona","New York"):    wp("med_w","gibraltar","atlantic_n"),
    ("New York","Los Angeles"):  wp("atlantic_n","panama_a","panama_p","pacific_e","pacific_ne"),
}

def _route_key(a, b):
    if (a,b) in ROUTES: return (a,b)
    if (b,a) in ROUTES: return (b,a)
    return None

def get_waypoints(origin, destination):
    key = _route_key(origin, destination)
    o_pos, d_pos = PORTS[origin], PORTS[destination]
    if key is None:
        log.warning("No route %s→%s, using direct", origin, destination)
        return [o_pos, d_pos]
    mid = list(ROUTES[key])
    if key[0] != origin:
        mid = list(reversed(mid))
    return [o_pos] + mid + [d_pos]

def bearing(lat1, lon1, lat2, lon2):
    la1,lo1,la2,lo2 = map(math.radians,[lat1,lon1,lat2,lon2])
    dlon = lo2-lo1
    x = math.sin(dlon)*math.cos(la2)
    y = math.cos(la1)*math.sin(la2)-math.sin(la1)*math.cos(la2)*math.cos(dlon)
    return (math.degrees(math.atan2(x,y))+360)%360

def haversine(lat1,lon1,lat2,lon2):
    dlon = antimeridian_delta(lon1, lon2)
    return math.hypot(lat2-lat1, dlon)

def wrap_lon(lon: float) -> float:
    """Normalise longitude to [-180, 180]."""
    return ((lon + 180) % 360) - 180

def antimeridian_delta(lon_from: float, lon_to: float) -> float:
    """
    Shortest signed longitude delta, taking the antimeridian into account.
    e.g. from 170 to -150 returns +40 (go east across 180), not -320.
    """
    delta = lon_to - lon_from
    if delta > 180:
        delta -= 360
    elif delta < -180:
        delta += 360
    return delta


# ── Ship ──────────────────────────────────────────────────────────────────────

class Ship:
    def __init__(self, ship_id: int):
        self.id           = f"SHIP-{ship_id:03d}"
        self.name         = SHIP_NAMES[ship_id % len(SHIP_NAMES)]
        self.speed_knots  = round(random.uniform(12, 20), 1)
        self.heading      = 0.0
        self.status       = "docked"
        self._dock_ticks  = 0
        self._lock        = threading.Lock()

        # Start docked at a random port
        port_names         = list(PORTS.keys())
        self.origin        = port_names[ship_id % len(port_names)]
        self.destination   = self.origin  # no destination yet
        lat0, lon0         = PORTS[self.origin]
        self.lat           = lat0 + random.gauss(0, 0.05)
        self.lon           = lon0 + random.gauss(0, 0.05)
        self.waypoints: list[tuple] = []

        # Current assignment info (for telemetry)
        self.current_order_id   = None
        self.current_company    = None
        self.cargo_type         = "empty"
        self.cargo_tons         = 0
        self.containers         = 0
        self.is_diversion       = False

        # Voyage queue: list of (pickup_port, delivery_port, order_meta)
        # The ship will navigate pickup→delivery in sequence
        self._voyage_queue: list[tuple] = []

    # ── Assignment handling ───────────────────────────────────────────────────

    def apply_assignment(self, assignment: dict):
        """Called from the Kafka consumer thread — thread-safe."""
        pickup   = assignment["pickup"]
        delivery = assignment["delivery"]
        cargo    = assignment["cargo"]

        with self._lock:
            self.current_order_id = assignment["order_id"]
            self.current_company  = assignment["company"]
            self.cargo_type       = cargo.get("category", "General")
            self.cargo_tons       = cargo.get("weight_tons", 0)
            self.containers       = cargo.get("containers", 0)
            self.is_diversion     = assignment["is_diversion"]

            if self.status == "docked" or not self.waypoints:
                # Start fresh: go to pickup, then delivery
                self._set_destination(pickup)
                self._voyage_queue = [(delivery, assignment)]
                self.status = "underway"
                self.speed_knots = round(random.uniform(14, 20), 1)
                log.info("%s [NEW VOYAGE] → pickup:%s → delivery:%s",
                         self.name, pickup, delivery)
            else:
                # Diversion: prepend pickup+delivery to queue
                self._voyage_queue.insert(0, (delivery, assignment))
                self._set_destination(pickup)
                log.info("%s [DIVERSION] inserting pickup:%s → delivery:%s",
                         self.name, pickup, delivery)

    def _set_destination(self, dest: str):
        """Recompute waypoints toward `dest` from current position."""
        # Find nearest port to current position as logical origin
        nearest = min(PORTS.keys(),
                      key=lambda p: haversine(self.lat, self.lon, *PORTS[p]))
        wps = get_waypoints(nearest, dest)
        # Skip the first waypoint (it's the nearest port, we're already past it)
        self.destination = dest
        self.waypoints   = wps[1:] if len(wps) > 1 else wps

    # ── Movement tick ─────────────────────────────────────────────────────────

    def move(self):
        with self._lock:
            if self.status == "docked":
                if self._dock_ticks > 0:
                    self._dock_ticks -= 1
                # Stay docked until an assignment arrives
                return

            if not self.waypoints:
                # Reached current destination
                self.origin = self.destination
                lat0, lon0  = PORTS.get(self.destination, (self.lat, self.lon))
                self.lat    = lat0 + random.gauss(0, 0.05)
                self.lon    = lon0 + random.gauss(0, 0.05)

                if self._voyage_queue:
                    # Move to next leg (delivery or next pickup)
                    next_dest, _meta = self._voyage_queue.pop(0)
                    self._set_destination(next_dest)
                    log.info("%s arrived at %s → now heading to %s",
                             self.name, self.origin, next_dest)
                else:
                    # All legs complete — dock and wait
                    self.status      = "docked"
                    self.speed_knots = 0
                    self.cargo_type  = "empty"
                    self.cargo_tons  = 0
                    self.containers  = 0
                    log.info("%s docked at %s — awaiting next assignment",
                             self.name, self.origin)
                return

            target_lat, target_lon = self.waypoints[0]
            dist = haversine(self.lat, self.lon, target_lat, target_lon)

            if dist < 0.4:
                self.waypoints.pop(0)
                return

            step = min(self.speed_knots * 0.2, dist)
            
            dlat = target_lat - self.lat
            # Use shortest-path longitude delta to handle antimeridian crossing
            dlon = antimeridian_delta(self.lon, target_lon)
            self.lat      = self.lat + (dlat/dist)*step + random.gauss(0, 0.003)
            self.lon      = wrap_lon(self.lon + (dlon/dist)*step + random.gauss(0, 0.003))
            self.heading  = bearing(self.lat, self.lon, target_lat, target_lon)

            if random.random() < 0.03:
                self.speed_knots = round(
                    max(8.0, min(22.0, self.speed_knots + random.gauss(0,1.2))), 1)

    def to_event(self) -> dict:
        with self._lock:
            return {
                "event_type":      "ship_position",
                "timestamp":       datetime.now(timezone.utc).isoformat(),
                "ship_id":         self.id,
                "name":            self.name,
                "status":          self.status,
                "position":        {"lat": round(self.lat,5), "lon": round(self.lon,5)},
                "heading":         round(self.heading, 1),
                "speed_knots":     self.speed_knots,
                "origin":          self.origin,
                "destination":     self.destination,
                "waypoints_left":  len(self.waypoints),
                "order_id":        self.current_order_id,
                "company":         self.current_company,
                "is_diversion":    self.is_diversion,
                "cargo": {
                    "type":       self.cargo_type,
                    "tons":       self.cargo_tons,
                    "containers": self.containers,
                },
            }


# ── Assignment consumer thread ────────────────────────────────────────────────

def assignment_consumer_thread(ships: dict[str, "Ship"]):
    consumer = None
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                ASSIGNMENTS_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode()),
                group_id="fleet-assignment-consumer",
                auto_offset_reset="latest",
                enable_auto_commit=True,
            )
            log.info("Assignment consumer connected.")
            break
        except NoBrokersAvailable:
            log.warning("Assignment consumer: not ready (%d/30)", attempt+1)
            time.sleep(5)

    if consumer is None:
        log.error("Assignment consumer could not connect.")
        return

    for msg in consumer:
        assignment = msg.value
        if assignment.get("event_type") != "route_assignment":
            continue
        ship_id = assignment.get("ship_id")
        ship = ships.get(ship_id)
        if ship is None:
            log.warning("Assignment for unknown ship %s — ignored", ship_id)
            continue
        ship.apply_assignment(assignment)


# ── Kafka producer helper ─────────────────────────────────────────────────────

def wait_for_kafka(servers, retries=20, delay=5.0) -> KafkaProducer:
    for attempt in range(1, retries+1):
        try:
            p = KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode() if k else None,
                acks="all", retries=3,
            )
            log.info("Producer connected to Kafka at %s", servers)
            return p
        except NoBrokersAvailable:
            log.warning("Kafka not ready (%d/%d), retry in %.0fs", attempt, retries, delay)
            time.sleep(delay)
    raise RuntimeError("Cannot connect to Kafka")


def main():
    producer = wait_for_kafka(BOOTSTRAP_SERVERS)
    ships_list = [Ship(i) for i in range(NUM_SHIPS)]
    ships_by_id = {s.id: s for s in ships_list}

    log.info("Fleet of %d ships initialised (all docked, waiting assignments)", NUM_SHIPS)
    for s in ships_list:
        log.info("  %s docked at %s", s.name, s.origin)

    # Start assignment consumer
    t = threading.Thread(
        target=assignment_consumer_thread, args=(ships_by_id,), daemon=True)
    t.start()

    while True:
        start = time.monotonic()
        for ship in ships_list:
            ship.move()
            event = ship.to_event()
            producer.send(POSITIONS_TOPIC, key=ship.id, value=event)
            log.debug("%s | %s→%s | %.4f,%.4f | hdg%.0f° | %s | wps:%d",
                      ship.name, ship.origin, ship.destination,
                      event["position"]["lat"], event["position"]["lon"],
                      event["heading"], ship.status, event["waypoints_left"])
        producer.flush()
        elapsed = time.monotonic() - start
        time.sleep(max(0.0, PUBLISH_INTERVAL - elapsed))


if __name__ == "__main__":
    main()
