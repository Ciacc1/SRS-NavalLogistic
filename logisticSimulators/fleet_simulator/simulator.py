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
import asyncio
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer # Changed imports

logging.basicConfig(level=logging.INFO, format="%(asctime)s [fleet] %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = [
    broker.strip()
    for broker in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
    if broker.strip()
]
POSITIONS_TOPIC     = os.getenv("KAFKA_TOPIC",              "fleet.positions")
ASSIGNMENTS_TOPIC   = os.getenv("ASSIGNMENTS_TOPIC",       "fleet.assignments")
ACK_TOPIC           = os.getenv("ASSIGNMENT_ACK_TOPIC",    "fleet.assignment.ack")
DELIVERY_TOPIC      = os.getenv("DELIVERY_TOPIC",          "delivery.completed")
NUM_SHIPS           = int(os.getenv("NUM_SHIPS",           5))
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
    # --- MEDITERRANEO E EUROPA (Ottimizzati per evitare l'entroterra) ---
    "gibraltar":      (35.97,   -5.45),
    "med_w":          (38.00,    5.00),
    "med_cen":        (35.50,   14.00),
    "sicily":         (36.50,   15.00),  # Spostato leggermente a sud per sicurezza
    "malta_channel":  (36.20,   14.50),  # Cruciale per evitare la costa tunisina o sicula
    "italy_w":        (40.50,   12.00),
    "strait_messina": (38.25,   15.60),
    "med_e":          (33.50,   28.00),
    "suez_n":         (31.25,   32.32),
    "suez_s":         (29.90,   32.55),
    "biscay_west":    (46.00,  -15.00),
    "bay_biscay":     (45.50,  -10.00),
    "spain_north":    (44.50,   -9.50),  # Corretto per evitare la Galizia
    "portugal_coast": (37.00,  -10.00),
    "english_channel_w": (49.00, -5.50), # AGGIUNTO: evita che si tagli la Bretagna
    "english_channel_e": (50.60,  1.50), # AGGIUNTO: stretto di Dover
    "north_sea":      (55.00,    1.00),
    "skagerrak":      (57.50,    9.50),
    "baltic_sea":     (56.00,   20.00),
    "gdansk":         (54.50,   18.80),
    "cape_finisterre": (43.50, -9.50),

    # --- MAR ROSSO, GOLFO E OCEANO INDIANO ---
    "red_sea_n":      (28.00,   34.50),
    "red_sea_mid":    (20.00,   39.00),  # AGGIUNTO: punto centrale per evitare coste
    "aden":           (12.50,   44.50),
    "bab_el_mandeb":  (12.60,   43.50),
    "horn_of_africa": (11.50,   52.50),  # AGGIUNTO: evita che si tagli la punta della Somalia
    "somalia":        (5.00,    50.00),
    "hormuz":         (26.57,   56.50),
    "arabian_sea":    (15.00,   60.00),
    "indian_w":       (5.00,    65.00),
    "indian_e":       (5.00,    85.00),
    "sri_lanka_s":    (5.50,    80.00),  # AGGIUNTO: fondamentale per non attraversare l'India
    "indian_sw":      (-15.00,  55.00),
    "madagascar":     (-18.00,  50.00),
    "mozambique_ch":  (-20.00,  35.00),  # AGGIUNTO: passaggio nel canale

    # --- SUD-EST ASIATICO E PACIFICO ---
    "malacca_n":      (5.60,   100.30),
    "malacca_s":      (1.20,   103.50),
    "singapore_e":    (1.40,   104.50),  # AGGIUNTO: uscita sicura da Singapore
    "south_china":    (15.00,  115.00),
    "east_china":     (28.00,  125.00),
    "java_sea":       (-6.50,  112.00),
    "pacific_nw":     (30.00,  135.00),
    "pacific_n":      (35.00,  160.00),
    "pacific_ne":     (35.00, -150.00),
    "pacific_west":   (20.00,  150.00),
    "pacific_cen":    (15.00, -140.00),
    "pacific_e":      (10.00, -100.00),
    "pacific_eq":     (0.00,   170.00),

    # --- AFRICA E ATLANTICO SUD ---
    "cape_angola":    (-15.00,  12.00),
    "cape_good_hope": (-34.36,  18.48),
    "cape_agulhas":   (-34.83,  20.00),
    "atlantic_s":     (10.00,  -25.00),
    "atlantic_s_cen": (-20.00, -30.00),
    "atlantic_sw":    (-30.00, -30.00),
    "atlantic_n":     (45.00,  -20.00),
    "atlantic_e":     (48.00,  -25.00),

    # --- AMERICHE E CARAIBI ---
    "panama_p":       (8.90,   -79.60),
    "panama_a":       (9.37,   -79.90),
    "caribbean_e":    (15.00,  -60.00),
    "jamaica":        (18.00,  -77.00),
    "yucatan_passage":(21.50,  -85.50),  # AGGIUNTO: tra Messico e Cuba
    "florida_strait": (24.50,  -80.00),  # AGGIUNTO: uscita dal Golfo del Messico

}

# Segmenti intermedi per comporre le rotte
MACRO = {
    "SUEZ_TO_MALACCA": ["red_sea_mid", "bab_el_mandeb", "horn_of_africa", "indian_w", "sri_lanka_s", "malacca_n"],
    "MALACCA_TO_CHINA": ["malacca_s", "singapore_e", "south_china", "east_china"],
    "GIB_TO_SUEZ": ["med_w", "malta_channel", "med_cen", "med_e", "suez_n", "suez_s"],
    "NORTH_SEA_TO_GIB": ["north_sea", "english_channel_e", "english_channel_w", "cape_finisterre", "portugal_coast", "gibraltar"],
    "PANAMA_TO_EUROPE": ["panama_a", "atlantic_s", "portugal_coast", "cape_finisterre"],
    "US_EAST_TO_GIB": ["atlantic_n", "gibraltar"],
    "PACIFIC_TRANSIT": ["pacific_ne", "pacific_cen", "pacific_west"]
}

def wp(*args):
    flat_list = []
    for arg in args:
        if isinstance(arg, list):
            flat_list.extend(arg)  # Aggiunge i nomi dalla macro
        else:
            flat_list.append(arg)  # Aggiunge il nome singolo
            
    # TRADUZIONE: Converte ogni nome testuale nella tupla di coordinate (lat, lon)
    return [WP[nome] for nome in flat_list]

ROUTES = {
    # --- ASIA <-> EUROPA SETTENTRIONALE ---
    ("Shanghai", "Rotterdam"): wp(MACRO["MALACCA_TO_CHINA"][::-1], MACRO["SUEZ_TO_MALACCA"][::-1], MACRO["GIB_TO_SUEZ"][::-1], MACRO["NORTH_SEA_TO_GIB"][::-1]),
    
    ("Shanghai", "Hamburg"):   wp(MACRO["MALACCA_TO_CHINA"][::-1], MACRO["SUEZ_TO_MALACCA"][::-1], MACRO["GIB_TO_SUEZ"][::-1], MACRO["NORTH_SEA_TO_GIB"][::-1], "skagerrak"),
    
    ("Shanghai", "Antwerp"):   wp(MACRO["MALACCA_TO_CHINA"][::-1], MACRO["SUEZ_TO_MALACCA"][::-1], MACRO["GIB_TO_SUEZ"][::-1], MACRO["NORTH_SEA_TO_GIB"][::-1]),

    # --- ASIA <-> MEDITERRANEO ---
    ("Shanghai", "Barcelona"): wp(MACRO["MALACCA_TO_CHINA"][::-1], MACRO["SUEZ_TO_MALACCA"][::-1], "red_sea_n", "suez_s", "suez_n", "med_e", "med_cen", "malta_channel", "med_w"),
    
    ("Busan", "Barcelona"):    wp("east_china", MACRO["MALACCA_TO_CHINA"][::-1], MACRO["SUEZ_TO_MALACCA"][::-1], "red_sea_n", "suez_s", "suez_n", "med_e", "med_cen", "malta_channel", "med_w"),

    # --- MEDIO ORIENTE <-> EUROPA/USA ---
    ("Dubai", "Barcelona"):    wp("hormuz", "arabian_sea", "horn_of_africa", "bab_el_mandeb", "red_sea_mid", "red_sea_n", "suez_s", "suez_n", "med_e", "med_cen", "malta_channel", "med_w"),
    
    ("Dubai", "New York"):     wp("hormuz", "arabian_sea", "horn_of_africa", "bab_el_mandeb", "red_sea_mid", "red_sea_n", "suez_s", "suez_n", MACRO["GIB_TO_SUEZ"][::-1], "atlantic_n"),

    # --- ROTTE ATLANTICHE ---
    ("Rotterdam", "New York"): wp("north_sea", "english_channel_e", "english_channel_w", "atlantic_n"),
    
    ("Rotterdam", "Barcelona"): wp("north_sea", MACRO["NORTH_SEA_TO_GIB"], "med_w"),
    
    ("Barcelona", "New York"):  wp("med_w", "gibraltar", "atlantic_n"),

    # --- ROTTE PANAMA / PACIFICO ---
    ("Rotterdam", "Los Angeles"): wp("north_sea", MACRO["NORTH_SEA_TO_GIB"], "atlantic_s", "atlantic_sw", "panama_a", "panama_p", "pacific_e", "pacific_ne"),
    
    ("New York", "Los Angeles"):  wp("atlantic_n", "panama_a", "panama_p", "pacific_e", "pacific_ne"),

    ("New York", "Singapore"):    wp("atlantic_n", "atlantic_s", "panama_a", "panama_p", "pacific_e", "pacific_eq", "pacific_west", "singapore_e", "malacca_s"),

    # --- ROTTE DUBAI / SINGAPORE / BUSAN ---
    ("Dubai", "Singapore"):    wp("hormuz", "arabian_sea", "sri_lanka_s", "malacca_n", "malacca_s"),
    
    ("Dubai", "Busan"):        wp("hormuz", "arabian_sea", "sri_lanka_s", "malacca_n", "malacca_s", MACRO["MALACCA_TO_CHINA"]),

    ("Los Angeles", "Singapore"): wp("pacific_ne", MACRO["PACIFIC_TRANSIT"], "south_china", "java_sea", "malacca_s"),
    
    ("Los Angeles", "Dubai"):     wp("pacific_ne", MACRO["PACIFIC_TRANSIT"], "south_china", "indian_e", "indian_w", "hormuz"),

    # --- DUBAI ---
    ("Dubai", "Antwerp"):     wp("hormuz", "arabian_sea", MACRO["SUEZ_TO_MALACCA"][1:3], 
                                 "red_sea_mid", "red_sea_n", MACRO["GIB_TO_SUEZ"][::-1], 
                                 MACRO["NORTH_SEA_TO_GIB"][::-1]),
    
    ("Dubai", "Shanghai"):    wp("hormuz", "arabian_sea", "sri_lanka_s", "malacca_n", 
                                 MACRO["MALACCA_TO_CHINA"]),
    
    ("Dubai", "Hamburg"):     wp("hormuz", "arabian_sea", MACRO["SUEZ_TO_MALACCA"][1:3], 
                                 "red_sea_mid", "red_sea_n", MACRO["GIB_TO_SUEZ"][::-1], 
                                 MACRO["NORTH_SEA_TO_GIB"][::-1], "skagerrak"),

    # --- BARCELONA ---
    ("Barcelona", "Los Angeles"): wp("med_w", "gibraltar", "portugal_coast", "cape_finisterre", 
                                     "atlantic_s", "panama_a", "panama_p", "pacific_e", "pacific_ne"),
    
    ("Barcelona", "Antwerp"):     wp("med_w", "gibraltar", "portugal_coast", "cape_finisterre", 
                                     "english_channel_w", "english_channel_e", "north_sea"),

    # --- BUSAN ---
    ("Busan", "Hamburg"):     wp("east_china", MACRO["MALACCA_TO_CHINA"][::-1], 
                                 MACRO["SUEZ_TO_MALACCA"][::-1], MACRO["GIB_TO_SUEZ"][::-1], 
                                 MACRO["NORTH_SEA_TO_GIB"][::-1], "skagerrak"),

    # --- SINGAPORE ---
    ("Singapore", "Barcelona"): wp("malacca_n", "sri_lanka_s", "indian_w", "horn_of_africa", 
                                   "bab_el_mandeb", "red_sea_mid", "red_sea_n", "suez_s", 
                                   "suez_n", "med_e", "med_cen", "malta_channel", "med_w"),

    # --- ANTWERP ---
    ("Antwerp", "Barcelona"):   wp("north_sea", MACRO["NORTH_SEA_TO_GIB"], "med_w"),
    
    ("Antwerp", "Los Angeles"): wp("north_sea", "english_channel_e", "english_channel_w", 
                                   "cape_finisterre", "portugal_coast", "atlantic_s", 
                                   "panama_a", "panama_p", "pacific_e", "pacific_ne"),

    # --- ROTTERDAM ---
    ("Rotterdam", "Dubai"):     wp("north_sea", MACRO["NORTH_SEA_TO_GIB"], "med_w", 
                                   "malta_channel", "med_cen", "med_e", "suez_n", "suez_s", 
                                   "red_sea_mid", "bab_el_mandeb", "horn_of_africa", 
                                   "arabian_sea", "hormuz"),

    # --- SINGAPORE -> ROTTERDAM ---
    # Uscita da Malacca verso nord, aggiramento India, Suez e ingresso in Nord Europa
    ("Singapore", "Rotterdam"): wp("malacca_n", "sri_lanka_s", "indian_w", 
                                   "horn_of_africa", "bab_el_mandeb", "red_sea_mid", 
                                   "red_sea_n", MACRO["GIB_TO_SUEZ"][::-1], 
                                   MACRO["NORTH_SEA_TO_GIB"][::-1]),

    # --- LOS ANGELES -> SHANGHAI ---
    # Attraversamento del Pacifico e ingresso nel Mar Cinese Orientale
    ("Los Angeles", "Shanghai"): wp("pacific_ne", MACRO["PACIFIC_TRANSIT"], 
                                    "pacific_west", "east_china"),

    # --- SHANGHAI -> NEW YORK ---
    # Rotta complessa: Mar Cinese -> Filippine -> Pacifico Eq -> Panama -> Caraibi -> Costa Est USA
    ("Shanghai", "New York"):    wp("east_china", "south_china", "pacific_west", 
                                    "pacific_eq", "pacific_e", "panama_p", "panama_a", 
                                    "jamaica", "caribbean_e", "atlantic_n"),


    ("Los Angeles", "Hamburg"):  wp("pacific_ne", "pacific_e", "panama_p", "panama_a", 
                                    "jamaica", "caribbean_e", "atlantic_n", 
                                    "english_channel_w", "english_channel_e", "north_sea", "skagerrak"),

    ("Busan", "Rotterdam"): wp(     "east_china", 
                                    MACRO["MALACCA_TO_CHINA"][::-1], 
                                    MACRO["SUEZ_TO_MALACCA"][::-1], 
                                    MACRO["GIB_TO_SUEZ"][::-1], 
                                    MACRO["NORTH_SEA_TO_GIB"][::-1]),

    ("Busan", "Antwerp"): wp(
                                    "east_china", 
                                    MACRO["MALACCA_TO_CHINA"][::-1], 
                                    MACRO["SUEZ_TO_MALACCA"][::-1], 
                                    MACRO["GIB_TO_SUEZ"][::-1], 
                                    MACRO["NORTH_SEA_TO_GIB"][::-1]
    ),

    # Da Barcellona ad Amburgo (Uscita dal Med, risalita costa Atlantica fino al Mare del Nord)
    ("Barcelona", "Hamburg"):   wp("med_w", MACRO["NORTH_SEA_TO_GIB"][::-1], "skagerrak"),

    # Da New York ad Anversa (Attraversamento Atlantico, Canale della Manica, Mare del Nord)
    ("New York", "Antwerp"):    wp("atlantic_n", "english_channel_w", "english_channel_e", "north_sea"),

    # Da Amburgo a New York (Mare del Nord, discesa Canale della Manica, traversata Atlantica)
    ("Hamburg", "New York"):    wp("skagerrak", "north_sea", "english_channel_e", "english_channel_w", "atlantic_n"),

    # Da Anversa a Singapore (Discesa Europa, Suez, Mar Rosso, Oceano Indiano, Stretto di Malacca)
    ("Antwerp", "Singapore"):   wp(MACRO["NORTH_SEA_TO_GIB"], MACRO["GIB_TO_SUEZ"], "red_sea_n", MACRO["SUEZ_TO_MALACCA"], "malacca_s"),

    ("Hamburg", "Singapore"):   wp("skagerrak", MACRO["NORTH_SEA_TO_GIB"], MACRO["GIB_TO_SUEZ"], "red_sea_n", MACRO["SUEZ_TO_MALACCA"], "malacca_s")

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
        self.capacity_teu = random.randint(15000, 24000)
        # Start docked at a random port
        port_names         = list(PORTS.keys())
        self.origin        = port_names[ship_id % len(port_names)]
        self.destination   = self.origin  # no destination yet
        lat0, lon0         = PORTS[self.origin]
        self.lat           = lat0 + random.gauss(0, 0.05)
        self.lon           = lon0 + random.gauss(0, 0.05)
        self.waypoints: list[tuple] = []

        # --- VRP logic update ---
        # Un dizionario per tenere traccia di cosa c'è attualmente nella stiva (order_id -> cargo_dict)
        self.cargo_manifest = {}  
        
        # Il task corrente che la nave sta andando ad eseguire
        self.current_stop = None  
        
        # Voyage queue: ora è una lista di "Stops" (es. {"port": "...", "action": "pickup/delivery", ...})
        self._voyage_queue: list[dict] = []


    #Main ship coroutine
    async def run_lifecycle(self, producer):
        """coroutine principale della nave."""
        log.info(f"[{self.name}] Iniziato ciclo di vita asincrono.")
        while True:
            try:
                # 1. Move step
                if self.status != "holding":
                    self.move_step(producer) 
                
                # 2. Publish position
                event = self.to_event()
                # AIOKafka send is asynchronous
                await producer.send(POSITIONS_TOPIC, key=str(self.id), value=event) 
                
                # 3. Yield control to the event loop
                await asyncio.sleep(PUBLISH_INTERVAL)
            except Exception as e:
                log.error(f"Errore nel lifecycle di {self.name}: {e}")
                await asyncio.sleep(1) # Prevent tight error loops


    # ── Assignment handling ───────────────────────────────────────────────────
    def apply_assignment(self, assignment: dict):
        stops = assignment.get("stops", [])
        if not stops:
            return

        if self.status in ["holding", "rerouted"]:
            log.warning("%s [ASSIGNMENT] Incarico ignorato perché la nave è in emergenza (%s)", self.name, self.status)
            return

        # ==========================================
        # 🧠 DYNAMIC ROUTING & ROUTE VALIDATION
        # ==========================================
        for s in stops:
            if "action" in s:
                s["action"] = str(s["action"]).lower().strip()

        new_pickups = [s["order_id"] for s in stops if s["action"] == "pickup"]
        new_deliveries = [s["order_id"] for s in stops if s["action"] == "delivery"]

        # Controllo Anti-Amnesia (Ordini GIÀ fisicamente a bordo)
        if self.cargo_manifest:
            missing_onboard = [oid for oid in self.cargo_manifest.keys() if oid not in new_deliveries]
            if missing_onboard:
                log.error("%s [REJECTED] Il VRP ha dimenticato di consegnare ordini già in stiva: %s", self.name, missing_onboard)
                return

        # Controllo Rotte Orfane (Pickup assegnati senza Delivery)
        missing_future = [oid for oid in new_pickups if oid not in new_deliveries]
        if missing_future:
            log.error("%s [REJECTED] Il VRP ha assegnato un Pickup senza la rotta di Delivery per: %s", self.name, missing_future)
            return

        new_first_stop = stops[0]

        if self.current_stop and self.current_stop["port"] == new_first_stop["port"]:
            # Stiamo già andando in quel porto. 
            #  AGGIORNIAMO IL CURRENT STOP in caso ci siano nuovi pacchi da gestire lì!
            self.current_stop = new_first_stop
            
            # Aggiorniamo la coda futura
            self._voyage_queue = stops[1:]
            
        else:
            # È una destinazione completamente diversa, giriamo la nave
            self._voyage_queue = stops
            self.current_stop = self._voyage_queue.pop(0)
            self._set_destination(self.current_stop["port"])
            self.status = "underway"
            self.speed_knots = round(random.uniform(14, 20), 1)
        
        log.info("%s [NEW ROUTE] Prossima tappa: %s (%s)",
                 self.name, self.current_stop["port"], self.current_stop["action"])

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

    async def move_step(self, producer: AIOKafkaProducer = None):
        """Calcola la posizione asincronamente e invia gli eventi di delivery."""
        
        # Ignora il tick di movimento se in holding (emergenza meteo)
        if self.status == "holding":
            return
            
        if self.status == "docked":
            if getattr(self, '_dock_ticks', 0) > 0:
                self._dock_ticks -= 1
            # Stay docked until an assignment arrives
            return

        if not self.waypoints:
            # Reached current destination
            self.origin = self.destination
            lat0, lon0  = PORTS.get(self.destination, (self.lat, self.lon))
            self.lat    = lat0 + random.gauss(0, 0.05)
            self.lon    = lon0 + random.gauss(0, 0.05)

            # 1. Eseguiamo l'azione della tappa appena raggiunta
            if getattr(self, 'current_stop', None):
                action = str(self.current_stop.get("action", "")).lower().strip()
                order_id = self.current_stop.get("order_id")
                cargo = self.current_stop.get("cargo", {})
                company = self.current_stop.get("company", "Unknown")

                if action == "pickup":
                    cargo_info = cargo.copy()
                    delivery_stop = next((s for s in getattr(self, '_voyage_queue', []) if s["action"] == "delivery" and s["order_id"] == order_id), None)
                    if delivery_stop:
                        cargo_info["delivery"] = delivery_stop["port"]
                    
                    self.cargo_manifest[order_id] = cargo_info
                    log.info("%s [PICKUP] caricato ordine %s a %s", self.name, order_id[:8], self.origin)
                    
                elif action == "delivery":
                    if order_id in self.cargo_manifest:
                        del self.cargo_manifest[order_id] # Svuota lo spazio in stiva
                        
                    log.info("%s [DELIVERY] consegnato ordine %s a %s", self.name, order_id[:8] if order_id else "?", self.origin)
                    
                    # --- CAMBIAMENTO ASINCRONO CRUCIALE ---
                    if producer and order_id:
                        delivery_event = {
                            "event_type": "delivery_completed",
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                            "order_id": order_id,
                            "ship_id": self.id,
                            "ship_name": self.name,
                            "company": company,
                            "delivery_port": self.origin,
                            "cargo": cargo,
                        }
                        # Aggiungiamo 'await' e togliamo 'producer.flush()'
                        await producer.send(DELIVERY_TOPIC, key=self.id, value=delivery_event)

            # 2. Passiamo alla prossima tappa VRP se presente
            if getattr(self, '_voyage_queue', []):
                self.current_stop = self._voyage_queue.pop(0)
                # NOTA: Assicurati di avere il metodo _set_destination nella classe Ship!
                self._set_destination(self.current_stop["port"]) 
                log.debug("%s riparte verso %s per azione: %s", self.name, self.current_stop["port"], self.current_stop["action"])
            else:
                # Tutte le tappe del VRP completate
                self.status      = "docked"
                self.speed_knots = 0
                self.current_stop = None
                log.info("%s ha completato il Route Manifest. In attesa (docked) a %s", self.name, self.origin)
            return

        # =======================================
        # FISICA DI MOVIMENTO (Invariata)
        # =======================================
        target_lat, target_lon = self.waypoints[0]
        dist = haversine(self.lat, self.lon, target_lat, target_lon)

        if dist < 0.1:
            self.waypoints.pop(0)
            if self.status == "rerouted":
                # Non la sblocchiamo alla cieca. La rimettiamo in attesa.
                # Sarà l'Observer a sbloccarla se il pericolo è davvero superato!
                self.status = "holding" 
                log.info(f"📍 {self.name} ha raggiunto il waypoint evasivo. In attesa di valutazione Observer (Holding).")
            return

        step = min(self.speed_knots * 0.2, dist)
        dlat = target_lat - self.lat
        dlon = antimeridian_delta(self.lon, target_lon)
        self.lat      = self.lat + (dlat/dist)*step + random.gauss(0, 0.003)
        self.lon      = wrap_lon(self.lon + (dlon/dist)*step + random.gauss(0, 0.003))
        self.heading  = bearing(self.lat, self.lon, target_lat, target_lon)

        if random.random() < 0.03:
            self.speed_knots = round(max(8.0, min(22.0, self.speed_knots + random.gauss(0,1.2))), 1)

    def to_event(self) -> dict:
    
        total_tons = sum(c.get("weight_tons", 0) for c in self.cargo_manifest.values())
        formatted_waypoints = [{"lat": round(lat, 5), "lon": round(lon, 5)} for lat, lon in self.waypoints]
    
        # Prepariamo la lista dei carichi attuali per la dashboard
        manifest_data = []
        for oid, c in self.cargo_manifest.items():
            manifest_data.append({
                "order_id": oid,
                "weight": c.get("weight_tons", 0),
                "type": c.get("category", "General"),
                "pickup": c.get("pickup", self.origin), # Dove l'ha preso (o dove si trova ora)
                "delivery": c.get("delivery", "Sconosciuta") # Dove deve portarlo
            })
        
        full_task_queue = []
        if getattr(self, 'current_stop', None):
            full_task_queue.append(self.current_stop)
        if getattr(self, '_voyage_queue', None):
            full_task_queue.extend(self._voyage_queue)
            # Aggiungi questa informazione al tuo log esistente
            log.info(f"elenco tappe future per {self.name}: {[t.get('action') + ' at ' + t.get('port') for t in self._voyage_queue]} | 📦 Pacchi a bordo: {len(self.cargo_manifest)}")        
            
        return {
            "event_type":      "ship_position",
            "timestamp":       datetime.now(timezone.utc).isoformat(),
            "ship_id":         self.id,
            "name":            self.name,
            "capacity_teu":    self.capacity_teu,
            "status":          self.status,
            "position":        {"lat": round(self.lat,5), "lon": round(self.lon,5)},
            "heading":         round(self.heading, 1),
            "speed_knots":     self.speed_knots,
            "origin":          self.origin,
            "destination":     self.destination,
            "waypoints_left":  formatted_waypoints,
            "active_orders":   list(self.cargo_manifest.keys()),"cargo": {
                "current_load_tons": total_tons,
                "items": manifest_data
            },
            "cargo_manifest":  self.cargo_manifest,
            # Informazioni sulla tappa attuale e piano di viaggio
            "current_task":    self.current_stop if self.current_stop else None,
            "task_queue":      full_task_queue,
        }

async def assignment_consumer_task(ships_by_id: dict, producer: AIOKafkaProducer):
    consumer = None
    
    # ── FIX: Retry loop per aspettare che il topic venga creato ──
    started = False
    while not started:
        try:
            # IL CONSUMER VA CREATO QUI DENTRO!
            consumer = AIOKafkaConsumer(
                ASSIGNMENTS_TOPIC, bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
            )
            await consumer.start()
            started = True
            log.info(f"✅ Consumer collegato a {ASSIGNMENTS_TOPIC}")
        except Exception as e:
            log.warning(f"⏳ Topic {ASSIGNMENTS_TOPIC} non ancora pronto ({type(e).__name__}). Riprovo tra 3s...")
            if consumer:
                await consumer.stop() # Spegniamo l'oggetto bruciato
            await asyncio.sleep(3)
    # ─────────────────────────────────────────────────────────────

    try:
        async for msg in consumer:
            assignment = msg.value
            ship_id = assignment.get("ship_id")
            if ship_id in ships_by_id:
                
                ships_by_id[ship_id].apply_assignment(assignment)
        
                # Estraiamo l'ID del primo ordine come riferimento per l'ACK, o usiamo un default
                stops = assignment.get("stops", [])
                first_order_id = stops[0].get("order_id") if stops else "vrp-multi-order"

                ack = {
                    "event_type": "assignment_acknowledged",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "assignment_id": assignment.get("assignment_id", f"vrp-{int(time.time())}"),
                    "ship_id": ship_id,
                    "order_id": first_order_id, 
                    "status": "accepted",
                    "pickup": "vrp-route",
                    "delivery": "vrp-route",
                }
                await producer.send_and_wait(ACK_TOPIC, key=ship_id, value=ack)
                log.info("%s sent acknowledgment for assignment %s", ships_by_id[ship_id].name, assignment["assignment_id"][:8])

    except Exception as e:
        log.error(f"Errore critico in assignment_consumer_task: {e}")
    finally:
        if consumer:
            await consumer.stop()

SYSTEM_COMMANDS_TOPIC = os.getenv("SYSTEM_COMMANDS_TOPIC", "system_commands")

# ── Assignment consumer ────────────────────────────────────────────────
# ── System commands consumer ────────────────────────────────────────────────
async def system_commands_consumer_task(ships_list: list, ships_by_id: dict, producer: AIOKafkaProducer):
    consumer = None
    
    # ── FIX: Retry loop per aspettare che il topic venga creato ──
    started = False
    while not started:
        try:
            # IL CONSUMER VA CREATO QUI DENTRO!
            consumer = AIOKafkaConsumer(
                SYSTEM_COMMANDS_TOPIC, bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id="fleet-simulator-syscmds",
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
            )
            await consumer.start()
            started = True
            log.info(f"✅ Consumer collegato a {SYSTEM_COMMANDS_TOPIC}")
        except Exception as e:
            log.warning(f"⏳ Topic {SYSTEM_COMMANDS_TOPIC} non ancora pronto ({type(e).__name__}). Riprovo tra 3s...")
            if consumer:
                await consumer.stop() # Spegniamo l'oggetto bruciato
            await asyncio.sleep(3)
    # ─────────────────────────────────────────────────────────────

    try:
        # TUTTO IL CODICE DEVE STARE DENTRO QUESTO CICLO
        async for msg in consumer:
            try:
                command_data = msg.value
                log.info(f"📥 [SYSTEM COMMAND] Ricevuto raw payload: {json.dumps(command_data)}")

                cmd_type = command_data.get("command")

                # ==========================================
                # 1. COMANDO SPAWN (Non ha bisogno di una nave esistente)
                # ==========================================
                if cmd_type == "spawn_ship":
                    port_name = command_data.get("port", "Shanghai")
                    new_ship_name = command_data.get("ship_name")
                    new_id = len(ships_list)
                    new_ship = Ship(new_id)

                    if new_ship_name:
                        new_ship.name = new_ship_name

                    if port_name in PORTS:
                        new_ship.origin = port_name
                        new_ship.destination = port_name
                        lat0, lon0 = PORTS[port_name]
                        import random
                        new_ship.lat = lat0 + random.gauss(0, 0.05)
                        new_ship.lon = lon0 + random.gauss(0, 0.05)
                    else:
                        log.warning(f"Porto {port_name} non trovato, varo a {new_ship.origin}")

                    ships_list.append(new_ship)
                    ships_by_id[new_ship.id] = new_ship
                    log.warning(f"🏗️ [MARCO FLEET] Nuova nave varata: {new_ship.name} ({new_ship.id}) a {new_ship.origin}.")
                    continue # Finito, passiamo al prossimo messaggio
                
                # ==========================================
                # 2. CONTROLLO NAVE PER HOLD E REROUTE
                # ==========================================
                ship_id = command_data.get("ship_id")
                ship = ships_by_id.get(ship_id)

                if not ship:
                    log.warning(f"⚠️ [SYSTEM COMMAND] Nave ignorata: ID {ship_id} non esiste nella flotta!")
                    continue # Salta questo comando se la nave non esiste

                # ==========================================
                # 3. COMANDO HOLD
                # ==========================================
                if cmd_type == "hold":
                    stato_precedente = ship.status
                    ship.status = "holding"
                    ship.speed_knots = 0

                    log.info(f"🚨 [MARCO REROUTE] {ship.name} STATO MODIFICATO: {stato_precedente} ➔ {ship.status}. Motori a 0.")

                    await producer.send(POSITIONS_TOPIC, key=str(ship.id), value=ship.to_event())

                # ==========================================
                # 4. COMANDO REROUTE
                # ==========================================
                elif cmd_type == "reroute":
                    if ship.status != "holding":
                        log.info(f"🚫 [MARCO REROUTE] Ordine obsoleto ignorato per {ship.name}! La nave è già in stato '{ship.status}' perché il disastro è svanito.")
                        continue
                    
                    deviation_wp = command_data.get("deviation_waypoint") 
                    log.info(f"🔍 [SYSTEM COMMAND] Analisi reroute per {ship.name}...")

                    if deviation_wp and isinstance(deviation_wp, dict):
                        safe_lat = float(deviation_wp.get("lat", deviation_wp.get("latitude", 0)))
                        safe_lon = float(deviation_wp.get("lon", deviation_wp.get("longitude", 0)))

                        stato_precedente = ship.status
                        ship.waypoints.insert(0, (safe_lat, safe_lon))
                        ship.heading = bearing(ship.lat, ship.lon, safe_lat, safe_lon)
                        ship.status = "rerouted"
                        ship.destination = "Deviation WP"

                        if ship.speed_knots <= 0:
                            ship.speed_knots = round(random.uniform(14, 20), 1)

                        log.info(f"🗺️ [MARCO REROUTE] {ship.name} STATO MODIFICATO: {stato_precedente} ➔ {ship.status}.")

                        await producer.send(POSITIONS_TOPIC, key=str(ship.id), value=ship.to_event())
                    else:
                        log.error(f"❌ [MARCO REROUTE] Comando reroute ricevuto ma 'deviation_waypoint' è vuoto o non esiste!")

                # ==========================================
                # 5. COMANDO RESUME ROUTE
                # ==========================================
                elif cmd_type == "resume_route":
                    if ship.status == "holding":
                        stato_precedente = ship.status
                        ship.status = "underway"
                        ship.speed_knots = round(random.uniform(14, 20), 1)

                        log.info(f"🌊 [MARCO RESUME] Emergenza rientrata. {ship.name} STATO MODIFICATO: {stato_precedente} ➔ {ship.status} a {ship.speed_knots} nodi.")

                        await producer.send(POSITIONS_TOPIC, key=str(ship.id), value=ship.to_event())
                    else:
                        log.debug(f"ℹ️ [MARCO RESUME] Ricevuto resume per {ship.name}, ma non era in holding (stato: {ship.status}). Ignoro.")

                else:
                    log.warning(f"❓ [SYSTEM COMMAND] Comando sconosciuto ricevuto: {cmd_type}")

            except Exception as e:
                log.error(f"Errore nel processamento del comando di sistema: {e}")
                continue # Salta al prossimo messaggio senza interrompere il ciclo

            
    except Exception as e:
        log.error(f"Errore critico in system_commands_consumer_task: {e}")
    finally:
        if consumer:
            await consumer.stop()
# ── Kafka producer helper ─────────────────────────────────────────────────────

async def wait_for_kafka(bootstrap_servers: str, max_retries: int = 15, delay: float = 2.0):
    """
    Tenta di connettersi a Kafka finché non risponde, 
    prevenendo crash all'avvio nei setup con Docker.
    """
    log.info(f"⏳ Attesa di Kafka su {bootstrap_servers}...")
    
    for attempt in range(1, max_retries + 1):
        try:
            # Creiamo un producer "usa e getta" solo per testare il ping
            test_producer = AIOKafkaProducer(bootstrap_servers=bootstrap_servers)
            
            # Se start() ha successo, Kafka è vivo e accetta connessioni
            await test_producer.start()
            await test_producer.stop()
            
            log.info("✅ Kafka è pronto e raggiungibile!")
            return True
            
        except Exception as e:
            log.warning(f"⚠️ Kafka non ancora pronto (Tentativo {attempt}/{max_retries}). Riprovo tra {delay}s...")
            # IMPORTANTE: Usiamo asyncio.sleep, non time.sleep!
            await asyncio.sleep(delay)
            
    log.error("❌ Impossibile connettersi a Kafka. Timeout superato.")
    raise ConnectionError("Kafka non è disponibile dopo vari tentativi.")


async def main():

    # 1. BLOCCA L'AVVIO FINCHÉ KAFKA NON È PRONTO
    await wait_for_kafka(BOOTSTRAP_SERVERS)
    
    # 2. INIZIALIZZA IL PRODUCER
    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None
    )
    await producer.start()
    
    # 3. CREA LA FLOTTA
    ships_list = [Ship(i) for i in range(NUM_SHIPS)]
    ships_by_id = {s.id: s for s in ships_list}

    # 4. AVVIA I CONSUMER IN BACKGROUND
    # Creiamo i task, ma non li "aspettiamo" bloccando il codice. 
    # Loro gireranno in parallelo ascoltando Kafka in eterno.
    asyncio.create_task(assignment_consumer_task(ships_by_id, producer))
    asyncio.create_task(system_commands_consumer_task(ships_list, ships_by_id, producer))

    log.info("⚓ Flotta di %d navi asincrone inizializzata. Avvio motore fisico...", NUM_SHIPS)

    # 5. IL MOTORE CENTRALE DEL SIMULATORE
    try:
        while True:
            start_time = time.monotonic()
            
            # Per ogni nave, calcoliamo il passo e inviamo la posizione
            for ship in ships_list:
                # Muove la nave e gestisce i delivery (asincrono)
                await ship.move_step(producer) 
                
                # Prepara i dati
                event = ship.to_event()
                
                # Invia la telemetria (asincrono)
                await producer.send(POSITIONS_TOPIC, key=str(ship.id), value=event)
                
            # Calcoliamo quanto ha impiegato la CPU a muovere le navi
            # e calcoliamo il resto del tempo per fare ESATTAMENTE 1 secondo di pausa
            elapsed = time.monotonic() - start_time
            sleep_time = max(0.0, 1.0 - elapsed)
            
            # Cediamo il controllo per 1 secondo, così i consumer in background
            # possono leggere i nuovi messaggi in arrivo.
            await asyncio.sleep(sleep_time)
            
    except asyncio.CancelledError:
        log.info("Ricevuto segnale di interruzione.")
    except Exception as e:
        log.error(f"Errore critico nel main loop: {e}")
    finally:
        log.info("Spegnimento producer Kafka...")
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(main())
