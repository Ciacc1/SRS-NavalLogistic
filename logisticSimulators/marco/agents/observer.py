from concurrent.futures import ThreadPoolExecutor
import json
import logging
import threading
import time
import os
import uuid
import math
import uuid
from copy import deepcopy
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
from prometheus_client import start_http_server
from . import metrics as m
crew_import_lock = threading.Lock()

try:
    from marco.activity import ActivityProducer
except ImportError:
    ActivityProducer = None

log = logging.getLogger("observer")

SNAPSHOT_INTERVAL = int(os.environ.get("SNAPSHOT_INTERVAL", "2"))
TOPICS = [
    "fleet.positions",
    "cargo.orders",
    "disaster.events",
    "fleet.assignments",
]

# ── Funzioni Matematiche per le Intersezioni (Safety) ───────────────

def haversine_distance_nm(lat1, lon1, lat2, lon2):
    """Calcola la distanza in miglia nautiche (NM) tra due punti."""
    R = 3440.065  
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi/2)**2 + math.cos(phi1)*math.cos(phi2)*math.sin(dlambda/2)**2
    return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))

def project_point_from_heading(lat, lon, heading_deg, distance_nm):
    """Proietta un punto avanti data lat/lon iniziale, heading in gradi e distanza in NM."""
    R = 3440.065  # Raggio Terra in NM
    heading_rad = math.radians(heading_deg)
    d = distance_nm / R
    
    phi = math.radians(lat)
    lon_rad = math.radians(lon)
    
    new_lat = math.asin(math.sin(phi) * math.cos(d) + math.cos(phi) * math.sin(d) * math.cos(heading_rad))
    new_lon = lon_rad + math.atan2(math.sin(heading_rad) * math.sin(d) * math.cos(phi), math.cos(d) - math.sin(phi) * math.sin(new_lat))
    
    return math.degrees(new_lat), math.degrees(new_lon)

def segment_circle_intersection(lat_c, lon_c, radius_nm, lat1, lon1, lat2, lon2):
    """Calcola se il segmento di rotta interseca il cerchio (Fix Antimeridiano)."""
    mid_lat = math.radians((lat1 + lat2) / 2.0)
    cos_mid = math.cos(mid_lat)
    
    # 1. Normalizziamo le differenze di longitudine in modo che non superino mai 180 gradi (-180 a 180)
    d_lon_segment = (lon2 - lon1 + 180) % 360 - 180
    d_lon_center = (lon_c - lon1 + 180) % 360 - 180
    
    # 2. Lavoriamo in uno spazio relativo partendo da (0,0) sul punto 1
    # Convertiamo i delta gradi in miglia nautiche
    dx = d_lon_segment * 60.0 * cos_mid
    dy = (lat2 - lat1) * 60.0
    
    x_c = d_lon_center * 60.0 * cos_mid
    y_c = (lat_c - lat1) * 60.0
    
    l2 = dx*dx + dy*dy  
    
    if l2 == 0.0:
        return haversine_distance_nm(lat_c, lon_c, lat1, lon1) <= radius_nm
        
    t = max(0.0, min(1.0, (x_c * dx + y_c * dy) / l2))
    
    proj_x = t * dx
    proj_y = t * dy
    
    dist_squared = (x_c - proj_x)**2 + (y_c - proj_y)**2
    return dist_squared <= (radius_nm * radius_nm)


def check_ship_in_danger(ship, disaster):
    """Ritorna True se la rotta della nave interseca l'area del disastro."""
    ship_id = ship.get("ship_id", "UNKNOWN")
    status = ship.get("status", "unknown")
    heading = ship.get("heading", 0)
    
    affected_area = disaster.get("affected_area", {})
    c_lat = affected_area.get("center_lat")
    c_lon = affected_area.get("center_lon")
    radius_nm = affected_area.get("radius_nm")
    
    if None in (c_lat, c_lon, radius_nm):
        return False

    pos = ship.get("position")
    if not pos or "lat" not in pos or "lon" not in pos:
        return False
        
    cur_lat, cur_lon = pos["lat"], pos["lon"]
    
    # =================================================================
    # 1. CONTROLLO POSIZIONE ATTUALE (Il FIX del Loop)
    # Questo deve essere fatto SUBITO, anche se la nave è in "holding"!
    # Aggiungiamo un 5% di margine di sicurezza per evitare instabilità.
    # =================================================================

    MAX_DEG_DIFF = 15.0
    if abs(cur_lat - c_lat) > MAX_DEG_DIFF or abs(cur_lon - c_lon) > MAX_DEG_DIFF:
        return False # Nave fuori dal quadrato di controllo, scartata

    safety_radius = radius_nm * 1.05 
    current_dist = haversine_distance_nm(c_lat, c_lon, cur_lat, cur_lon)
    
    if current_dist <= safety_radius:
        log.info(f"[SAFETY] Nave {ship_id} attualmente nell'area di pericolo! (Dist: {current_dist:.1f}NM <= {safety_radius:.1f}NM)")
        return True


    # Definisci a quante miglia di distanza la nave inizia a preoccuparsi.
    # 800 NM sono circa 2 giorni di navigazione a 16 nodi.
    # =================================================================
    ACTION_HORIZON_NM = 1500 
    
    if current_dist > (safety_radius + ACTION_HORIZON_NM):
        # Il disastro c'è, magari è anche sulla rotta, ma è troppo lontano.
        # Lasciamo navigare la nave serena.
        return False


    # =================================================================
    # 2. CONTROLLO ROTTA FUTURA (Se la nave è sicura ora, andrà a sbattere?)
    # =================================================================
    path = [(cur_lat, cur_lon)]
    waypoints = ship.get("waypoints_left", [])
    accumulated_dist = 0.0
    for wp in waypoints:
        wp_lat = wp.get("lat") or wp.get("latitude")
        wp_lon = wp.get("lon") or wp.get("longitude")
        if wp_lat is not None and wp_lon is not None:
            last_lat, last_lon = path[-1]
            seg_dist = haversine_distance_nm(last_lat, last_lon, wp_lat, wp_lon)
            accumulated_dist += seg_dist
            path.append((wp_lat, wp_lon))
            if accumulated_dist > (ACTION_HORIZON_NM * 1.2):
                break
            
    # Se la nave è in holding (ed è fuori dal disastro come verificato sopra), 
    # rimarrà ferma, quindi è sicura.
    if status not in ["docked", "holding"]:
        heading = ship.get("heading", 0)
        proj_lat, proj_lon = project_point_from_heading(cur_lat, cur_lon, heading, 250)
        path.append((proj_lat, proj_lon))

    # 2B. Aggiungiamo anche i waypoints futuri per vedere se la rotta pianificata incrocerà il disastro
    waypoints = ship.get("waypoints_left", [])
    accumulated_dist = 0.0
    for wp in waypoints:
        wp_lat = wp.get("lat") or wp.get("latitude")
        wp_lon = wp.get("lon") or wp.get("longitude")
        if wp_lat is not None and wp_lon is not None:
            last_lat, last_lon = path[-1]
            seg_dist = haversine_distance_nm(last_lat, last_lon, wp_lat, wp_lon)
            accumulated_dist += seg_dist
            path.append((wp_lat, wp_lon))
            if accumulated_dist > ACTION_HORIZON_NM:
                break

    # Controllo intersezione sui segmenti della rotta
    for i in range(len(path) - 1):
        lat1, lon1 = path[i]
        lat2, lon2 = path[i+1]
        if segment_circle_intersection(c_lat, c_lon, safety_radius, lat1, lon1, lat2, lon2):
            log.info(f"[SAFETY] La rotta della Nave {ship_id} INTERSECA il disastro!")
            return True
            
    return False

# ── Classe Observer ───────────────────────────────────────────────
# 1. OBSERVER SERVICE  
# ═════════════════════════════════════════════════════════════════════════
class ObserverService:
    def __init__(self, bootstrap_servers: str):
        self.bootstrap_servers = bootstrap_servers
        self.pod_id = os.getenv("HOSTNAME", f"observer-{uuid.uuid4().hex[:6]}")
        self.local_state = {"ships": {}, "active_disasters": {}}
        self.held_ships = set()
        self._lock = threading.Lock()
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            api_version=(2, 8, 1)
        )

    def _process_safety(self):
        with self._lock:
            # Estraiamo i dizionari e cloniamo solo il "guscio" coi puntatori
            ships_fast = self.local_state.get("ships", {}).copy()
            disasters_fast = self.local_state.get("active_disasters", {}).copy()
            
        # --- IL LOCK SI CHIUDE QUI! Il consumer Kafka riprende a macinare ---

        # 2. FUORI DAL LOCK: Clonazione profonda (sicura)
        ships = deepcopy(ships_fast)
        disasters = deepcopy(disasters_fast)
        
        if not ships: return

        commands_to_send = []
        triggers_to_send = []

        for ship_id, ship_data in ships.items():
            try:
                is_in_danger = False
                triggering_disaster_id = None
                triggering_disaster_data = None

                for d_id, d_data in disasters.items():
                    if check_ship_in_danger(ship_data, d_data):
                        is_in_danger = True
                        triggering_disaster_id = d_id
                        triggering_disaster_data = d_data
                        break 

                if is_in_danger:
                    if ship_id not in self.held_ships and ship_data.get("status") != "holding":
                        log.warning(f"🚨 [SAFETY] {ship_id} in pericolo (Disastro: {triggering_disaster_id}). In coda per HOLD.")
                        commands_to_send.append({
                            "event_type": "system_command", "command": "hold", "ship_id": ship_id,
                            "disaster_id": triggering_disaster_id, "timestamp": datetime.now(timezone.utc).isoformat()
                        })
                        triggers_to_send.append({
                            "disaster_id": triggering_disaster_id,
                            "ship_id": ship_id,
                            "world_state": {
                                "ships": {ship_id: ship_data},
                                "active_disasters": {triggering_disaster_id: triggering_disaster_data}
                            }
                        })
                        self.held_ships.add(ship_id)
                else:
                    if ship_id in self.held_ships or ship_data.get("status") == "holding":
                        log.info(f"✅ [SAFETY] Pericolo cessato per {ship_id}. In coda per RESUME.")
                        commands_to_send.append({
                            "event_type": "system_command", "command": "resume_route", "ship_id": ship_id,
                            "timestamp": datetime.now(timezone.utc).isoformat()
                        })
                        if ship_id in self.held_ships: self.held_ships.remove(ship_id)
            
            except Exception as e:
                log.error(f"Errore durante l'analisi safety per la nave {ship_id}: {e}")
                continue 

        try:
            for cmd in commands_to_send:
                self.producer.send('system_commands', value=cmd)
            for trig in triggers_to_send:
                self.producer.send('agent.disaster.triggers', value=trig)
            
            if commands_to_send or triggers_to_send:
                self.producer.flush()
        except Exception as e:
            log.error(f"Errore critico durante l'invio Kafka dei comandi di safety: {e}")

    # --- NUOVA FUNZIONE: Unifica la scrittura nello stato usando il Lock ---
    def _update_local_state(self, topic, data):
        with self._lock:
            if topic == "fleet.positions":
                data["_last_seen"] = time.time()
                self.local_state["ships"][data["ship_id"]] = data
            elif topic == "disaster.events":
                event_id = data.get("event_id") or data.get("id") or data.get("disaster_id")
                if data.get("event_type") == "disaster_event":
                    self.local_state["active_disasters"][event_id] = data
                elif data.get("event_type") == "disaster_resolved" and event_id in self.local_state["active_disasters"]:
                    del self.local_state["active_disasters"][event_id]

    def run(self):
        telemetry_consumer = None
        while telemetry_consumer is None:
            try:
                # 1. Thread Principale (Navi)
                telemetry_consumer = KafkaConsumer(
                    "fleet.positions",
                    bootstrap_servers=self.bootstrap_servers,
                    group_id="marco-safety-group",
                    client_id=f"telemetry-{uuid.uuid4().hex[:8]}",
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    enable_auto_commit=False,
                    max_poll_records=50,
                    session_timeout_ms=15000,
                    heartbeat_interval_ms=5000,
                    api_version=(2, 8, 1)
                )

                # 2. Thread Secondario (Disastri)
                def consume_global_events():
                    global_consumer = KafkaConsumer(
                        "disaster.events",
                        bootstrap_servers=self.bootstrap_servers,
                        group_id=f"marco-global-reader-{uuid.uuid4().hex}", 
                        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                        enable_auto_commit=True,
                        api_version=(2, 8, 1)
                    )
                    log.info("🌐 [GLOBAL LISTENER] Connesso e in ascolto per i disastri.")
                    for msg in global_consumer:
                        self._update_local_state(msg.topic, msg.value)

                threading.Thread(target=consume_global_events, daemon=True).start()
        
                log.info(f"✅ [OBSERVER-{self.pod_id}] Avviato. In attesa di Telemetria (shard) e Dati Globali (broadcast)...")
            except NoBrokersAvailable:
                time.sleep(5)

        last_snapshot_time = time.time()

        # 3. Loop Principale
        while True:
            # FIX: usare telemetry_consumer, non consumer
            messages = telemetry_consumer.poll(timeout_ms=1000)
            if messages:
                for tp, batch in messages.items():
                    for msg in batch:
                        # FIX: deleghiamo l'aggiornamento alla nuova funzione
                        self._update_local_state(msg.topic, msg.value)
                
                # Finito di processare il batch di telemetria
                telemetry_consumer.commit()

            # MAP-REDUCE: Snapshot periodico al VRP
            now = time.time()
            if now - last_snapshot_time >= 1.0:
                last_snapshot_time = now
                stale_ships = []

                with self._lock:
                    stale_ships = []
                    for ship_id, ship_data in self.local_state["ships"].items():
                        # Se non vediamo la nave da 5 secondi, è passata a un altro Observer
                        if now - ship_data.get("_last_seen", now) > 5.0:
                            stale_ships.append(ship_id)
                    
                    for ship_id in stale_ships:
                        del self.local_state["ships"][ship_id]
                        if ship_id in self.held_ships:
                            self.held_ships.remove(ship_id)

                            
                self._process_safety()
                
                with self._lock:
                    snapshot_msg = {"pod_id": self.pod_id, "ships": deepcopy(self.local_state["ships"])}
                
                self.producer.send("fleet.state.partials", value=snapshot_msg)
                self.producer.flush()  # Assicuriamoci che lo snapshot venga inviato subito

# ═════════════════════════════════════════════════════════════════════════
# 2. VRP ENGINE SERVICE  
# ═════════════════════════════════════════════════════════════════════════
class VrpEngineService:
    def __init__(self, bootstrap_servers: str):
        self.bootstrap_servers = bootstrap_servers
        self.global_state = {"ships": {}, "pending_orders": {}, "active_disasters": {}}
        self._lock = threading.Lock()
        self.tracked_cargo_history = {}
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            api_version=(2, 8, 1)
        )
        try:
            start_http_server(8001)
            log.info("[VRP ENGINE] Prometheus endpoint avviato su :8001")
        except Exception:
            pass # Ignora se la porta è già occupata in test locale

    def _cleanup_orders_and_metrics(self):
        """Mantiene l'integrità del sistema (Anti-Amnesia) e aggiorna la Dashboard"""
        with self._lock:
            # 1. Rimuove gli ordini che sono fisicamente saliti a bordo
            for ship in self.global_state["ships"].values():
                for order_id in ship.get("active_orders", []):
                    if order_id in self.global_state["pending_orders"]:
                        del self.global_state["pending_orders"][order_id]
                        log.info(f"🚢 [FISICO] Ordine {order_id[:8]} a bordo. Rimosso dai pendenti.")

                # Estraiamo gli ID degli ordini attualmente in stiva
                manifest = ship.get("cargo_manifest", {})
                if isinstance(manifest, dict):
                    current_cargo_ids = set(manifest.keys())
                elif isinstance(manifest, list):
                    current_cargo_ids = set(item.get("order_id") for item in manifest if "order_id" in item)
                else:
                    current_cargo_ids = set()

                # Se è la prima volta che vediamo la nave, registriamo il suo carico e passiamo
                if ship.get("ship_id") not in self.tracked_cargo_history:
                    self.tracked_cargo_history[ship.get("ship_id")] = current_cargo_ids
                else:
                    # Troviamo la differenza: ordini che prima c'erano e ora sono spariti
                    delivered_orders = self.tracked_cargo_history[ship.get("ship_id")] - current_cargo_ids
                    
                    for d_id in delivered_orders:
                        log.info(f"✅ [DELIVERY] Ordine {d_id[:8]} consegnato a destinazione dalla nave {ship.get('name', ship.get('ship_id'))}!")
                        # Incrementa il Counter di Prometheus (assicurati di averlo definito in metrics.py)
                        if hasattr(m, 'orders_delivered_total'):
                            m.orders_delivered_total.inc()
                            
                    # Aggiorniamo la memoria per il prossimo ciclo
                    self.tracked_cargo_history[ship.get("ship_id")] = current_cargo_ids
                # -------------------------------------------------------------

            # 2. Calcolo Mass Conservation e Backlog
            pending_count = len(self.global_state["pending_orders"])
            queue_count = 0
            on_board_count = 0
            backlog_per_porto = {}
            totale_fermi_in_porto = 0
            docked_count = 0
            holding_count = 0

            for o in self.global_state["pending_orders"].values():
                totale_fermi_in_porto += 1
                porto = o.get("origin") or o.get("pickup")
                if porto: backlog_per_porto[porto] = backlog_per_porto.get(porto, 0) + 1

            for ship in self.global_state["ships"].values():
                status = ship.get("status")
                if status == "docked":
                    docked_count += 1
                elif status == "holding":
                    holding_count += 1
                on_board_count += len(ship.get("cargo_manifest", {}))
                for task in ship.get("task_queue", []):
                    if task.get("action") == "pickup":
                        queue_count += 1
                        totale_fermi_in_porto += 1
                        porto = task.get("port")
                        if porto: backlog_per_porto[porto] = backlog_per_porto.get(porto, 0) + 1
            
            totale_sistema = pending_count + queue_count + on_board_count
            log.info(f"📊 [BILANCIO MASSA] Totale: {totale_sistema} | Pendenti: {pending_count} | Assegnati: {queue_count} | In stiva: {on_board_count}")

            # 3. Aggiorna Prometheus
            m.orders_in_queue_gauge.set(totale_fermi_in_porto)
            m.active_ships_gauge.set(len(self.global_state["ships"]))
            m.docked_ships_gauge.set(docked_count)
            m.ships_in_hold_gauge.set(holding_count)
            m.active_disasters_gauge.set(len(self.global_state["active_disasters"]))
            
            # 4. Autoscaling Flotta (Trigger Agente LLM)
            agenti_flotta_necessari = int((totale_fermi_in_porto - (len(self.global_state["ships"]) * 0.3)) // 10)
            if agenti_flotta_necessari > 0:
                # Iniettiamo i dati fisici calcolati nel global_state per l'LLM
                fleet_world_state = deepcopy(self.global_state)
                fleet_world_state["physical_port_backlog"] = backlog_per_porto
                
                for i in range(agenti_flotta_necessari):
                # Generiamo un ID univoco usando il timestamp e l'indice del ciclo
                    unique_trigger_id = f"global_fleet_congestion_{int(time.time())}_{i}"
                
                    self.producer.send("agent.fleet.triggers", value={
                        "trigger_id": unique_trigger_id, 
                        "world_state": fleet_world_state
                    })

    def run(self):
        consumer = None
        while consumer is None:
            try:
                consumer = KafkaConsumer(
                    "fleet.state.partials", "cargo.orders",
                    bootstrap_servers=self.bootstrap_servers, group_id="vrp-engine-singleton",
                    auto_offset_reset="latest", value_deserializer=lambda m: json.loads(m.decode())
                )
                log.info("[VRP ENGINE] Connesso al flusso ordini e agli snapshot Map-Reduce.")
            except NoBrokersAvailable:
                time.sleep(5)

        last_vrp_run = time.time()

        while True:
            messages = consumer.poll(timeout_ms=1000)
            if messages:
                with self._lock:
                    for tp, batch in messages.items():
                        for msg in batch:
                            if msg.topic == "cargo.orders":
                                self.global_state["pending_orders"][msg.value["order_id"]] = msg.value
                            elif msg.topic == "fleet.state.partials":
                                # REDUCE: Aggrega lo stato del cluster K8s
                                self.global_state["ships"].update(msg.value["ships"])
                            elif msg.topic == "disaster.events":
                                event_id = msg.value.get("event_id") or msg.value.get("disaster_id")
                                if msg.value.get("event_type") == "disaster_event":
                                    self.global_state["active_disasters"][event_id] = msg.value
                                elif msg.value.get("event_type") == "disaster_resolved" and event_id in self.global_state["active_disasters"]:
                                    del self.global_state["active_disasters"][event_id]
                consumer.commit()

            # Esecuzione OR-Tools ogni 5 secondi
            now = time.time()
            if now - last_vrp_run >= 5.0:
                last_vrp_run = now
                self._cleanup_orders_and_metrics()
                
                with self._lock:
                    snapshot = deepcopy(self.global_state)
                    
                if snapshot["pending_orders"]:
                    with crew_import_lock:
                        from crew import run_vrp_only
                    assignments = run_vrp_only(snapshot)
                    for assignment in assignments:
                        if assignment.get("stops"):
                            assignment["assignment_id"] = str(uuid.uuid4())
                            self.producer.send('fleet.assignments', value=assignment)
                self.producer.flush()

# ═════════════════════════════════════════════════════════════════════════
# 3. DISASTER CREW SERVICE  
# ═════════════════════════════════════════════════════════════════════════
class DisasterCrewService:
    def __init__(self, bootstrap_servers: str, max_agents: int = 3):
        self.bootstrap_servers = bootstrap_servers
        self.semaphore = threading.Semaphore(max_agents)
        self.executor = ThreadPoolExecutor(max_workers=max_agents)
        self.active_tasks = set()
        self.lock = threading.Lock()
        try:
            start_http_server(8002)
            log.info("[DISASTER CREW] Prometheus endpoint avviato su :8002")
        except Exception:
            pass

    def run(self):
        consumer = None
        while consumer is None:
            try:
                consumer = KafkaConsumer(
                    "agent.disaster.triggers",
                    bootstrap_servers=self.bootstrap_servers, group_id="disaster-llm-group",
                    auto_offset_reset="latest", 
                    value_deserializer=lambda m: json.loads(m.decode()),
                    enable_auto_commit=False,
                    max_poll_records=1,
                    max_poll_interval_ms=1800000,
                    session_timeout_ms=60000,
                    api_version=(2, 8, 1)
                )
                log.info(f"🌪️ [DISASTER CREW] Connesso. Slot LLM Max: {self.semaphore._value}")
            except NoBrokersAvailable:
                time.sleep(5)

        # 🚨 FIX 2: Usiamo il ciclo di poll robusto come nel VRP
        while True:
            messages = consumer.poll(timeout_ms=2000)
            if messages:
                for tp, batch in messages.items():
                    for msg in batch:
                        trigger = msg.value
                        disaster_id = trigger.get("disaster_id")
                        ship_id = trigger.get("ship_id")
                        task_key = f"{disaster_id}_{ship_id}"

                        is_new_task = False
                        with self.lock:
                            if task_key not in self.active_tasks:
                                self.active_tasks.add(task_key)
                                is_new_task = True
                                

                        if is_new_task:
                            if self.semaphore.acquire(blocking=False):
                                self.executor.submit(self._run_crew, trigger, task_key)
                                if hasattr(m, 'active_disaster_agents_gauge'):
                                    m.active_disaster_agents_gauge.inc()
                            else:
                                log.warning(f"[DISASTER CREW] Nessun slot disponibile per {task_key}.")
                        else:
                            log.debug(f"[DISASTER CREW] Task {task_key} ignorato (già in coda).")
                
                # 🚨 FIX 3: Confermiamo a Kafka di aver preso in carico i messaggi!
                consumer.commit()

    def _run_crew(self, trigger, task_key):
        log.info(f"🔥 [DISASTER CREW] Ricevuto trigger per {task_key}! Avvio Worker Thread...")
        try:
            with crew_import_lock:
                from crew import run_disaster_agent
            run_disaster_agent(trigger["world_state"], trigger["ship_id"])
        except Exception as e:
            log.error(f"[DISASTER CREW] Errore su {task_key}: {e}")
        finally:
            with self.lock: 
                if task_key in self.active_tasks:
                    self.active_tasks.remove(task_key)
                    if hasattr(m, 'active_disaster_agents_gauge'):
                        m.active_disaster_agents_gauge.dec()
            self.semaphore.release()


# ═════════════════════════════════════════════════════════════════════════
# 4. FLEET CREW SERVICE 
# ═════════════════════════════════════════════════════════════════════════
class FleetCrewService:
    def __init__(self, bootstrap_servers: str, max_agents: int = 1):
        self.bootstrap_servers = bootstrap_servers
        self.semaphore = threading.Semaphore(max_agents)
        self.executor = ThreadPoolExecutor(max_workers=max_agents)
        self.active_tasks = set()
        self.lock = threading.Lock()
        try:
            start_http_server(8003)
            log.info("[FLEET CREW] Prometheus endpoint avviato su :8003")
        except Exception:
            pass

    def run(self):
        consumer = None
        while consumer is None:
            try:
                consumer = KafkaConsumer(
                    "agent.fleet.triggers",
                    bootstrap_servers=self.bootstrap_servers, group_id="fleet-llm-group",
                    auto_offset_reset="latest", 
                    value_deserializer=lambda m: json.loads(m.decode()),
                    enable_auto_commit=False,
                    max_poll_records=1,
                    max_poll_interval_ms=1800000,
                    session_timeout_ms=60000,
                    api_version=(2, 8, 1)
                )
                log.info(f"🏗️ [FLEET CREW] Connesso. Slot LLM Max: {self.semaphore._value}")
            except NoBrokersAvailable:
                time.sleep(5)

        while True:
            messages = consumer.poll(timeout_ms=2000)
            if messages:
                for tp, batch in messages.items():
                    for msg in batch:
                        trigger = msg.value
                        task_key = trigger.get("trigger_id", "global_fleet_check")

                        is_new_task = False
                        with self.lock:
                            if task_key not in self.active_tasks:
                                self.active_tasks.add(task_key)
                                is_new_task = True
                                
                        # 2. Esecuzione
                        if is_new_task:
                            if self.semaphore.acquire(blocking=False):
                                self.executor.submit(self._run_crew, trigger, task_key)
                                if hasattr(m, 'active_fleet_agents_gauge'):
                                    m.active_fleet_agents_gauge.inc()
                            else:
                                log.warning(f"[FLEET CREW] Nessun slot disponibile per {task_key}.")

                consumer.commit()

    def _run_crew(self, trigger, task_key):
        log.info(f"🔥 [FLEET CREW] Ricevuto trigger per {task_key}! Avvio Worker Thread...")
        try:
            with crew_import_lock:
                from crew import run_fleet_agent
            run_fleet_agent(trigger["world_state"])
            time.sleep(10)
        except Exception as e:
            log.error(f"[FLEET CREW] Errore strategico: {e}")
        finally:
            with self.lock:
                if task_key in self.active_tasks:
                    self.active_tasks.remove(task_key)
                    if hasattr(m, 'active_fleet_agents_gauge'):
                        m.active_fleet_agents_gauge.dec()
            self.semaphore.release()