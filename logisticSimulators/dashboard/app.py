import os
import json
import asyncio
import logging
import threading
from collections import deque
from datetime import datetime, timezone
from typing import Dict, Any
import uuid

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, format="%(asctime)s [dashboard] %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = [
    broker.strip()
    for broker in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
    if broker.strip()
]
FLEET_TOPIC       = os.getenv("FLEET_TOPIC",   "fleet.state.partials")
CARGO_TOPIC       = os.getenv("CARGO_TOPIC",   "cargo.orders")
DISASTER_TOPIC    = os.getenv("DISASTER_TOPIC", "disaster.events")
ASSIGNMENTS_TOPIC = os.getenv("ASSIGNMENTS_TOPIC", "fleet.assignments")
ACTIVITY_TOPIC = "marco.agent.activity"
SPAWN_PROPOSALS_TOPIC = os.getenv("SPAWN_PROPOSALS_TOPIC", "fleet.spawn_proposals")
SYSTEM_COMMANDS_TOPIC = os.getenv("SYSTEM_COMMANDS_TOPIC", "system_commands")

# Agent colors for the activity panel
AGENT_COLORS = {
    "observer": "#22c55e",    # green
    "coordinator": "#3b82f6",   # blue
    "routing": "#eab308",        # yellow
    "disaster": "#ef4444",       # red
    "fleet": "#a855f7",         # purple
    "actuator": "#f97316",       # orange
}

# ── In-memory state ───────────────────────────────────────────────────────────
state: Dict[str, Any] = {
    "ships":     {},          # ship_id → latest event
    "orders":    deque(maxlen=50),
    "disasters":   deque(maxlen=30),
    "assignments": deque(maxlen=40),
    "activity": deque(maxlen=100),  # Agent activity stream
    "stats": {
        "total_ships":     0,
        "total_orders":    0,
        "total_disasters": 0,
        "active_disasters": 0,
    }
}
state_lock = threading.Lock()

class SpawnDecision(BaseModel):
    proposal_id: str
    approved: bool
    port: str
    reason: str
    ship_name: str

# ── WebSocket connection manager ──────────────────────────────────────────────
class ConnectionManager:
    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket):
        self.active.remove(ws)

    async def broadcast(self, message: dict):
        dead = []
        for ws in self.active:
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.active.remove(ws)

manager = ConnectionManager()
broadcast_queue: asyncio.Queue = asyncio.Queue(maxsize=500)

# ── Kafka consumer thread ─────────────────────────────────────────────────────
def kafka_consumer_thread(loop: asyncio.AbstractEventLoop):
    import time
    consumer = None
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                "fleet.state.partials", CARGO_TOPIC, DISASTER_TOPIC, ASSIGNMENTS_TOPIC, ACTIVITY_TOPIC, SPAWN_PROPOSALS_TOPIC, SYSTEM_COMMANDS_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                group_id=f"cargo-dashboard-{uuid.uuid4().hex[:8]}",
                auto_offset_reset="latest",
                enable_auto_commit=True,
                auto_commit_interval_ms=1000
                # NO consumer_timeout_ms — altrimenti il loop termina dopo 1s di silenzio
            )
            log.info("Kafka consumer connected.")
            break
        except NoBrokersAvailable:
            log.warning("Kafka not ready (attempt %d/30)…", attempt + 1)
            time.sleep(5)

    if consumer is None:
        log.error("Could not connect to Kafka — dashboard will show no data.")
        return

    for msg in consumer:
        event = msg.value
        event_type = event.get("event_type")

        with state_lock:
            if msg.topic == "fleet.state.partials" :
                snapshot_ships = event.get("ships", {})
                
                # Spacchettiamo il dizionario aggregato
                for sid, ship_data in snapshot_ships.items():
                    state["ships"][sid] = ship_data
                    ship_data["_last_seen"] = time.time()
                    
                    # Inviamo la singola nave al frontend mascherandola come se 
                    # fosse un normale aggiornamento "ship_position" in tempo reale.
                    # In questo modo il file JS non si accorge di nulla!
                    asyncio.run_coroutine_threadsafe(
                        broadcast_queue.put({"type": "ship_position", "data": ship_data}),
                        loop,
                    )
                
                # Usiamo continue per saltare il broadcast generico a fine ciclo
                continue

            elif event_type == "cargo_order":
                state["orders"].appendleft(event)
                state["stats"]["total_orders"] += 1

            elif event_type == "route_assignment":
                state["assignments"].appendleft(event)
                state["stats"]["total_assignments"] = state["stats"].get("total_assignments", 0) + 1

            elif event_type == "disaster_event":
                state["disasters"].appendleft(event)
                state["stats"]["total_disasters"] += 1
                state["stats"]["active_disasters"] = len(state["disasters"])

            # Handle agent activity events
            elif msg.topic == ACTIVITY_TOPIC:
                activity_event = {
                    "timestamp": event.get("timestamp", ""),
                    "agent": event.get("agent", ""),
                    "action": event.get("action", ""),
                    "status": event.get("status", ""),
                    "details": event.get("details", ""),
                    "duration_ms": event.get("duration_ms", 0),
                    "request_id": event.get("request_id", ""),
                }
                state["activity"].appendleft(activity_event)
                log.info(f"[Activity] {activity_event['agent']}: {activity_event['action']} - {activity_event['status']}")
                
                # Broadcast to WebSocket clients
                asyncio.run_coroutine_threadsafe(
                    broadcast_queue.put({"type": "agent_activity", "data": activity_event}),
                    loop,
                )

            elif event_type == "disaster_resolved":
                eid = event.get("event_id")
                state["disasters"] = deque(
                    (d for d in state["disasters"] if d.get("event_id") != eid),
                    maxlen=30,
                )
                state["stats"]["active_disasters"] = len(state["disasters"])
                log.info("[RESOLVED] %s | %s cleared", event.get("disaster_type",""), event.get("subject",""))
                
            elif event_type == "spawn_proposal":
                # Lo aggiungiamo a una nuova lista nello stato ma l'importante è il broadcast
                if "spawn_proposals" not in state:
                    state["spawn_proposals"] = deque(maxlen=10)
                state["spawn_proposals"].appendleft(event)
                log.info(f"[PROPOSAL] Nuova proposta di spawn a {event.get('proposed_port')}")
                
            #consumer.commit()

        asyncio.run_coroutine_threadsafe(
            broadcast_queue.put({"type": event_type, "data": event}),
            loop,
        )
async def cleanup_ghost_ships():
    """Rimuove dalla memoria le navi che non mandano ping da > 15 secondi."""
    import time
    while True:
        await asyncio.sleep(5) # Controlla ogni 5 secondi
        with state_lock:
            now = time.time()
            ghosts = []
            for sid, ship in state["ships"].items():
                last_seen = ship.get("_last_seen", now)
                if now - last_seen > 15: # 15 secondi di inattività
                    ghosts.append(sid)
            
            for sid in ghosts:
                del state["ships"][sid]
                log.info(f"🧹 Nave fantasma {sid} scollegata per inattività.")

# ── FastAPI app ───────────────────────────────────────────────────────────────
app = FastAPI(title="Cargo Sim Dashboard")

@app.on_event("startup")
async def startup():
    loop = asyncio.get_running_loop()  # get_event_loop() non funziona con uvicorn
    t = threading.Thread(target=kafka_consumer_thread, args=(loop,), daemon=True)
    t.start()
    asyncio.create_task(broadcast_worker())
    asyncio.create_task(cleanup_ghost_ships())
    log.info("Dashboard started.")

async def broadcast_worker():
    while True:
        msg = await broadcast_queue.get()
        await manager.broadcast(msg)

@app.get("/", response_class=HTMLResponse)
async def index():
    with open("templates/index.html") as f:
        return f.read()

@app.get("/api/state")
async def get_state():
    with state_lock:
        current_stats = state["stats"].copy()
        current_stats["total_ships"] = len(state["ships"]) # Calculate dynamically
        return {
            "ships":     list(state["ships"].values()),
            "orders":    list(state["orders"]),
            "disasters":   list(state["disasters"]),
            "assignments": list(state["assignments"]),
            "stats":     current_stats,
        }

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    current_stats = state["stats"].copy()
    current_stats["total_ships"] = len(state["ships"]) # Calculate dynamically
    with state_lock:
        snapshot = {
            "type": "snapshot",
            "data": {
                "ships":     list(state["ships"].values()),
                "orders":    list(state["orders"]),
                "disasters":   list(state["disasters"]),
                "assignments": list(state["assignments"]),
                "stats":     current_stats,
            }
        }
    await websocket.send_json(snapshot)
    try:
        while True:
            await asyncio.sleep(30)
    except WebSocketDisconnect:
        manager.disconnect(websocket)

from kafka import KafkaProducer

@app.post("/api/spawn-approve")
async def approve_spawn(decision: SpawnDecision):
    try:
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        if decision.approved:
            # Inviamo il comando reale al simulatore
            cmd = {
                "command": "spawn_ship",
                "reason": f"Approvato da operatore: {decision.reason}",
                "port": decision.port,
                "ship_name": decision.ship_name,
                "cycle_id": decision.proposal_id
            }
            producer.send(SYSTEM_COMMANDS_TOPIC, value=cmd)
            producer.flush()
            log.info(f"🚀 Comando SPAWN inviato per il porto: {decision.port}")
            return {"status": "approved", "message": "Nave in costruzione."}
        else:
            log.info(f"❌ Proposta {decision.proposal_id} rifiutata dall'operatore.")
            return {"status": "rejected", "message": "Proposta rifiutata."}
            
    except Exception as e:
        log.error(f"Errore nell'invio del comando di spawn: {e}")
        return {"status": "error", "message": str(e)}

import random
import time

@app.post("/api/stress-test")
async def stress_test_fleet(count: int = 100):
    """Invia comandi reali di SPAWN al simulatore per creare una congestione permanente."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Lista di porti validi del tuo sistema per distribuire le nuove navi
        # Puoi estenderla o ridurla in base ai porti definiti in tools.py
        allowed_ports = ["Shanghai", "Rotterdam", "Singapore", "New York", "Los Angeles", "Busan", "Hamburg", "Genoa"]
        
        for i in range(count):
            chosen_port = random.choice(allowed_ports)
            
            # Costruiamo lo stesso identico comando che usa l'operatore quando clicca "Approva"
            cmd = {
                "command": "spawn_ship",
                "reason": "Stress Test di massa: Congestione permanente richiesta da operatore.",
                "port": chosen_port,
                "ship_name": f"STRESS-{chosen_port.upper()[:3]}-{i}",
                "cycle_id": f"stress-test-{int(time.time()*1000)}-{i}"
            }
            
            # Inviamo al SYSTEM_COMMANDS_TOPIC (invece del FLEET_TOPIC)
            producer.send(SYSTEM_COMMANDS_TOPIC, value=cmd)
            
            # Un micro-ritardo per non saturare il buffer di rete istantaneamente
            await asyncio.sleep(0.01)
            
        producer.flush()
        log.info(f"🚀 [STRESS TEST] Inviati {count} comandi reali di SPAWN su {SYSTEM_COMMANDS_TOPIC}")
        return {"status": "success", "message": f"Inviati {count} comandi di spawn reali a sistema."}
        
    except Exception as e:
        log.error(f"Errore durante lo spawn stress test: {e}")
        return {"status": "error", "message": str(e)}