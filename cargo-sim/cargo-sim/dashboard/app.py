import os
import json
import asyncio
import logging
import threading
from collections import deque
from datetime import datetime, timezone
from typing import Dict, Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s [dashboard] %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
FLEET_TOPIC       = os.getenv("FLEET_TOPIC",   "fleet.positions")
CARGO_TOPIC       = os.getenv("CARGO_TOPIC",   "cargo.orders")
DISASTER_TOPIC    = os.getenv("DISASTER_TOPIC", "disaster.events")
ASSIGNMENTS_TOPIC = os.getenv("ASSIGNMENTS_TOPIC", "fleet.assignments")

# ── In-memory state ───────────────────────────────────────────────────────────
state: Dict[str, Any] = {
    "ships":     {},          # ship_id → latest event
    "orders":    deque(maxlen=50),
    "disasters":   deque(maxlen=30),
    "assignments": deque(maxlen=40),
    "stats": {
        "total_ships":     0,
        "total_orders":    0,
        "total_disasters": 0,
        "active_disasters": 0,
    }
}
state_lock = threading.Lock()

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
                FLEET_TOPIC, CARGO_TOPIC, DISASTER_TOPIC, ASSIGNMENTS_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                group_id="dashboard-consumer",
                auto_offset_reset="latest",
                enable_auto_commit=True,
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
            if event_type == "ship_position":
                sid = event["ship_id"]
                state["ships"][sid] = event
                state["stats"]["total_ships"] = len(state["ships"])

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

        asyncio.run_coroutine_threadsafe(
            broadcast_queue.put({"type": event_type, "data": event}),
            loop,
        )


# ── FastAPI app ───────────────────────────────────────────────────────────────
app = FastAPI(title="Cargo Sim Dashboard")

@app.on_event("startup")
async def startup():
    loop = asyncio.get_running_loop()  # get_event_loop() non funziona con uvicorn
    t = threading.Thread(target=kafka_consumer_thread, args=(loop,), daemon=True)
    t.start()
    asyncio.create_task(broadcast_worker())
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
        return {
            "ships":     list(state["ships"].values()),
            "orders":    list(state["orders"]),
            "disasters":   list(state["disasters"]),
            "assignments": list(state["assignments"]),
            "stats":     state["stats"],
        }

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    # Send current state on connect
    with state_lock:
        snapshot = {
            "type": "snapshot",
            "data": {
                "ships":     list(state["ships"].values()),
                "orders":    list(state["orders"]),
                "disasters":   list(state["disasters"]),
            "assignments": list(state["assignments"]),
                "stats":     state["stats"],
            }
        }
    await websocket.send_json(snapshot)
    try:
        while True:
            await asyncio.sleep(30)
    except WebSocketDisconnect:
        manager.disconnect(websocket)
