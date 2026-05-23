"""
MARCO — Multi-Agent Reasoning & Coordination Operator

Entrypoint: launches all agent threads + heartbeat.
"""

import json
import logging
import os
import sys
import threading
import time
from datetime import datetime, timezone
from queue import Queue

from agents.observer import ObserverService, VrpEngineService, DisasterCrewService, FleetCrewService

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ── Logging ────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.DEBUG if os.environ.get("DEBUG") else logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("marco")

# ── Config ─────────────────────────────────────────────────────────

BOOTSTRAP_SERVERS = [
    broker.strip()
    for broker in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
    if broker.strip()
]
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", "10"))
HEARTBEAT_TOPIC = os.environ.get("HEARTBEAT_TOPIC", "marco.heartbeat")
SERVICE_ROLE = os.getenv("SERVICE_ROLE", "OBSERVER").upper()

# Flag condiviso tra CoordinatorAgent e heartbeat_thread.
# È una lista di un elemento (mutable) per passaggio per riferimento.
# True  = LLM funzionante  → heartbeat attivo, ARCO in standby
# False = LLM non risponde → heartbeat sospeso, ARCO interviene
llm_healthy: list = [True]

# ── Shared Kafka producer (created once, used by Actuator + heartbeat) ──

_shared_producer: KafkaProducer | None = None

def _create_producer(servers: str) -> KafkaProducer:
    """Create a KafkaProducer with retry logic."""
    for attempt in range(1, 21):
        try:
            return KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode() if k else None,
                acks="all",
                retries=3,
            )
        except NoBrokersAvailable:
            log.warning(f"[MARCO] Kafka non pronto ({attempt}/20), retry in 5s")
            time.sleep(5)
    raise RuntimeError("[MARCO] Impossibile connettersi a Kafka")

# ── Heartbeat thread ──────────────────────────────────────────────

def heartbeat_thread(producer: KafkaProducer, healthy_flag: list) -> None:
    """Publish heartbeat only when LLM pipeline is healthy."""
    while True:
        if healthy_flag[0]:
            try:
                producer.send(HEARTBEAT_TOPIC, key="marco", value={
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "status":    "active",
                    "service":   "marco",
                })
                producer.flush()
                log.debug("[HEARTBEAT] → %s", HEARTBEAT_TOPIC)
            except Exception as e:
                log.warning("[HEARTBEAT] Errore: %s", e)
        else:
            log.warning(
                "[HEARTBEAT] Sospeso (LLM non disponibile) — "
                "ARCO interverrà dopo %ds", HEARTBEAT_INTERVAL
            )
        time.sleep(HEARTBEAT_INTERVAL)

# ── Main ──────────────────────────────────────────────────────────

def main():
    log.info(f"[MARCO] Avvio con ruolo: {SERVICE_ROLE} — Kafka @ {BOOTSTRAP_SERVERS}")

    if SERVICE_ROLE == "OBSERVER":
        service = ObserverService(BOOTSTRAP_SERVERS)
        service.run()

    elif SERVICE_ROLE == "VRP_ENGINE":
        service = VrpEngineService(BOOTSTRAP_SERVERS)
        service.run()

    elif SERVICE_ROLE == "DISASTER_CREW":
        # Es: Max 3 agenti simultanei per i disastri
        max_agents = int(os.getenv("MAX_CONCURRENT_LLM", "3"))
        service = DisasterCrewService(BOOTSTRAP_SERVERS, max_agents)
        service.run()

    elif SERVICE_ROLE == "FLEET_CREW":
        # Es: 1 solo agente per la flotta
        max_agents = int(os.getenv("MAX_CONCURRENT_LLM", "1"))
        service = FleetCrewService(BOOTSTRAP_SERVERS, max_agents)
        service.run()

    elif SERVICE_ROLE == "MONOLITH":
        log.error("Il Monolite è deprecato! Usa le variabili d'ambiente SERVICE_ROLE.")
        sys.exit(1)

if __name__ == "__main__":
    main()