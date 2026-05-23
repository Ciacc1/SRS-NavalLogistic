import json
import os
import uuid
import time
from datetime import datetime, timezone
from typing import Any
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import logging

log = logging.getLogger("activity")

ACTIVITY_TOPIC = "marco.agent.activity"
BOOTSTRAP_SERVERS = [
    broker.strip()
    for broker in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
    if broker.strip()
]


class ActivityProducer:
    """Producer per tracciare l'attività degli agenti MARCO."""
    
    def __init__(self, bootstrap_servers: str = None):
        self.bootstrap_servers = bootstrap_servers or BOOTSTRAP_SERVERS
        self.producer = None
        self._connect()
    
    def _connect(self):
        """Connetti al producer Kafka."""
        for attempt in range(10):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v, default=str).encode(),
                    key_serializer=lambda k: k.encode() if k else None,
                    acks="all",
                    retries=3,
                )
                log.info("[Activity] Producer connesso")
                return
            except NoBrokersAvailable:
                log.warning("[Activity] Kafka non pronto (%d/10)", attempt + 1)
                time.sleep(2)
        log.error("[Activity] Impossibile connettersi a Kafka")
    
    def emit(
        self,
        agent: str,
        action: str,
        status: str,
        details: str = "",
        duration_ms: int = 0,
        request_id: str = None,
        extra: dict = None,
    ):
        """Pubblica un evento di attività."""
        if not self.producer:
            return
        
        event = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "agent": agent,
            "action": action,
            "status": status,
            "details": details,
            "duration_ms": duration_ms,
            "request_id": request_id or str(uuid.uuid4())[:8],
        }
        if extra:
            event.update(extra)
        
        try:
            # Log only - don't send to Kafka (crew.py handles LLM output publishing)
            log.debug(f"[Activity] {agent}: {action} - {status} ({details})")
            # Disabled: only show crewai reasoning in activity panel
            # self.producer.send(ACTIVITY_TOPIC, value=event, key=event["request_id"])
            # self.producer.flush(timeout=5)
        except Exception as e:
            log.warning(f"[Activity] Errore invio: {e}")
    
    # Metodi per gli agenti
    def started(self, agent: str, action: str, details: str = "", request_id: str = None):
        self.emit(agent, action, "started", details, request_id=request_id)
    
    def completed(self, agent: str, action: str, details: str = "", duration_ms: int = 0, request_id: str = None):
        self.emit(agent, action, "completed", details, duration_ms, request_id)
    
    def failed(self, agent: str, action: str, details: str = "", request_id: str = None):
        self.emit(agent, action, "failed", details, request_id=request_id)
    
    def fallback(self, agent: str, action: str, details: str = "", request_id: str = None):
        self.emit(agent, action, "fallback", details, request_id=request_id)
    
    def close(self):
        if self.producer:
            self.producer.close()