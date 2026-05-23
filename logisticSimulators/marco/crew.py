"""
MARCO CrewAI Implementation - Agentic Operations Layer (v2 - Fixed)

Changes from v1:
- Removed Coordinator agent (redundant con Process.sequential)
- disaster_task e fleet_task eseguono in PARALLELO (async_execution=True)
- synthesis_task aggrega i risultati paralleli
- Pydantic output models per type-safe parsing
- Guardrails per JSON validation
- run_marco_cycle() chiama correttamente reasoning_crew.kickoff()
- OR-Tools gestisce il routing deterministicamente (no LLM)
- LLM (Gemini 2.5 Pro) usato SOLO per disaster + fleet reasoning

Bug fix rispetto alla v1:
- Rimosso UnboundLocalError: variabili definite PRIMA dei log debug
- Rimossa doppia assegnazione ships_list/orders_list (inputs.get() rimosso)
- assignments_out non viene mai riassegnato come "assignments"
"""

import os
import json
import logging
import time
from datetime import datetime, timezone
from typing import Dict, List, Any, Optional, Tuple
import re
from pydantic import BaseModel, Field
import concurrent.futures

from crewai import Agent, Task, Crew, Process
from crewai.llm import LLM
from crewai.tools import tool
from tools import PORTS
from global_land_mask import globe
from kafka import KafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [marco_crew] %(message)s"
)
log = logging.getLogger("marco_crew")


# ============== CONFIGURATION ==============
LLM_API_KEY = os.getenv("LLM_API_KEY", "API_KEY")
LLM_BASE_URL = "https://litellm-proxy-1013932759942.europe-west8.run.app/"
LLM_MODEL = "gemini/gemini-2.5-pro"




# ============== PYDANTIC OUTPUT MODELS ==============
class Waypoint(BaseModel):
    lat: float
    lon: float

class DisasterDecision(BaseModel):
    disaster_id: str
    severity: int
    recommendation: str          # "reroute" | "monitor" | "hold"
    affected_ship_ids: List[str] = Field(default_factory=list)
    reason: str
    deviation_waypoint: Optional[Waypoint] = None

class DisasterOutput(BaseModel):
    status: str                  # "analyzed" | "no_disasters"
    decisions: List[DisasterDecision] = Field(default_factory=list)

class FleetOutput(BaseModel):
    status: str                  
    recommend_spawn: bool
    reason: str
    congestion_level: str
    proposed_port: Optional[str] = None
    estimated_cost_usd: Optional[int] = None
    estimated_revenue_usd: Optional[int] = None  # <-- NUOVO: Ricavo stimato
    roi_evaluation: Optional[str] = None         # <-- NUOVO: Analisi sintetica
    proposed_ship_name: Optional[str] = None

# ============== GUARDRAILS ==============

def validate_disaster_json(result) -> Tuple[bool, Any]:
    try:
        raw = result.raw.strip()
        if raw.startswith("```"):
            raw = raw.split("```")[1]
            if raw.startswith("json"):
                raw = raw[4:]
        data = json.loads(raw)
        if "status" not in data:
            return (False, "Missing 'status' field in disaster output JSON")
        return (True, result.raw)
    except json.JSONDecodeError as e:
        return (False, f"Invalid JSON in disaster output: {e}")

def validate_fleet_json(result) -> Tuple[bool, Any]:
    try:
        raw = result.raw.strip()
        if raw.startswith("```"):
            raw = raw.split("```")[1]
            if raw.startswith("json"):
                raw = raw[4:]
        data = json.loads(raw)
        if "recommend_spawn" not in data:
            return (False, "Missing 'recommend_spawn' field in fleet output JSON")
        return (True, result.raw)
    except json.JSONDecodeError as e:
        return (False, f"Invalid JSON in fleet output: {e}")

# ============== KAFKA PRODUCER & CALLBACKS ==============
_kafka_producer = None

def get_kafka_producer():
    """Restituisce un'istanza singola del producer Kafka"""
    global _kafka_producer
    if _kafka_producer is None:
        try:
            bootstrap = [
                broker.strip()
                for broker in os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
                if broker.strip()
            ]
            _kafka_producer = KafkaProducer(
                bootstrap_servers=bootstrap,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                api_version=(2, 8, 1)
            )
        except Exception as e:
            log.warning(f"Impossibile connettersi a Kafka: {e}")
    return _kafka_producer


def agent_step_callback(step_output: Any):
    """Cattura i ragionamenti in tempo reale e li invia alla GUI"""
    producer = get_kafka_producer()
    if not producer:
        log.warning("[CALLBACK] Producer Kafka non disponibile")
        return
        
    # CrewAI può passare oggetti diversi a seconda del tipo di step (es. Action o Thought)
    # Usiamo getattr per estrarre la proprietà 'thought' in modo sicuro, se esiste
    thought = getattr(step_output, "thought", None)
    if not thought:
        # Se non c'è un attributo 'thought' diretto, convertiamo l'output a stringa
        thought = str(step_output)
        
    thought_data = {
        "event_type": "agent_thought",
        "thought": thought,
        "timestamp": time.time()
    }
    
    try:
        # Inviamo i pensieri step-by-step alla GUI
        if producer:
            producer.send('marco.agent.activity', value=thought_data)
            producer.flush(timeout=5.0)
            log.info(f"[CALLBACK] Thought inviato: {thought[:50]}...")
        else:
            log.warning("[CALLBACK] Producer None")
    except Exception as e:
        log.error(f"Errore callback Kafka: {e}")


def execute_agent_decisions(final_data: dict, cycle_id: str):
    """Invia le decisioni finali su un topic di comando per l'esecuzione reale"""
    producer = get_kafka_producer()
    if not producer:
        return

    # Comandi Flotta (Spawn)
    fleet_rec = final_data.get("fleet_recommendation", {})
    if fleet_rec.get("recommend_spawn") is True:
        proposal = {
            "event_type": "spawn_proposal",
            "proposal_id": f"spawn-prop-{cycle_id}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "reason": fleet_rec.get("reason", "Alta congestione rilevata."),
            "proposed_port": fleet_rec.get("proposed_port", "Shanghai"),
            "estimated_cost_usd": fleet_rec.get("estimated_cost_usd", 50000000),
            "proposed_ship_name": fleet_rec.get("proposed_ship_name", f"MARCO {cycle_id[-4:]}"),
            "estimated_revenue_usd": fleet_rec.get("estimated_revenue_usd", 0),
            "roi_evaluation": fleet_rec.get("roi_evaluation", "Valutazione non disponibile")
        }
        producer.send('fleet.spawn_proposals', value=proposal)
        log.info(f"[EXECUTION] 🛑 Inviata PROPOSTA DI SPAWN a {proposal['proposed_port']} alla dashboard.")
        log.info(f"[EXECUTION] 💰 Costo: ${proposal['estimated_cost_usd']:,} | Ricavo stimato: ${proposal['estimated_revenue_usd']:,}")

    # Comandi Disastri (Reroute / Hold)
    if "disaster_response" in final_data:
        disaster_data = final_data["disaster_response"]
        decisions = disaster_data.get("decisions", [])
        
        for decision in decisions:
            ship_id = decision.get("affected_ship_id") 
            if not ship_id and "affected_ship_ids" in decision:
                ship_id = decision["affected_ship_ids"][0] if decision["affected_ship_ids"] else None
            
            # 🛡️ 1. Normalizziamo la raccomandazione dell'LLM (tutto minuscolo)
            rec = str(decision.get("recommendation", "")).lower().strip()
            
            if not ship_id or not rec:
                continue
                
            # ==============================================================
            # AZIONE A: REROUTE VERSO WAYPOINT (Intercetta anche solo "reroute")
            # ==============================================================
            if "reroute" in rec and "port" not in rec:
                dev_wp = decision.get("deviation_waypoint")
                
                # 🛡️ 2. Anti-Hallucination: Se l'LLM ha incollato il JSON come stringa, lo decodifichiamo!
                if isinstance(dev_wp, str):
                    try:
                        dev_wp = json.loads(dev_wp)
                    except Exception:
                        log.warning(f"⚠️ [CREW] Formato waypoint non valido ignorato: {dev_wp}")
                        continue

                # Sicurezza finale: deve essere per forza un dizionario con lat e lon
                if not dev_wp or not isinstance(dev_wp, dict):
                    log.error(f"❌ [CREW] 'deviation_waypoint' mancante o malformato per {ship_id}")
                    continue

                cmd_msg = {
                    "event_type": "system_command",
                    "command": "reroute", # Il simulatore vuole esattamente "reroute"
                    "ship_id": ship_id,
                    "deviation_waypoint": dev_wp,
                    "reason": decision.get("reason", "Evading disaster area"),
                    "timestamp": datetime.now(timezone.utc).isoformat()
                }
                producer.send('system_commands', value=cmd_msg)
                log.info(f"📡 [MARCO] Inviato REROUTE a Kafka per {ship_id} -> {dev_wp}")
                
            # ==============================================================
            # AZIONE B: REROUTE VERSO PORTO (Trasforma il porto in coordinate!)
            # ==============================================================
            elif "port" in rec:
                target_port = decision.get('target_port')
                log.info(f"⚓ [MARCO] LLM suggerisce deviazione al porto {target_port} per {ship_id}")
                
                
                if target_port in PORTS:
                    cmd_msg = {
                        "event_type": "system_command",
                        "command": "reroute", 
                        "ship_id": ship_id,
                        # 🛡️ 3. Spediamo le coordinate del porto come se fosse un waypoint evasivo!
                        "deviation_waypoint": {"lat": PORTS[target_port][0], "lon": PORTS[target_port][1]},
                        "reason": f"Diverting to safe port: {target_port}",
                        "timestamp": datetime.now(timezone.utc).isoformat()
                    }
                    producer.send('system_commands', value=cmd_msg)
                    log.info(f"📡 [MARCO] Inviato REROUTE (Porto) per {ship_id} -> {target_port}")
                else:
                    log.warning(f"❌ [MARCO] Porto '{target_port}' sconosciuto al database. Nessuna azione intrapresa.")

            # ==============================================================
            # AZIONE C: HOLD (Attesa)
            # ==============================================================
            elif "hold" in rec:
                log.info(f"⏳ [MARCO] LLM conferma HOLD per {ship_id}. La nave aspetterà la fine del disastro.")

        producer.flush(timeout=5.0)

# ============== CREWAI TOOLS ==============
from tools import calculate_safe_evasion_waypoint, optimize_assignments


@tool("calculate_safe_water_waypoint")
def tool_calculate_safe_water_waypoint(ship_lat: float, ship_lon: float, disaster_lat: float, disaster_lon: float, disaster_radius_nm: float) -> str:
    """
    Calculates a safe evasion waypoint that is GUARANTEED to have a safe, water-only path from the ship.
    Inputs: ship_lat, ship_lon, disaster_lat, disaster_lon, disaster_radius_nm.
    """
    result = calculate_safe_evasion_waypoint(ship_lat, ship_lon, disaster_lat, disaster_lon, disaster_radius_nm)
    
    # Se la funzione matematica rileva un blocco costiero, restituiamo 
    # esplicitamente la parola "ERROR" per far scattare il fallback dell'LLM.
    if result["status"] == "error":
        return f"ERROR: {result['reason']} Recommend 'reroute_port' or 'hold'."
        
    return json.dumps(result)










# ============== ACTIVITY TRACKING ==============

_activity_producer = None

def _get_activity_producer():
    global _activity_producer
    if _activity_producer is None:
        try:
            try:
                from marco.activity import ActivityProducer
            except ImportError:
                from activity import ActivityProducer
                
            bootstrap_servers = [
                broker.strip()
                for broker in os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
                if broker.strip()
            ]

            _activity_producer = ActivityProducer(bootstrap_servers)
            log.info("[CREW] Activity producer connected")
        except Exception as e:
            log.warning(f"[CREW] Activity producer unavailable: {e}")
    return _activity_producer


# ============== HELPER ==============

def _parse_json_safe(raw: str) -> dict:
    try:
        # Tenta prima un parsing diretto
        return json.loads(raw.strip())
    except json.JSONDecodeError:
        # Se fallisce, cerca un blocco JSON all'interno del testo usando le regex
        try:
            log.warning(f"[CREW] Parsing diretto fallito. Ricerca blocco JSON in corso...")
            match = re.search(r'```(?:json)?\s*(.*?)\s*```', raw, re.DOTALL)
            if match:
                return json.loads(match.group(1).strip())
            
            start_idx = raw.find('{')
            end_idx = raw.rfind('}')
            if start_idx != -1 and end_idx != -1:
                return json.loads(raw[start_idx:end_idx + 1])
                
            raise ValueError("Nessun JSON valido trovato nella stringa.")
            
        except Exception as e:
            log.error(f"[CREW] Impossibile recuperare il JSON: {e}")
            return {}

def run_vrp_only(world_state: dict) -> List[dict]:
    """Estrazione istantanea delle rotte deterministiche tramite OR-Tools."""
    ships_db     = world_state.get("ships", {})
    orders_db    = world_state.get("pending_orders", {})
    
    ships_list     = list(ships_db.values())
    orders_list    = list(orders_db.values())

    if not orders_list or not ships_list:
        return []

    # 1. TRASFORMAZIONE DATI (Cruciale per far leggere le coordinate al VRP)
    orders_transformed = []
    for o in orders_list:
        orders_transformed.append({
            "order_id": o.get("order_id"),
            "pickup": o.get("origin"),         # Il VRP si aspetta 'pickup'
            "delivery": o.get("destination"),  # Il VRP si aspetta 'delivery'
            "weight_tons": o.get("cargo", {}).get("weight_tons", 0),
            "urgency": o.get("urgency", "low")
        })

    ships_transformed = []
    for s in ships_list:

        # DYNAMIC FILTER: Nascondiamo al VRP le navi in emergenza!
        # Se una nave è bloccata da un disastro ("holding") o sta 
        # eseguendo una manovra evasiva ("rerouted"), è giurisdizione 
        # esclusiva dell'LLM. Il VRP deterministico la ignorerà.
        # =======================================================
        status = s.get("status")
        if status in ["holding", "rerouted"]:
            log.info(f"🛡️ [VRP] Ignoro la nave {s.get('name')} perché è in stato di emergenza ({status}).")
            continue

        pos = s.get("position", {})
        cargo_manifest = s.get("cargo_manifest", {}) # Dizionario degli ordini in stiva
        
        ships_transformed.append({
            "ship_id": s.get("ship_id"),
            "name": s.get("name"),
            "lat": pos.get("lat", 0.0),      # Estraiamo la latitudine
            "lon": pos.get("lon", 0.0),      # Estraiamo la longitudine
            "status": s.get("status"),
            "cargo_tons": 20000,           # Default capacità
            "current_destination": s.get("destination"),
            "cargo_manifest": cargo_manifest # Diciamo al VRP cosa ha in pancia
        })

    log.info("[CREW] Avvio calcolo VRP con dati mappati correttamente...")
    assignments_out = optimize_assignments(orders_transformed, ships_transformed)
    
    # Activity logging opzionale (simile allo step 4 originale)
    activity = _get_activity_producer()
    if activity and assignments_out:
        cycle_id = f"vrp-{int(time.time() * 1000)}"
        activity.completed(
            "crewai", "assignments_created", # Manteniamo "crewai" se la UI si aspetta questo event agent
            f"{len(assignments_out)} VRP Route Manifests",
            duration_ms=0, # È istantaneo
            request_id=cycle_id
        )
        
    return assignments_out

def run_disaster_agent(world_state: dict, target_ship_id: str):
    """Worker Thread per l'agente disastri (On-Demand)."""
    disasters_db = world_state.get("active_disasters", {})
    ships_db     = world_state.get("ships", {})
    
    disasters_list = list(disasters_db.values())
    ships_list     = list(ships_db.values())
    
    # =================================================================
    # 1. FILTRO INTELLIGENTE: Interveniamo SOLO se c'è un'emergenza reale
    # =================================================================
    if not disasters_list:
        return
        
    target_ship = ships_db.get(target_ship_id)
    
    # Doppio controllo di sicurezza
    if not target_ship:
        log.warning(f"[CREW] La nave {target_ship_id} presenta dati incompleti. Annullamento.")
        return
    log.info(f"🚨 [CREW] Presa in carico emergenza per la nave {target_ship_id}!")
    # Inizializza l'LLM pulito per evitare memory poisoning
    llm = LLM(
        model=LLM_MODEL,
        api_key=LLM_API_KEY,
        base_url=LLM_BASE_URL,
        provider="litellm"
    )

    # ============== AGENT DEFINITIONS ==============

    disaster_agent = Agent(
        role="Maritime Crisis Escape Coordinator",
        goal=(
            "Evaluate ships currently in HOLDING state due to intersecting a disaster. "
            "Decide if they should wait out the storm, divert to a safe port, or calculate "
            "a safe marine waypoint to bypass the hazard."
        ),
        backstory=(
            "You are an elite crisis management AI. Ships are frozen in the ocean waiting for your orders. "
            "You must ensure that any evasion waypoint you calculate is strictly on water, not on land. "
            "If bypassing is too dangerous, you order them to seek refuge in a nearby port or hold position."
        ),
        verbose=True,
        allow_delegation=False,
        llm=llm,
        step_callback=agent_step_callback,
        tools=[tool_calculate_safe_water_waypoint],
        max_iter=3
    )
    
    # ============== TASK DEFINITIONS ==============

    disaster_task = Task(
        description=(
            "The following ships are CURRENTLY TRAPPED IN HOLDING STATE because their routes "
            "intersect an active disaster. They need your immediate orders to resume navigation.\n\n"
            "Active disasters:\n{disasters_json}\n\n"
            "Target Ship currently holding:\n{target_ship_json}\n\n"
            "For EACH ship in the holding list, choose ONE of these specific actions:\n"
            "1. 'reroute_waypoint': You MUST use the 'calculate_safe_water_waypoint' tool. "
            "Pass the SHIP'S current latitude and longitude, AND the DISASTER'S latitude, longitude, and radius. "
            "DO NOT GUESS COORDINATES. If the tool returns an ERROR (meaning land is blocking the path), you MUST choose 'reroute_port' or 'hold'.\n"
            "2. 'reroute_port': Divert the ship to the nearest safe port. CRITICAL: You MUST choose the port EXACTLY from this allowed list: [{available_ports_list}]. Do NOT invent or suggest any other port names.\n"
            "3. 'hold': The safest option is to remain exactly at the current coordinates and wait for the disaster to dissipate.\n\n"
            "CRITICAL FRAMEWORK RULE: You are operating inside the CrewAI framework. "
            "To successfully complete your task, you MUST prefix your raw JSON output with the exact words 'Final Answer: '.\n"
            "DO NOT use Markdown backticks. USE REAL DATA CALCULATED FROM THE INPUTS. Your output structure must look EXACTLY like this template:\n\n"
            "Final Answer: {\n"
            "  \"status\": \"analyzed\",\n"
            "  \"decisions\": [\n"
            "    {\n"
            "      \"disaster_id\": \"<string_disaster_id>\",\n"
            "      \"affected_ship_id\": \"<string_ship_id>\",\n"
            "      \"recommendation\": \"<reroute_waypoint | reroute_port | hold>\",\n"
            "      \"reason\": \"<string_your_detailed_reasoning>\",\n"
            "      \"deviation_waypoint\": {\"lat\": <float_latitude>, \"lon\": <float_longitude>}, \n"
            "      \"target_port\": \"<string_port_name_if_applicable>\"\n"
            "    }\n"
            "  ]\n"
            "}"
        ),
        agent=disaster_agent,
        #async_execution=True,
        
        expected_output="A raw JSON object prefixed by 'Final Answer: '"
    )

    cycle_start = time.time()
    cycle_id = f"disaster-cycle-{target_ship_id}-{int(cycle_start * 1000)}"
    log.info(f"[CREW] Avvio reasoning LLM esclusivo per {target_ship_id}...")


    available_ports = list(PORTS.keys())
    inputs = {
        "disasters_json": json.dumps(disasters_list),
        "target_ship_json": json.dumps(target_ship),
        "available_ports_list": ", ".join(available_ports)
    }
    
    disaster_crew = Crew(
        agents=[disaster_agent],
        tasks=[disaster_task],
        verbose=False
    )
    
    try:
        crew_result = disaster_crew.kickoff(inputs=inputs)
        
        if not crew_result or not getattr(crew_result, 'raw', None):
            log.warning("⚠️ [CREW] Gemini ha restituito stringa vuota. Le navi rimarranno in hold fino al prossimo ciclo.")
            return
            
        final_data = _parse_json_safe(crew_result.raw)
        producer = get_kafka_producer()
        
        if producer and final_data:
            payload = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "agent": "crewai_disaster",
                "action": "reasoning_completed",
                "status": "completed",
                "details": json.dumps(final_data),
                "duration_ms": int((time.time() - cycle_start) * 1000)
            }
            producer.send('marco.agent.activity', value=payload)
            execute_agent_decisions({"disaster_response": final_data}, cycle_id)

    except Exception as e:
         log.warning(f"🛑 [CREW] API Gemini sovraccarica: {e}. Ripristino al prossimo ciclo.")
         return

def run_fleet_agent(world_state: dict):
    """Worker Thread per l'agente flotta."""
    ships_db  = world_state.get("ships", {})
    orders_db = world_state.get("pending_orders", {})
    
    llm = LLM(
    model=LLM_MODEL,
    api_key=LLM_API_KEY,
    base_url=LLM_BASE_URL,
    provider="litellm"
    )

    fleet_agent = Agent(
    role="Fleet Capacity Manager",
    goal=(
        "Monitor fleet congestion and recommend spawning new ships ONLY when "
        "demand clearly exceeds supply. Avoid over-provisioning. "
        "Return a JSON object matching the FleetOutput schema."
    ),
    backstory=(
        "You are a long-term fleet health manager. "
        "You understand the cost of spawning new ships vs the cost of delays. "
        "You make data-driven decisions about fleet expansion. "
        "Always respond with raw JSON only — no markdown, no explanation."
    ),
    verbose=True,
    allow_delegation=False,
    llm=llm,
    step_callback=agent_step_callback,
    max_iter=3

    )

    fleet_task = Task(
    description=(
        "Analyze the current fleet capacity and pending orders to decide if spawning "
        "a new ship is justified.\n\n"
        "Fleet status:\n{fleet_status_json}\n\n"
        "Orders summary (analyze origin ports and urgency):\n{orders_summary_json}\n\n"
        "--- FINANCIAL METRICS & HEURISTICS ---\n"
        "1. SHIPYARD COSTS (Acquisition):\n"
        "   - ASIA (Shanghai, Singapore, Busan): $50,000,000 (Low cost)\n"
        "   - EUROPE (Rotterdam, Hamburg, Antwerp, Barcelona): $75,000,000 (High premium)\n"
        "   - AMERICAS/ME (Los Angeles, New York, Dubai): $85,000,000 (Extreme premium)\n"
        "2. ESTIMATED REVENUE:\n"
        "   - Normal order: ~$500,000 | Critical order: ~$1,500,000\n\n"
        "If you recommend spawning (recommend_spawn: true), you MUST:\n"
        "A) Choose a 'proposed_port'. CRITICAL: Look at the 'backlog_by_port' data in 'orders_summary_json'. You MUST pick the port that currently has the highest number of pending orders. Do NOT guess or default to Asian ports unless the data shows they are the most congested.\n"
        "B) Set 'estimated_cost_usd' based on the region of your chosen port.\n"
        "C) Generate a realistic, creative maritime vessel name (e.g., 'MSC Titan', 'Oceanic Horizon', 'Evergreen Vanguard') and set it in 'proposed_ship_name'.\n"
        "D) Set 'estimated_revenue_usd' and write a short 'roi_evaluation' justifying why spending the CapEx at this specific port is a good idea given its current backlog.\n\n"
        "CRITICAL FRAMEWORK RULE: You are operating inside the CrewAI framework. "
        "To successfully complete your task, you MUST prefix your raw JSON output with the exact words 'Final Answer: '.\n"
        "DO NOT use Markdown backticks. USE REAL DATA CALCULATED FROM THE INPUTS. Your output structure must look EXACTLY like this template:\n\n"
        "Final Answer: {\n"
        "  \"recommend_spawn\": <boolean>,\n"
        "  \"proposed_port\": \"<string_port_name>\",\n"
        "  \"estimated_cost_usd\": <integer_cost>,\n"
        "  \"proposed_ship_name\": \"<string_vessel_name>\",\n"
        "  \"estimated_revenue_usd\": <integer_revenue>,\n"
        "  \"roi_evaluation\": \"<string_your_detailed_reasoning>\"\n"
        "}"
    ),
    agent=fleet_agent,
    #async_execution=True,
    expected_output="A raw JSON object prefixed by 'Final Answer: '"
    )

    ships_list  = list(ships_db.values())
    orders_list = list(orders_db.values())
    
    available_ships = [s for s in ships_list if s.get("status") == "docked"]
    
    cycle_start = time.time()
    cycle_id = f"fleet-cycle-{int(cycle_start * 1000)}"
    log.info("[CREW] Avvio reasoning LLM (Fleet) in background...")

    port_backlog = world_state.get("physical_port_backlog", {})

    inputs = {
        "fleet_status_json": json.dumps({
            "docked": len(available_ships),
            "underway": len(ships_list) - len(available_ships)
        }),
        "orders_summary_json": json.dumps({
            "total_pending": len(orders_list),
            "backlog_by_port": port_backlog
        })
    }
    
    fleet_crew = Crew(
        agents=[fleet_agent],
        tasks=[fleet_task],
        verbose=False
    )
    log.info("[CREW] Inizio reasoning Flotta...")
    
    try:
        # Proteggiamo la chiamata all'API!
        crew_result = fleet_crew.kickoff(inputs=inputs)
        
        if not crew_result or not getattr(crew_result, 'raw', None):
            log.warning("⚠️ [CREW] Gemini ha restituito una stringa vuota (Possibile Rate Limit). Ignoro.")
            return

        final_data = _parse_json_safe(crew_result.raw)
        producer = get_kafka_producer()
        
        if producer and final_data:
            # ... (il tuo codice Kafka esistente) ...
            payload = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "agent": "crewai_fleet",
                "action": "reasoning_completed",
                "status": "completed",
                "details": json.dumps(final_data),
                "duration_ms": int((time.time() - cycle_start) * 1000)
            }
            producer.send('marco.agent.activity', value=payload)
            execute_agent_decisions({"fleet_recommendation": final_data}, cycle_id)

    except Exception as e:
        # Se LiteLLM o Gemini vanno in crash per le quote API, lo intercettiamo qui!
        log.warning(f"🛑 [CREW] API Gemini sovraccarica o errore di rete: {e}. L'agente flotta riproverà al prossimo ciclo.")
        return # Termina il thread senza far crollare nulla