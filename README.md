# MARCO — Maritime Agent Reasoning & Coordination Operator

MARCO is an event-driven, multi-agent system for autonomous maritime fleet management. It combines deterministic optimization (Google OR-Tools) with LLM-based reasoning (Gemini 2.5 Pro via CrewAI) to coordinate cargo assignments, respond to maritime disasters in real time, and manage long-term fleet capacity — all over an Apache Kafka message bus.

The system is designed for horizontal scalability and operational resilience: every MARCO service is stateless and independently deployable, Kafka consumer groups provide automatic load balancing across replicas, and LLM workloads are gated by semaphore-bounded thread pools with backpressure to absorb API rate limits without cascading failures.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        SIMULATORS                               │
│  fleet-simulator  │  cargo-simulator  │  disaster-simulator     │
│  (fleet.positions)│  (cargo.orders)   │  (disaster.events)      │
└────────────┬──────┴────────┬──────────┴──────────┬─────────────┘
             │               │                      │
             └───────────────▼──────────────────────┘
                         Apache Kafka
             ┌───────────────┬──────────────────────┐
             │               │                      │
     ┌───────▼──────┐ ┌──────▼──────┐  ┌───────────▼───────────┐
     │   OBSERVER   │ │ VRP ENGINE  │  │   DISASTER / FLEET    │
     │  (map-reduce)│ │ (OR-Tools)  │  │   CREW SERVICES (LLM) │
     └───────┬──────┘ └──────┬──────┘  └───────────┬───────────┘
             │               │                      │
             └───────────────▼──────────────────────┘
                         system_commands
                      fleet.assignments
                      marco.agent.activity
                             │
                    ┌────────▼────────┐
                    │    DASHBOARD    │
                    │  (FastAPI + WS) │
                    └─────────────────┘
```

---

## Services

### Simulators

**Fleet Simulator** (`simulator.py`)
Simulates a configurable number of cargo ships navigating real maritime routes. Each ship starts docked at a home port and only moves when it receives an assignment. The simulator handles hold, reroute, and resume commands from MARCO in real time via the `system_commands` topic. Positions are published to `fleet.positions` every second.

**Cargo Simulator**
Generates synthetic cargo orders at configurable intervals (origin port, destination port, cargo type, urgency level) and publishes them to `cargo.orders`.

**Disaster Simulator**
Generates maritime disaster events (storms, collisions, port closures, etc.) at random intervals and publishes them to `disaster.events`, each with an affected area defined by a center coordinate and a radius in nautical miles.

---

### MARCO Agent Services (`marco.py`, `observer.py`, `crew.py`)

MARCO runs as four independent microservices, selectable via the `SERVICE_ROLE` environment variable:

#### `OBSERVER`
Consumes all live topics (`fleet.positions`, `cargo.orders`, `disaster.events`, `fleet.assignments`) and maintains a global world state. For each incoming ship position it:
- Checks all active disasters against the ship's current position and planned route using precise haversine geometry and segment-circle intersection math (with a 1,500 NM action horizon).
- Emits `hold` commands to ships whose routes intersect a disaster area, and `resume_route` commands when the threat has cleared.
- Fires `agent.disaster.triggers` for any ship/disaster pair that needs LLM-level analysis.
- Tracks order backlog per port and fires `agent.fleet.triggers` when congestion exceeds thresholds.
- Exposes Prometheus metrics (active ships, docked ships, order queue depth, active disasters).

**Scalability:** multiple Observer replicas can run in parallel under the same Kafka consumer group (`observer-group`). Kafka distributes `fleet.positions` partitions across replicas automatically — each partition is processed by exactly one instance at a time, so throughput scales linearly with the number of partitions. Each replica maintains its own local world state shard; the VRP Engine aggregates partial snapshots via the `fleet.state.partials` topic (map-reduce pattern). If one replica crashes, Kafka triggers a rebalance and its partitions are immediately picked up by the surviving instances, with no message loss thanks to manual commit after processing.

#### `VRP_ENGINE`
A singleton service that aggregates partial fleet state via a map-reduce pattern and runs Google OR-Tools VRP (Vehicle Routing Problem) solver every 5 seconds against all pending cargo orders. Outputs optimised multi-stop assignments to `fleet.assignments`, resolving routes deterministically without LLM usage.

**Scalability:** the VRP Engine is intentionally a singleton (Kafka consumer group `vrp-engine-singleton`) because OR-Tools requires a globally consistent view of all ships and orders to produce optimal routes. Its input — the `fleet.state.partials` topic — is the aggregated output of all Observer replicas, so it scales with the Observer layer without needing replication itself. Solver runs are decoupled from the event loop via a polling interval, preventing backpressure from slow solves from blocking Kafka consumption.

#### `DISASTER_CREW`
Listens on `agent.disaster.triggers` and spawns a bounded pool of CrewAI worker threads (default: 3 concurrent). Each thread runs a `DisasterAgent` (Gemini 2.5 Pro) that receives the full world state snapshot and the target ship, then decides whether to `reroute` (with a specific deviation waypoint), `monitor`, or maintain a `hold`. Results are published as commands to `system_commands` and as reasoning traces to `marco.agent.activity`.

**Scalability and reliability:** the concurrency limit is enforced by a `threading.Semaphore`, which acts as a backpressure valve — if all LLM slots are busy, the Kafka consumer blocks rather than spawning unbounded threads. A task deduplication set prevents the same ship/disaster pair from being analyzed twice in parallel. Multiple `DISASTER_CREW` replicas can run under the same consumer group (`disaster-llm-group`): Kafka partitioning ensures each trigger is processed by exactly one replica, providing both horizontal scale-out and fault tolerance. `MAX_CONCURRENT_LLM` can be tuned per replica via environment variable.

#### `FLEET_CREW`
Listens on `agent.fleet.triggers` and runs a `FleetCapacityManager` agent (Gemini 2.5 Pro) that analyses fleet congestion and port backlog data to decide whether to recommend spawning a new ship. If it does, it proposes a port (chosen from the highest-backlog port in the data), a vessel name, and a full ROI evaluation including acquisition cost and estimated revenue. The proposal is sent to `fleet.spawn_proposals` and surfaced to operators in the dashboard for human approval.

**Reliability:** fleet expansion decisions are deliberately kept human-in-the-loop. The LLM emits a *proposal*, not a direct command; an operator must approve it in the dashboard before a `spawn_ship` command is issued to the simulator. A built-in 10-second cooldown after each LLM cycle prevents the agent from flooding the API during congestion spikes. Like the Disaster Crew, it is protected by a semaphore and a deduplication lock, and can be scaled to multiple replicas via its consumer group (`fleet-llm-group`).

---

### Dashboard (`app.py`)
A FastAPI application providing a real-time web dashboard. It consumes all Kafka topics and pushes updates to connected browsers via WebSocket. Features include:

- Live map of all ships with status (underway, docked, holding, rerouted).
- Feed of incoming cargo orders and active assignments.
- Active disaster overlay.
- Agent activity panel showing live LLM reasoning traces streamed from `marco.agent.activity`.
- Operator approval UI for fleet spawn proposals, which sends the final `spawn_ship` command back to the fleet simulator via `system_commands`.

---

---

## Scalability & Reliability

MARCO is built around a set of architectural principles that allow it to scale horizontally and remain operational under failure or load spikes.

**Kafka as the reliability backbone.** All inter-service communication is asynchronous and durable. Every topic retains messages until explicitly committed by the consumer, so a restarting service resumes exactly where it left off. The `acks=all` producer setting ensures no message is acknowledged unless it has been written to all in-sync replicas. Consumers use manual commit after processing, preventing silent message loss on crashes.

**Stateless, independently deployable services.** Each MARCO role (`OBSERVER`, `VRP_ENGINE`, `DISASTER_CREW`, `FLEET_CREW`) is a separate process with no shared in-memory state. Replicas are added by simply running more containers with the same `SERVICE_ROLE`. Kafka consumer group semantics guarantee that each message is processed by exactly one replica, so adding instances increases throughput without duplicating work.

**Observer horizontal scaling via map-reduce.** The Observer layer is designed to shard across replicas: `fleet.positions` partitions are distributed by Kafka across running instances (one partition per replica at most). Each Observer shard processes its own subset of ships and publishes partial world snapshots to `fleet.state.partials`. The VRP Engine then performs the reduce step by merging all partials into a single global state before running the solver. This architecture means the safety-critical observation pipeline scales linearly with the number of `fleet.positions` partitions — simply increase partition count and add Observer replicas.

**Semaphore-based backpressure for LLM workloads.** LLM inference is expensive and rate-limited. Both `DISASTER_CREW` and `FLEET_CREW` use `threading.Semaphore` to cap concurrent Gemini API calls. When all slots are occupied, the Kafka consumer blocks at the source rather than queuing unbounded work in memory. This prevents OOM conditions and API quota exhaustion during traffic spikes. `MAX_CONCURRENT_LLM` is tunable per replica.

**Task deduplication.** Each Crew service maintains an in-memory set of active task keys (e.g. `disaster_id + ship_id`). Duplicate triggers arriving before a task completes are discarded, preventing redundant LLM calls and conflicting commands to the same ship.

**Graceful degradation on LLM failure.** If Gemini returns an empty response or throws a rate-limit exception, the agent logs a warning and returns cleanly — no exception propagates to the Kafka consumer loop, no message is left uncommitted, and the system continues processing other events. The affected ship remains in its last safe state (e.g. `holding`) until the next successful cycle.

**Human-in-the-loop for irreversible decisions.** Fleet expansion (spawning a new ship) is a high-cost, irreversible action. MARCO never executes it autonomously: the Fleet Crew emits a *proposal* to `fleet.spawn_proposals`, which the dashboard surfaces for operator approval. Only an explicit HTTP POST from the operator triggers the actual `spawn_ship` command.

---

## Kafka Topics

| Topic | Producer | Consumers |
|---|---|---|
| `fleet.positions` | Fleet Simulator | Observer, Dashboard |
| `cargo.orders` | Cargo Simulator | VRP Engine, Dashboard |
| `disaster.events` | Disaster Simulator | Observer, Dashboard |
| `fleet.assignments` | VRP Engine | Fleet Simulator, Dashboard |
| `fleet.state.partials` | Observer | VRP Engine |
| `agent.disaster.triggers` | Observer | Disaster Crew |
| `agent.fleet.triggers` | Observer | Fleet Crew |
| `system_commands` | Disaster Crew, Dashboard | Fleet Simulator |
| `fleet.spawn_proposals` | Fleet Crew | Dashboard |
| `marco.agent.activity` | Disaster Crew, Fleet Crew | Dashboard |
| `delivery.completed` | Fleet Simulator | — |

---

## Tech Stack

- **Python 3.11+**
- **Apache Kafka** (Confluent Platform 7.5) — event bus
- **CrewAI** — multi-agent orchestration framework
- **Google Gemini 2.5 Pro** (via LiteLLM proxy) — LLM reasoning
- **Google OR-Tools** — deterministic VRP solver
- **FastAPI + WebSocket** — real-time dashboard backend
- **aiokafka** — async Kafka client for the fleet simulator
- **global-land-mask** — land collision avoidance for routing
- **Prometheus** — operational metrics
- **Docker / Docker Compose** — container orchestration

---

## Quick Start

**Prerequisites:** Docker, Docker Compose, a valid `LLM_API_KEY` for the LiteLLM proxy.

```bash
# Clone the repository
git clone <repo-url>
cd marco

# Set your LLM API key
export LLM_API_KEY=your_key_here

# Start the full stack
docker compose up --build
```

Services will be available at:
- **Dashboard:** http://localhost:8080
- **Kafka UI:** http://localhost:8081
- **Kafka broker (external):** localhost:9092

---

## Configuration

All services are configured via environment variables. Key variables:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Kafka broker address |
| `SERVICE_ROLE` | `OBSERVER` | MARCO role: `OBSERVER`, `VRP_ENGINE`, `DISASTER_CREW`, `FLEET_CREW` |
| `LLM_API_KEY` | — | API key for LiteLLM / Gemini |
| `NUM_SHIPS` | `8` | Number of ships to simulate |
| `PUBLISH_INTERVAL` | `1.0` | Ship position publish interval (seconds) |
| `MAX_CONCURRENT_LLM` | `3` | Max parallel LLM agents (Disaster Crew) |
| `SNAPSHOT_INTERVAL` | `2` | Observer snapshot interval (seconds) |
| `DISASTER_INTERVAL_MIN/MAX` | `20` / `60` | Disaster generation interval (seconds) |
| `ORDER_INTERVAL_MIN/MAX` | `2` / `5` | Cargo order generation interval (seconds) |

---

## Ports Reference

The simulator knows 10 major world ports: Shanghai, Singapore, Rotterdam, Hamburg, Antwerp, Los Angeles, Busan, Dubai, New York, and Barcelona. All routing between ports follows real maritime waypoints (Suez Canal, Strait of Malacca, Strait of Gibraltar, Cape of Good Hope, Panama Canal, etc.).

