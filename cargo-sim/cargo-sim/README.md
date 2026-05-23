# Cargo Naval Simulation

Ambiente di simulazione navale con 3 servizi indipendenti, Kafka e dashboard real-time.

## Architettura

```
FleetSimulator   ──publish──►  fleet.positions   ◄──consume──┐
CargoSimulator   ──publish──►  cargo.orders      ◄──consume──┤ Dashboard
DisasterSimulator──publish──►  disaster.events   ◄──consume──┘
                                    │
                              Apache Kafka
                            (+ Zookeeper)
```

## Avvio rapido

```bash
docker-compose up --build
```

## Servizi e porte

| Servizio       | URL                           | Descrizione                         |
|----------------|-------------------------------|-------------------------------------|
| Dashboard      | http://localhost:8080         | Mappa + pannelli real-time          |
| Kafka UI       | http://localhost:8081         | Monitor topic/messaggi Kafka        |
| Kafka broker   | localhost:9092                | Bootstrap server (uso esterno)      |

## Topic Kafka

### `fleet.positions`
Pubblicato ogni secondo per ogni nave.
```json
{
  "event_type": "ship_position",
  "timestamp": "2024-01-15T10:30:00Z",
  "ship_id": "SHIP-001",
  "name": "MSC Fortuna",
  "status": "underway",
  "position": { "lat": 31.23, "lon": 121.47 },
  "heading": 245.3,
  "speed_knots": 18.5,
  "origin": "Shanghai",
  "destination": "Rotterdam",
  "cargo": {
    "type": "Electronics",
    "tons": 45000,
    "containers": 1200
  }
}
```

### `cargo.orders`
Pubblicato ogni 5-15 secondi (configurabile).
```json
{
  "event_type": "cargo_order",
  "timestamp": "2024-01-15T10:30:00Z",
  "order_id": "uuid-v4",
  "company": "GlobalTrade Co.",
  "origin": "Shanghai",
  "destination": "Rotterdam",
  "cargo": {
    "category": "Electronics",
    "containers": 150,
    "weight_tons": 3200.5
  },
  "urgency": "high",
  "deadline": "2024-01-22T10:30:00Z",
  "special_handling": "refrigerated"
}
```

### `disaster.events`
Pubblicato ogni 20-60 secondi (configurabile).
```json
{
  "event_type": "disaster_event",
  "timestamp": "2024-01-15T10:30:00Z",
  "event_id": "uuid-v4",
  "disaster_type": "strait_closure",
  "subject": "Suez Canal",
  "description": "Suez Canal partially blocked by grounded bulk carrier.",
  "severity": 4,
  "duration_hours": 48,
  "estimated_end": "2024-01-17T10:30:00Z",
  "affected_area": {
    "center_lat": 30.5,
    "center_lon": 32.3,
    "radius_nm": 200
  },
  "advisory": "Significant disruption. Rerouting strongly advised."
}
```

## Variabili d'ambiente

### FleetSimulator
| Variabile             | Default | Descrizione                     |
|-----------------------|---------|---------------------------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Kafka broker                |
| `KAFKA_TOPIC`         | `fleet.positions` | Topic di pubblicazione    |
| `NUM_SHIPS`           | `5`     | Numero di navi simulate         |
| `PUBLISH_INTERVAL`    | `1.0`   | Secondi tra ogni pubblicazione  |

### CargoSimulator
| Variabile             | Default | Descrizione                     |
|-----------------------|---------|---------------------------------|
| `ORDER_INTERVAL_MIN`  | `5`     | Intervallo minimo (secondi)     |
| `ORDER_INTERVAL_MAX`  | `15`    | Intervallo massimo (secondi)    |

### DisasterSimulator
| Variabile              | Default | Descrizione                    |
|------------------------|---------|--------------------------------|
| `DISASTER_INTERVAL_MIN`| `20`    | Intervallo minimo (secondi)    |
| `DISASTER_INTERVAL_MAX`| `60`    | Intervallo massimo (secondi)    |

## Tipi di disastro simulati

- `port_closure` — chiusura porto (sciopero, guasto, sicurezza)
- `route_closure` — chiusura rotta commerciale
- `strait_closure` — blocco stretto/canale (Suez, Panama, Ormuz…)
- `severe_weather` — meteo avverso (tempeste, cicloni, nebbia, ghiaccio)
- `ship_breakdown` — guasto nave (motore, timone, blackout)
- `cargo_incident` — incidente al carico (incendio, fuoriuscita, gru)
- `cyber_attack` — attacco informatico a sistemi portuali

## Scala di severità disastri

| Livello | Descrizione          | Advisory                                          |
|---------|----------------------|---------------------------------------------------|
| 1       | Minore               | Monitor situation. No rerouting expected.         |
| 2       | Moderato             | Minor delays possible. Review schedules.          |
| 3       | Significativo        | Moderate disruption. Consider alternative routes. |
| 4       | Grave                | Significant disruption. Rerouting strongly advised.|
| 5       | Catastrofico         | Critical event. All transits suspended.           |

## Consumare i topic da fuori Docker

```bash
# Installare kafkacat / kcat
kcat -b localhost:9092 -t fleet.positions -C | jq .
kcat -b localhost:9092 -t disaster.events -C | jq .
```

## Fermare l'ambiente

```bash
docker-compose down          # ferma e rimuove i container
docker-compose down -v       # rimuove anche i volumi Kafka
```
