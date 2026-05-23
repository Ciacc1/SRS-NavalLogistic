from prometheus_client import Gauge, Counter, start_http_server

# --- SEMPLICI: aggiornate nel ciclo run() ---
active_ships_gauge    = Gauge("marco_ships_active", "Navi monitorate dall'observer")
docked_ships_gauge    = Gauge("marco_ships_docked", "Navi in stato docked")
orders_in_queue_gauge = Gauge("marco_orders_in_queue", "Ordini in coda senza assegnazione")
active_disasters_gauge = Gauge("marco_active_disasters", "Disaster events attivi")
ships_in_hold_gauge   = Gauge("marco_ships_in_hold", "Navi bloccate per disastri")
orders_delivered_total = Counter(
    'orders_delivered_total', 
    'totale di ordini consegnati'
)

active_disaster_agents_gauge = Gauge('marco_active_disaster_agents', 'Numero di agenti LLM disaster attualmente in esecuzione')
active_fleet_agents_gauge = Gauge('marco_active_fleet_agents', 'Numero di agenti LLM flotta attualmente in esecuzione')
# --- COMPLESSE: le affrontiamo dopo ---
# orders_assigned_total, orders_delivered_total, orders_in_transit_gauge