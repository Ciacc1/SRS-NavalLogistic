"""
MARCO Tools - CrewAI tool wrappers for maritime logistics operations.

These tools are used by the CrewAI agents to interact with the maritime system.
They wrap existing functionality from the classic MARCO agents.
"""

import logging
import os
import json
import math
from typing import List, Dict, Any, Optional
from ortools.linear_solver import pywraplp
from ortools.constraint_solver import routing_enums_pb2
from ortools.constraint_solver import pywrapcp
from global_land_mask import globe
import logging

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("marco_tools")

# ============== PORTS DATABASE ==============
PORTS = {
    "Shanghai": (31.23, 121.47),
    "Singapore": (1.29, 103.85),
    "Rotterdam": (51.92, 4.48),
    "Hamburg": (53.55, 9.99),
    "Antwerp": (51.22, 4.40),
    "Los Angeles": (33.73, -118.26),
    "Busan": (35.10, 129.04),
    "Dubai": (25.27, 55.30),
    "New York": (40.67, -74.01),
    "Barcelona": (41.35, 2.16),
    "Hong Kong": (22.31, 114.17),
    "Tokyo": (35.68, 139.69),
    "Mumbai": (18.96, 72.82),
}

# ============== HELPER FUNCTIONS ==============

def haversine_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Calculate distance in degrees between two coordinates."""
    return math.hypot(lat2 - lat1, lon2 - lon1)

def calculate_ship_progress(ship: dict) -> float:
    """Calculate ship progress (0.0 to 1.0) based on waypoints_left."""
    if ship.get("status") == "docked":
        return 1.0
    waypoints_left = ship.get("waypoints_left", 0)
    total_waypoints = 20
    return max(0.0, 1.0 - (waypoints_left / total_waypoints))

def _haversine_distance_nm(lat1, lon1, lat2, lon2):
    R = 3440.065
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi/2)**2 + math.cos(phi1)*math.cos(phi2)*math.sin(dlambda/2)**2
    return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))

def _project_point(lat, lon, bearing_deg, distance_nm):
    """Proietta un punto a una certa distanza e angolo."""
    R = 3440.065  
    brng = math.radians(bearing_deg)
    lat1, lon1 = math.radians(lat), math.radians(lon)
    d = distance_nm / R

    lat2 = math.asin(math.sin(lat1) * math.cos(d) + 
                     math.cos(lat1) * math.sin(d) * math.cos(brng))
    lon2 = lon1 + math.atan2(math.sin(brng) * math.sin(d) * math.cos(lat1), 
                             math.cos(d) - math.sin(lat1) * math.sin(lat2))
    return math.degrees(lat2), math.degrees(lon2)

def _is_path_safe_on_water(lat1, lon1, lat2, lon2, step_nm=5.0):
    """
    RAYCASTING: Controlla la rotta facendo un 'campionamento' ogni 5 miglia nautiche.
    Se colpisce la terra, ritorna False.
    """
    total_dist = _haversine_distance_nm(lat1, lon1, lat2, lon2)
    if total_dist == 0: 
        return True
    
    # Quanti controlli fare (es. 50NM / 5NM = 10 controlli lungo la linea)
    steps = max(1, int(total_dist / step_nm))
    
    for i in range(1, steps + 1):
        fraction = i / steps
        # Interpolazione lineare semplice (va bene per brevi distanze)
        test_lat = lat1 + (lat2 - lat1) * fraction
        test_lon = lon1 + (lon2 - lon1) * fraction
        
        # Se un qualsiasi punto intermedio è terra, la rotta è fatale!
        if not globe.is_ocean(test_lat, test_lon):
            return False 
            
    return True

URGENCY_MULTIPLIER = {
    "low": 1,
    "medium": 5,
    "high": 20,
    "critical": 100
}

def _create_vrp_data_model(orders: list[dict], ships: list[dict]) -> dict:
    """Trasforma gli ordini e le navi in una matrice per il VRP."""
    data = {}
    
    num_ships = len(ships)
    num_orders = len(orders)
    # --- ESTRAZIONE CARICHI A BORDO ---
    loaded_orders = []
    for s_idx, ship in enumerate(ships):
        manifest = ship.get("cargo_manifest", {})  # Dizionario degli ordini in stiva
        for order_id, cargo in manifest.items():
            loaded_orders.append({
                "ship_idx": s_idx,
                "order_id": order_id,
                "delivery": cargo.get("delivery", ""),
                "weight_tons": int(cargo.get("weight_tons", 1000)),
                "urgency": cargo.get("urgency", "high") # Diamo alta priorità a chi è già a bordo
            })
            
    num_loaded = len(loaded_orders)
    
    # --- 1. MAPPATURA DEI NODI (Coordinate) ---
    locations = []
    
    # Nodi [0 ... N-1]: Posizione di partenza delle navi
    for ship in ships:
        locations.append((ship.get("lat", 0.0), ship.get("lon", 0.0)))
        
    # Nodi [N ... N+M-1]: Porti di Pickup degli ordini
    for order in orders:
        coords = PORTS.get(order.get("pickup", ""), (0.0, 0.0))
        locations.append(coords)
        
    # Nodi [N+M ... N+2M-1]: Porti di Delivery degli ordini
    for order in orders:
        coords = PORTS.get(order.get("delivery", ""), (0.0, 0.0))
        locations.append(coords)

    # Nodi [S+2P ... S+2P+L-1]: Deliveries OBBLIGATORI (Ordini a bordo)
    for load in loaded_orders: locations.append(PORTS.get(load.get("delivery", ""), (0.0, 0.0)))
        
    # Ultimo Nodo: "Dummy End Node" (permette alle navi di terminare ovunque)
    locations.append((0.0, 0.0))
    dummy_end_index = len(locations) - 1

    

    # --- 2. MATRICE DELLE DISTANZE (solo numeri INTERI) ---
    num_locations = len(locations)
    distance_matrix = []
    for i in range(num_locations):
        row = []
        for j in range(num_locations):
            # Se andiamo verso/dal Nodo di fine, il costo è 0
            if i == dummy_end_index or j == dummy_end_index:
                row.append(0)
            else:
                dist = haversine_deg(locations[i][0], locations[i][1], locations[j][0], locations[j][1])
                # Il VRP accetta solo interi. Arrotondiamo la distanza.
                row.append(int(dist))
        distance_matrix.append(row)
        
    data['distance_matrix'] = distance_matrix
    data['num_vehicles'] = num_ships
    
    # Nodi di partenza (gli indici delle navi) e nodi di fine (tutti al Dummy End)
    data['starts'] = list(range(num_ships))
    data['ends'] = [dummy_end_index] * num_ships


    
    # --- 3. DIMENSIONE CAPACITÀ (Demands) ---
    data['vehicle_capacities'] = [
        int(s.get("capacity_teu", 20000))
        for s in ships
    ]

    # 1. Calcoliamo il "Capitale Iniziale" (il peso fisico attualmente a bordo)
    initial_loads = [0] * num_ships
    for load in loaded_orders:
        weight = int(load.get("weight_tons", 1000))
        initial_loads[load["ship_idx"]] += weight

    # Sicurezza fisica: se il simulatore ha esagerato, diciamo al VRP che la nave è al 100% (non oltre)
    for i in range(num_ships):
        if initial_loads[i] > data['vehicle_capacities'][i]:
            initial_loads[i] = data['vehicle_capacities'][i]
    data['initial_loads'] = initial_loads

    # 2. Vettore delle variazioni (0 ai nodi di partenza)
    demands = [0] * num_ships 
    
    # + Pickup Nuovi Ordini
    for order in orders:
        weight = int(order.get("weight_tons", 1000))
        demands.append(weight)  
        
    # - Delivery Nuovi Ordini
    for order in orders:
        weight = int(order.get("weight_tons", 1000))
        demands.append(-weight) 

    # - Delivery Mandatory (Scarico merce già a bordo)
    for load in loaded_orders:
        weight = int(load.get("weight_tons", 1000))
        demands.append(-weight) 

    demands.append(0) # Nodo fittizio finale
    data['demands'] = demands
    
    # --- 4. COPPIE PICKUP & DELIVERY ---
    # Diciamo al solver quali nodi sono collegati (es. il Pickup 1 va col Delivery 1)
    pickups_deliveries = []
    for i in range(num_orders):
        pickup_idx = num_ships + i
        delivery_idx = num_ships + num_orders + i
        pickups_deliveries.append([pickup_idx, delivery_idx])
        
    data['pickups_deliveries'] = pickups_deliveries

    urgency_multipliers = []
    for order in orders:
        urgency_str = order.get("urgency", "low")
        urgency_multipliers.append(URGENCY_MULTIPLIER.get(urgency_str, 1))
        
    data['urgency_multipliers'] = urgency_multipliers
    mandatory_deliveries = []
    for i in range(num_loaded):
        node_idx = num_ships + 2 * num_orders + i
        mandatory_deliveries.append({
            "node": node_idx,
            "ship_idx": loaded_orders[i]["ship_idx"],
            "mult": URGENCY_MULTIPLIER.get(loaded_orders[i]["urgency"], 2) # Base alta perché sono già in stiva
        })
    data['mandatory_deliveries'] = mandatory_deliveries
    
    # Salviamo i riferimenti per ricostruire la rotta alla fine
    data['pending_ref'] = orders
    data['loaded_ref'] = loaded_orders

    return data




# ============== ROUTING TOOLS ==============

def optimize_assignments(pending_orders: List[dict], available_ships: List[dict]) -> List[dict]:
    """Ottimizzazione tramite VRP (Pickup & Delivery con Capacità)."""
    if not pending_orders or not available_ships:
        return []
    
    try:
        # 1. Creiamo la matrice dei dati
        data = _create_vrp_data_model(pending_orders, available_ships)
        
        # 2. Risolviamo il problema VRP
        assignments = _solve_vrp(data, pending_orders, available_ships)
        
        if assignments:
            log.info(f"[ROUTING] VRP: Assegnati {len(assignments)} ordini con successo.")
            return assignments
            
    except Exception as e:
        log.warning(f"[ROUTING] OR-Tools VRP fallito ({e}), uso fallback greedy")
    
    # Fallback in caso di errore
    return _solve_greedy(pending_orders, available_ships)

def _solve_vrp(data: dict, orders: List[dict], ships: List[dict]) -> List[dict]:
    """Risolve il problema VRP e restituisce gli assegnamenti ordinati."""
    
    # 1. Inizializzazione Manager e Modello
    manager = pywrapcp.RoutingIndexManager(
        len(data['distance_matrix']),
        data['num_vehicles'],
        data['starts'],
        data['ends']
    )
    routing = pywrapcp.RoutingModel(manager)

    # 2. Callback della Distanza
    def distance_callback(from_index, to_index):
        try:
            from_node = manager.IndexToNode(from_index)
            to_node = manager.IndexToNode(to_index)
            
            # 🚨 Assicurati di forzare la conversione a intero (int)
            dist = data['distance_matrix'][from_node][to_node]
            return int(dist)
            
        except Exception as e:
            # Se la matrice è sballata, lo vediamo qui invece di far crashare il solver!
            print(f"⚠️ [VRP CRASH EVITATO] Errore Callback: {e} | from_node: {from_node}, to_node: {to_node}")
            return 9999999 # Ritorna una distanza enorme come fallback sicuro

    transit_callback_index = routing.RegisterTransitCallback(distance_callback)
    routing.SetArcCostEvaluatorOfAllVehicles(transit_callback_index)

    # Aggiungiamo una Dimensione per la Distanza
    routing.AddDimension(
        transit_callback_index,
        0,       # Nessun tempo di attesa/slack
        500000,   # Distanza massima percorribile da una nave (abbastanza grande)
        True,    # Inizia da zero
        'Distance'
    )
    distance_dimension = routing.GetDimensionOrDie('Distance')
    # Penalità globale per bilanciare il carico tra le navi (evita che una nave faccia tutto) - Se troppo alta, il solver preferisce non assegnare ordini piuttosto che farne fare troppi a una nave.
    distance_dimension.SetGlobalSpanCostCoefficient(100) 

    routing.AddConstantDimension(
        1,          # Ogni tappa aumenta il contatore di 1
        20,         # MAX 20 tappe per nave
        True,       # Parti da zero
        "Stops"
    )

    # 3. Callback della Capacità
    def demand_callback(from_index):
        from_node = manager.IndexToNode(from_index)
        return data['demands'][from_node]

    demand_callback_index = routing.RegisterUnaryTransitCallback(demand_callback)
    
    routing.AddDimensionWithVehicleCapacity(
        demand_callback_index,
        0,  # Nessuno slack extra
        data['vehicle_capacities'],  # Limiti fisici rigorosi!
        False, # 🚨 FONDAMENTALE: False permette di iniziare con stiva non vuota
        'Capacity'
    )
    capacity_dimension = routing.GetDimensionOrDie('Capacity')

    # 🚨 INIZIALIZZAZIONE CAPITALE: Settiamo il carico iniziale su ogni nave
    for vehicle_id in range(data['num_vehicles']):
        start_index = routing.Start(vehicle_id)
        iniziale = data['initial_loads'][vehicle_id]
        capacity_dimension.CumulVar(start_index).SetValue(iniziale)

    # 4. Vincoli di Pickup e Delivery per Nuovi Ordini
    for i, request in enumerate(data['pickups_deliveries']):
        pickup_index = manager.NodeToIndex(request[0])
        delivery_index = manager.NodeToIndex(request[1])
        routing.AddPickupAndDelivery(pickup_index, delivery_index)

        # 🚨 ANTI-ORFANI: Stessa nave, o scartati entrambi. (Niente crash Stato 2)
        routing.solver().Add(
            routing.VehicleVar(pickup_index) == routing.VehicleVar(delivery_index)
        )

        mult = data['urgency_multipliers'][i]
        drop_penalty = int(10000000 * mult)
        
        # Rendiamo i nuovi ordini opzionali
        routing.AddDisjunction([pickup_index], drop_penalty)
        routing.AddDisjunction([delivery_index], drop_penalty)

        urgency_travel_cost = int(2 * mult)
        distance_dimension.SetCumulVarSoftUpperBound(delivery_index, 0, urgency_travel_cost)

    # 5. Vincoli FERREI per ORDINI GIA' A BORDO
    for load_info in data['mandatory_deliveries']:
        node_idx = manager.NodeToIndex(load_info['node'])
        mult = float(load_info['mult'])
        # 1. Recupero dell'identificatore (evitando la trappola dello "Zero Falso")
        # In Python: 0 or None -> None. Usiamo un controllo esplicito.
        identificatore = load_info.get('ship_idx')
        if identificatore is None:
            identificatore = load_info.get('ship_id')
        
        # Se non c'è proprio nulla, saltiamo l'ordine in silenzio
        if identificatore is None:
            continue
            
        true_vehicle_index = None
        
        # 2. Mappatura dell'identificatore all'indice numerico (0, 1, 2...)
        # CASO A: È già un indice numerico (intero o stringa numerica)
        if isinstance(identificatore, int) or (isinstance(identificatore, str) and identificatore.isdigit()):
            true_vehicle_index = int(identificatore)
            
        # CASO B: È il nome/ID della nave (es: "SHIP-004")
        elif isinstance(identificatore, str):
            # Cerchiamo l'indice nella lista 'ships' passata alla funzione
            for v_idx, nave in enumerate(ships):
                if nave.get("ship_id") == identificatore or nave.get("id") == identificatore:
                    true_vehicle_index = v_idx
                    break
                    
        # 3. Applicazione dei vincoli a OR-Tools
        # Usiamo 'is not None' per includere correttamente l'indice 0
        if true_vehicle_index is not None:
            _node = int(node_idx)
            _veh = int(true_vehicle_index)
            
            # FIX DEFINITIVO: Bypassiamo il bug C++ del SetAllowedVehicles
            # -1: l'ordine può essere rimosso (disjunction) se necessario
            # _veh: se l'ordine viene mantenuto, DEVE farlo questa nave
            routing.VehicleVar(_node).SetValues([-1, _veh])
            
            # Aggiungiamo la possibilità di "drop" con penale elevatissima
            routing.AddDisjunction([_node], 100000000)
            
            # Gestione urgenza/costo viaggio
            urgency_travel_cost = int(15 * mult)
            distance_dimension.SetCumulVarSoftUpperBound(_node, 0, urgency_travel_cost)
        else:
            logging.getLogger("marco_tools").warning(f"[VRP] Impossibile mappare la nave {identificatore} a un indice numerico!")

    # 6. Impostazioni di Ricerca e Risoluzione
    search_parameters = pywrapcp.DefaultRoutingSearchParameters()
    # 🚨 PATH_CHEAPEST_ARC: Perfetto in sinergia con VehicleVar e initial_loads
    search_parameters.first_solution_strategy = (
        routing_enums_pb2.FirstSolutionStrategy.PATH_CHEAPEST_ARC)
    search_parameters.local_search_metaheuristic = (
        routing_enums_pb2.LocalSearchMetaheuristic.GUIDED_LOCAL_SEARCH)
    search_parameters.time_limit.FromSeconds(5)

    # Eseguiamo il solver
    solution = routing.SolveWithParameters(search_parameters)
    status = routing.status() # <--- AGGIUNGI QUESTO

    
    log = logging.getLogger("marco_tools")
    log.info(f"[VRP DEBUG] Stato del Solver: {status}")

    # 6. Estrazione della Soluzione
    assignments = []
    if solution:
        num_ships = data['num_vehicles']
        num_orders = len(data['pending_ref'])
        
        for vehicle_id in range(num_ships):
            index = routing.Start(vehicle_id)
            ship_stops = []

            # Navighiamo lungo la rotta generata per questa nave
            while not routing.IsEnd(index):
                node_index = manager.IndexToNode(index)
                
                # Se il nodo corrente è un nodo di PICKUP (quelli nell'intervallo degli ordini)
                if num_ships <= node_index < num_ships + num_orders:
                    order = data['pending_ref'][node_index - num_ships]
                    ship_stops.append({"port": order.get("pickup"), "action": "pickup", "order_id": order.get("order_id"), "cargo": order})
                
                # Categoria 2: È un Delivery di un NUOVO ordine?
                elif num_ships + num_orders <= node_index < num_ships + 2 * num_orders:
                    order = data['pending_ref'][node_index - (num_ships + num_orders)]
                    ship_stops.append({"port": order.get("delivery"), "action": "delivery", "order_id": order.get("order_id"), "cargo": order})
                
                # Categoria 3: È un Delivery di un ordine GIA' A BORDO?
                elif num_ships + 2 * num_orders <= node_index < num_ships + 2 * num_orders + len(data['loaded_ref']):
                    load = data['loaded_ref'][node_index - (num_ships + 2 * num_orders)]
                    ship_stops.append({"port": load.get("delivery"), "action": "delivery", "order_id": load.get("order_id")})
                    
                index = solution.Value(routing.NextVar(index))
                
            if ship_stops:
                assignments.append({
                    "event_type": "route_assignment",
                    "ship_id": ships[vehicle_id].get("ship_id"),
                    "stops": ship_stops
                })
                
    return assignments

def _solve_greedy(orders: List[dict], ships: List[dict]) -> List[dict]:
    """Greedy fallback - assign nearest ship to each order."""
    if not orders or not ships:
        return []
    
    assignments = []
    available_ships = list(ships)  # Copy to track availability
    
    # Sort orders by urgency
    sorted_orders = sorted(orders, key=lambda o: (
        0 if o.get("urgency") == "critical" else
        1 if o.get("urgency") == "high" else 2
    ))
    
    for order in sorted_orders:
        if not available_ships:
            break
            
        pickup_coords = PORTS.get(order.get("pickup", ""), (0, 0))
        
        # Find nearest available ship
        nearest = min(available_ships, key=lambda s: haversine_deg(
            s.get("lat", 0), s.get("lon", 0),
            pickup_coords[0], pickup_coords[1]
        ))
        
        # 1. Recupera la stiva attuale (per non creare amnesia nel fallback)
        cargo_manifest = nearest.get("cargo_manifest", {})
        
        # 2. Crea la lista delle tappe in ordine logico
        ship_stops = []
        
        # Tappa 1: Ritiro del nuovo ordine
        ship_stops.append({
            "port": order.get("pickup"), 
            "action": "pickup", 
            "order_id": order.get("order_id"), 
            "cargo": order
        })
        
        # Tappa 2: Consegna del nuovo ordine
        ship_stops.append({
            "port": order.get("delivery"), 
            "action": "delivery", 
            "order_id": order.get("order_id")
        })
        
        # Tappe successive: Consegna della roba GIA' A BORDO (per evitare l'Anti-Amnesia)
        if cargo_manifest:
            for old_order_id, cargo_info in cargo_manifest.items():
                ship_stops.append({
                    "port": cargo_info.get("delivery"), 
                    "action": "delivery", 
                    "order_id": old_order_id
                })

        # Metti nel formato esatto che il Simulatore si aspetta!
        assignments.append({
            "event_type": "route_assignment",
            "ship_id": nearest.get("ship_id"),
            "stops": ship_stops
        })
    
    return assignments


# ============== DISASTER TOOLS ==============
def calculate_safe_evasion_waypoint(ship_lat: float, ship_lon: float, 
                                    disaster_lat: float, disaster_lon: float, 
                                    disaster_radius_nm: float) -> dict:
    """
    Calcola un waypoint di deviazione garantito su acqua per aggirare un disastro.
    Tenta prima l'accostata a dritta (starboard), se bloccata dalla terra tenta a sinistra (port).
    """
    safe_margin_nm = disaster_radius_nm + 50.0  # 50 miglia di margine di sicurezza
    
    # 1. Calcoliamo l'angolo (bearing) dalla nave verso il centro del disastro
    dlon = math.radians(disaster_lon - ship_lon)
    lat1 = math.radians(ship_lat)
    lat2 = math.radians(disaster_lat)
    
    y = math.sin(dlon) * math.cos(lat2)
    x = math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(dlon)
    bearing_rad = math.atan2(y, x)
    bearing_deg = (math.degrees(bearing_rad) + 360) % 360
    
    # 2. Definiamo le due opzioni di fuga (tangenti al disastro)
    # +90 gradi per dritta (starboard), -90 gradi (o +270) per sinistra (port)
    evasion_options = [
        {"angle": (bearing_deg + 90) % 360, "name": "dritta (starboard)"},
        {"angle": (bearing_deg - 90) % 360, "name": "sinistra (port)"}
    ]
    
    # 3. Testiamo le rotte
    for option in evasion_options:
        # Proiettiamo il punto dal centro del disastro verso l'esterno
        ev_lat, ev_lon = _project_point(disaster_lat, disaster_lon, option["angle"], safe_margin_nm)
        
        # A. Il punto di destinazione si trova in acqua?
        if globe.is_ocean(ev_lat, ev_lon):
            # B. Il raggio laser (raycasting) dalla nave al punto colpisce la terra?
            if _is_path_safe_on_water(ship_lat, ship_lon, ev_lat, ev_lon):
                return {
                    "lat": round(ev_lat, 4),
                    "lon": round(ev_lon, 4),
                    "status": "safe_water",
                    "reason": f"Deviazione sicura a {safe_margin_nm} NM dal centro (accostata a {option['name']})."
                }
                
    # 4. Fallback se sia a destra che a sinistra c'è terraferma
    return {
        "status": "error",
        "reason": "Impossibile trovare una rotta sicura. La terraferma blocca sia l'accostata a dritta che a sinistra."
    }

def get_nearest_safe_port(disaster_location: tuple, forbidden_ports: List[str]) -> Optional[dict]:
    """
    Find the nearest safe port not in the disaster zone.
    
    Args:
        disaster_location: (lat, lon) tuple
        forbidden_ports: List of port names to avoid
    
    Returns:
        Dict with 'port_name', 'lat', 'lon', 'distance_deg'
    """
    safe_ports = [(name, coords) for name, coords in PORTS.items() 
                  if name not in forbidden_ports]
    
    if not safe_ports:
        return None
    
    nearest = min(safe_ports, key=lambda p: haversine_deg(
        disaster_location[0], disaster_location[1],
        p[1][0], p[1][1]
    ))
    
    return {
        "port_name": nearest[0],
        "lat": nearest[1][0],
        "lon": nearest[1][1],
        "distance_deg": haversine_deg(disaster_location[0], disaster_location[1], 
                                       nearest[1][0], nearest[1][1])
    }


def get_ship_details(ship_id: str, ships_db: dict) -> Optional[dict]:
    """Get detailed info for a specific ship."""
    return ships_db.get(ship_id)


# ============== FLEET TOOLS ==============

def get_fleet_status(ships_db: dict) -> dict:
    """
    Analyze fleet capacity and congestion.
    
    Returns:
        Dict with 'total', 'docked', 'underway', 'congestion_level'
    """
    if not ships_db:
        return {"total": 0, "docked": 0, "underway": 0, "congestion_level": "low"}
    
    total = len(ships_db)
    docked = sum(1 for s in ships_db.values() if s.get("status") == "docked")
    underway = total - docked
    
    # Congestion logic
    if underway == 0:
        congestion = "low" if docked >= 3 else "moderate"
    elif docked == 0:
        congestion = "critical"
    else:
        congestion = "moderate"
    
    return {
        "total": total,
        "docked": docked, 
        "underway": underway,
        "congestion_level": congestion
    }


def get_pending_orders_summary(orders_db: dict) -> dict:
    """Get summary of pending orders."""
    if not orders_db:
        return {"total": 0, "critical": 0, "normal": 0}
    
    critical = sum(1 for o in orders_db.values() 
                   if o.get("urgency") in ("critical", "high"))
    
    return {
        "total": len(orders_db),
        "critical": critical,
        "normal": len(orders_db) - critical
    }
