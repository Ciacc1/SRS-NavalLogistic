from rest_framework import viewsets
from rest_framework.decorators import action
from rest_framework.response import Response
from django.db.models import Prefetch

from .models import Ship, ShipPosition
from .serializers import ShipSerializer, ShipPositionSerializer


class ShipViewSet(viewsets.ReadOnlyModelViewSet):
    queryset         = Ship.objects.all()
    serializer_class = ShipSerializer

    # Aggiunge un endpoint custom accessibile via GET su /ships/navigating-routes/
    @action(detail=False, methods=['get'], url_path='navigating-routes')
    def navigating_routes(self, request):
        """
        Restituisce tutte le navi in navigazione con la loro posizione più recente
        e i waypoint rimanenti.
        """
        # 1. Ottimizzazione: pre-carichiamo le posizioni ordinate per data decrescente 
        # per evitare il problema delle query N+1 nel database.
        latest_positions_prefetch = Prefetch(
            'positions',
            queryset=ShipPosition.objects.order_by('-timestamp'),
            to_attr='ordered_positions'
        )
        
        # 2. Filtriamo le navi in navigazione. 
        # NOTA: Sostituisci 'in_transit' con il valore esatto che usi nel campo `status`
        # (es. 'navigating', 'underway', 'active'). Se vuoi tutte le navi, rimuovi il .filter().
        ships_in_navigation = Ship.objects.filter(
            status__iexact='underway'
        ).prefetch_related(latest_positions_prefetch)
        
        # 3. Costruiamo la risposta estraendo solo l'ultima posizione per ogni nave
        data = []
        for ship in ships_in_navigation:
            # Poiché le abbiamo ordinate per timestamp decrescente, l'indice 0 è l'ultimo rilevamento
            if ship.ordered_positions:
                latest_pos = ship.ordered_positions[0]
                
                data.append({
                    "ship_id": ship.ship_id,
                    "name": ship.name,
                    "status": ship.status,
                    "origin_port": latest_pos.origin_port,
                    "destination_port": latest_pos.destination_port,
                    "current_latitude": latest_pos.latitude,
                    "current_longitude": latest_pos.longitude,
                    "speed_knots": latest_pos.speed_knots,
                    "waypoints_left": latest_pos.waypoints_left,
                    "last_update": latest_pos.timestamp
                })
                
        return Response(data)


class ShipPositionViewSet(viewsets.ReadOnlyModelViewSet):
    serializer_class = ShipPositionSerializer

    def get_queryset(self):
        qs      = ShipPosition.objects.select_related('ship')
        ship_id = self.request.query_params.get('ship_id')
        if ship_id:
            qs = qs.filter(ship__ship_id=ship_id)
        return qs