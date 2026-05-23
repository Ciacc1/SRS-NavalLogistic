from rest_framework import viewsets
from rest_framework.views import APIView
from rest_framework.response import Response
from django.db.models import Count
from .models import CargoOrder, CargoAssignment
from .serializers import CargoOrderSerializer, CargoAssignmentSerializer


class CargoOrderViewSet(viewsets.ReadOnlyModelViewSet):
    queryset = CargoOrder.objects.all().order_by('-created_at')
    serializer_class = CargoOrderSerializer
    lookup_field = 'order_id'

    def get_queryset(self):
        qs = super().get_queryset()
        status = self.request.query_params.get('status')
        if status:
            qs = qs.filter(status=status)
        return qs


class CargoAssignmentViewSet(viewsets.ReadOnlyModelViewSet):
    queryset = CargoAssignment.objects.all().order_by('-created_at')
    serializer_class = CargoAssignmentSerializer

    def get_queryset(self):
        qs = super().get_queryset()
        ship_id = self.request.query_params.get('ship_id')
        if ship_id:
            qs = qs.filter(ship_id=ship_id)
        return qs


class StatsView(APIView):
    def get(self, request):
        total_orders = CargoOrder.objects.count()
        by_status = CargoOrder.objects.values('status').annotate(count=Count('status'))
        total_assignments = CargoAssignment.objects.count()
        
        return Response({
            'total_orders': total_orders,
            'total_assignments': total_assignments,
            'by_status': {item['status']: item['count'] for item in by_status}
        })