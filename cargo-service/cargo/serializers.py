from rest_framework import serializers
from .models import CargoOrder, CargoAssignment


class CargoAssignmentSerializer(serializers.ModelSerializer):
    class Meta:
        model = CargoAssignment
        fields = '__all__'


class CargoOrderSerializer(serializers.ModelSerializer):
    assignments = CargoAssignmentSerializer(many=True, read_only=True)

    class Meta:
        model = CargoOrder
        fields = [
            'order_id', 'timestamp', 'company', 'origin', 'destination',
            'category', 'containers', 'weight_tons', 'urgency', 'deadline',
            'special_handling', 'status', 'created_at', 'updated_at', 'assignments'
        ]