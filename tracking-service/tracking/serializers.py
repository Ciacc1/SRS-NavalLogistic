from rest_framework import serializers
from .models import Ship, ShipPosition


class ShipPositionSerializer(serializers.ModelSerializer):
    class Meta:
        model  = ShipPosition
        fields = '__all__'


class ShipSerializer(serializers.ModelSerializer):
    last_position = serializers.SerializerMethodField()

    def get_last_position(self, obj):
        pos = obj.positions.first()
        return ShipPositionSerializer(pos).data if pos else None

    class Meta:
        model  = Ship
        fields = [
            'ship_id', 'name', 'type', 'status', 
            'last_seen', 'origin', 'destination', 'order_id', 'company',
            'last_position'
        ]