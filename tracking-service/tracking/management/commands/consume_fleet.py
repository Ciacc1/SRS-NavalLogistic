import os
import json
from django.core.management.base import BaseCommand
from django.utils.dateparse import parse_datetime
from kafka import KafkaConsumer
from tracking.models import Ship, ShipPosition


class Command(BaseCommand):
    help = 'Consuma fleet.positions da Kafka e salva nel DB'

    def handle(self, *args, **kwargs):
        brokers = os.environ.get('KAFKA_BROKERS', 'kafka:29092').split(',')

        consumer = KafkaConsumer(
            'fleet.positions',
            bootstrap_servers=brokers,
            group_id='tracking-service',
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        )

        self.stdout.write('✓ Tracking Service in ascolto su fleet.positions...')

        for message in consumer:
            try:
                self.process_message(message.value)
                consumer.commit()
            except Exception as e:
                self.stderr.write(f'Errore: {e}')

    def process_message(self, data: dict):
        event_type = data.get('event_type')
        if event_type != 'ship_position':
            return

        cargo_data = data.get('cargo', {})

        ship, _ = Ship.objects.update_or_create(
            ship_id=data['ship_id'],
            defaults={
                'name':        data['name'],
                'type':        data.get('type', 'Container Ship'),
                'status':      data['status'],
                'origin':      data.get('origin'),
                'destination': data.get('destination'),
                'order_id':    data.get('order_id'),
                'company':     data.get('company'),
            }
        )

        ShipPosition.objects.get_or_create(
            ship=ship,
            timestamp=parse_datetime(data['timestamp']),
            defaults={
                'latitude':           data['position']['lat'],
                'longitude':          data['position']['lon'],
                'heading':            data.get('heading', 0),
                'speed_knots':        data.get('speed_knots', 0),
                'origin_port':        data.get('origin', ''),
                'destination_port':   data.get('destination', ''),
                'waypoints_left':     data.get('waypoints_left', []),
                'is_diversion':       data.get('is_diversion', False),
                'cargo_type':         cargo_data.get('type'),
                'cargo_tons':         cargo_data.get('tons'),
                'cargo_containers':   cargo_data.get('containers'),
            }
        )

        self.stdout.write(
            f"📍 {ship.name} @ "
            f"{data['position']['lat']:.2f}, "
            f"{data['position']['lon']:.2f} | {data['status']}"
        )