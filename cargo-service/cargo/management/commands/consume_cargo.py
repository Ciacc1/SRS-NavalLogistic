import os
import json
from django.core.management.base import BaseCommand
from django.utils.dateparse import parse_datetime
from kafka import KafkaConsumer
from cargo.models import CargoOrder, CargoAssignment


class Command(BaseCommand):
    help = 'Consuma cargo.orders, fleet.assignments, fleet.assignment.ack e delivery.completed da Kafka'

    def handle(self, *args, **kwargs):
        brokers = os.environ.get('KAFKA_BROKERS', 'kafka:29092').split(',')

        consumer = KafkaConsumer(
            'cargo.orders',
            'fleet.assignments',
            'fleet.assignment.ack',
            'delivery.completed',
            bootstrap_servers= brokers,
            group_id='cargo-service',
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        )

        self.stdout.write('✓ Cargo Service in ascolto su cargo.orders, fleet.assignments, fleet.assignment.ack e delivery.completed...')

        for message in consumer:
            try:
                if message.topic == 'cargo.orders':
                    self.process_cargo_order(message.value)
                elif message.topic == 'fleet.assignments':
                    self.process_assignment(message.value)
                elif message.topic == 'fleet.assignment.ack':
                    self.process_assignment_ack(message.value)
                elif message.topic == 'delivery.completed':
                    self.process_delivery_completed(message.value)
                consumer.commit()
            except Exception as e:
                self.stderr.write(f'Errore: {e}')

    def process_cargo_order(self, data: dict):
        event_type = data.get('event_type')
        if event_type != 'cargo_order':
            return

        cargo_data = data.get('cargo', {})

        CargoOrder.objects.update_or_create(
            order_id=data['order_id'],
            defaults={
                'timestamp': parse_datetime(data['timestamp']),
                'company': data.get('company', ''),
                'origin': data['origin'],
                'destination': data['destination'],
                'category': cargo_data.get('category', ''),
                'containers': cargo_data.get('containers', 0),
                'weight_tons': cargo_data.get('weight_tons', 0),
                'urgency': data.get('urgency', 'medium'),
                'deadline': parse_datetime(data.get('deadline')),
                'special_handling': data.get('special_handling'),
                'status': 'pending',
            }
        )

        self.stdout.write(
            f"📦 Order: {data['order_id'][:8]} | {data['origin']} → {data['destination']}"
        )

    def process_assignment(self, data: dict):
        event_type = data.get('event_type')
        if event_type != 'route_assignment':
            return

        order_id = data.get('order_id')
        try:
            order = CargoOrder.objects.get(order_id=order_id)
        except CargoOrder.DoesNotExist:
            self.stderr.write(f'Ordine {order_id} non trovato, salto assegnazione')
            return

        CargoAssignment.objects.update_or_create(
            assignment_id=data['assignment_id'],
            defaults={
                'order': order,
                'ship_id': data['ship_id'],
                'ship_name': data.get('ship_name', ''),
                'pickup': data['pickup'],
                'delivery': data['delivery'],
                'cargo': data.get('cargo', {}),
                'urgency': data.get('urgency', 'medium'),
                'is_diversion': data.get('is_diversion', False),
                'reason': data.get('reason', ''),
            }
        )

        order.status = 'assigned'
        order.save()

        self.stdout.write(
            f"🚢 Assignment: {data['ship_name']} → {data['pickup']} → {data['delivery']}"
        )

    def process_assignment_ack(self, data: dict):
        event_type = data.get('event_type')
        if event_type != 'assignment_acknowledged':
            return

        order_id = data.get('order_id')
        assignment_id = data.get('assignment_id')
        status = data.get('status')

        if status == 'accepted':
            try:
                order = CargoOrder.objects.get(order_id=order_id)
                if order.status == 'assigned':
                    order.status = 'in_transit'
                    order.save()
                    self.stdout.write(
                        f"✅ Order {order_id[:8]} confirmed by fleet, status: in_transit"
                    )
                else:
                    self.stdout.write(
                        f"⚠️ Order {order_id[:8]} ack received but status is {order.status}"
                    )
            except CargoOrder.DoesNotExist:
                self.stderr.write(f'Ordine {order_id} non trovato per ack')
        else:
            self.stderr.write(f'Ack con status non riconosciuto: {status}')

    def process_delivery_completed(self, data: dict):
        event_type = data.get('event_type')
        if event_type != 'delivery_completed':
            return

        order_id = data.get('order_id')
        delivery_port = data.get('delivery_port')

        try:
            order = CargoOrder.objects.get(order_id=order_id)
            if order.status == 'in_transit':
                order.status = 'delivered'
                order.save()
                self.stdout.write(
                    f"✅ Delivery completed: order {order_id[:8]} delivered at {delivery_port}"
                )
            else:
                self.stdout.write(
                    f"⚠️ Delivery received for order {order_id[:8]} but status is {order.status}, skipping"
                )
        except CargoOrder.DoesNotExist:
            self.stderr.write(f'Ordine {order_id} non trovato per delivery')