import time
from django.db import connections
from django.db.utils import OperationalError
from django.core.management.base import BaseCommand


class Command(BaseCommand):
    help = 'Aspetta che il database sia disponibile'

    def handle(self, *args, **kwargs):
        self.stdout.write('Aspetto il database...')
        db_conn = None
        attempts = 0
        while not db_conn:
            try:
                db_conn = connections['default']
                db_conn.ensure_connection()
                self.stdout.write(self.style.SUCCESS('✅ Database pronto!'))
            except OperationalError:
                attempts += 1
                self.stdout.write(f'Tentativo {attempts} - DB non pronto, aspetto 2s...')
                time.sleep(2)