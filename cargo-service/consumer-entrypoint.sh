#!/bin/bash
set -e

echo "Waiting for database..."
python -c "
import os
import django
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'cargo_service.settings')
django.setup()
from django.db import connection
from django.core.management import call_command
import sys
for i in range(30):
    try:
        connection.ensure_connection()
        print('Database ready!')
        break
    except Exception as e:
        if i == 29:
            print(f'Database not available: {e}', file=sys.stderr)
            sys.exit(1)
        print(f'Waiting for database... ({i+1}/30)')
        import time
        time.sleep(1)
"

echo "Running migrations..."
python manage.py makemigrations cargo --noinput 2>/dev/null || true
python manage.py migrate --noinput

echo "Starting consumer..."
exec python manage.py consume_cargo