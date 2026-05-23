#!/bin/bash
set -e

echo "Waiting for database..."
until python -c "import django; django.setup()" 2>/dev/null; do
    sleep 1
done

echo "Running migrations..."
python manage.py makemigrations cargo --noinput 2>/dev/null || true
python manage.py migrate --noinput

exec "$@"