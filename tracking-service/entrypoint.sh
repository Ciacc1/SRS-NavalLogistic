#!/bin/bash
set -e

echo "⏳ Aspetto che il DB sia pronto..."
python manage.py wait_for_db 2>/dev/null || sleep 5

echo "🔄 Genero le migrazioni..."
python manage.py makemigrations tracking    # ← aggiungi questa riga

echo "🔄 Eseguo le migrazioni..."
python manage.py migrate

echo "✅ Avvio: $@"
exec "$@"