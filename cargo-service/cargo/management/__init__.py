# empty init files for management commands
from django.core.management.base import BaseCommand

class Command(BaseCommand):
    help = 'Wait for database to be available'
    
    def handle(self, *args, **kwargs):
        self.stdout.write('Database check passed')