from django.db import models


class Ship(models.Model):
    ship_id      = models.CharField(max_length=50, unique=True)
    name         = models.CharField(max_length=100)
    type         = models.CharField(max_length=50)
    status       = models.CharField(max_length=20)
    last_seen    = models.DateTimeField(auto_now=True)
    origin       = models.CharField(max_length=50, null=True, blank=True)
    destination  = models.CharField(max_length=50, null=True, blank=True)
    order_id     = models.CharField(max_length=50, null=True, blank=True)
    company      = models.CharField(max_length=100, null=True, blank=True)

    def __str__(self):
        return f"{self.name} ({self.ship_id})"


class ShipPosition(models.Model):
    ship             = models.ForeignKey(Ship, on_delete=models.CASCADE, related_name='positions')
    timestamp        = models.DateTimeField()
    latitude         = models.FloatField()
    longitude        = models.FloatField()
    heading          = models.FloatField()
    speed_knots      = models.FloatField()
    origin_port      = models.CharField(max_length=50)
    destination_port = models.CharField(max_length=50)
    waypoints_left   = models.JSONField(default=list, blank=True, null=True)
    is_diversion     = models.BooleanField(default=False, blank=True)
    cargo_type       = models.CharField(max_length=50, null=True, blank=True)
    cargo_tons       = models.FloatField(null=True, blank=True)
    cargo_containers = models.IntegerField(null=True, blank=True)

    class Meta:
        ordering = ['-timestamp']
        unique_together = ('ship', 'timestamp')

    def __str__(self):
        return f"{self.ship.name} @ {self.latitude:.2f},{self.longitude:.2f}"