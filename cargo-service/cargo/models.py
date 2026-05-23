from django.db import models


class CargoOrder(models.Model):
    STATUS_CHOICES = [
        ('pending', 'In attesa'),
        ('assigned', 'Assegnato'),
        ('in_transit', 'In transito'),
        ('delivered', 'Consegnato'),
    ]

    order_id           = models.CharField(max_length=50, unique=True)
    timestamp          = models.DateTimeField()
    company            = models.CharField(max_length=100)
    origin             = models.CharField(max_length=50)
    destination        = models.CharField(max_length=50)
    category           = models.CharField(max_length=50)
    containers         = models.IntegerField()
    weight_tons        = models.FloatField()
    urgency            = models.CharField(max_length=20)
    deadline           = models.DateTimeField()
    special_handling   = models.CharField(max_length=50, null=True, blank=True)
    status             = models.CharField(max_length=20, choices=STATUS_CHOICES, default='pending')
    created_at         = models.DateTimeField(auto_now_add=True)
    updated_at         = models.DateTimeField(auto_now=True)

    def __str__(self):
        return f"{self.order_id} | {self.origin} → {self.destination} | {self.status}"


class CargoAssignment(models.Model):
    assignment_id  = models.CharField(max_length=50, unique=True)
    order          = models.ForeignKey(CargoOrder, on_delete=models.CASCADE, related_name='assignments')
    ship_id        = models.CharField(max_length=50)
    ship_name      = models.CharField(max_length=100)
    pickup         = models.CharField(max_length=50)
    delivery       = models.CharField(max_length=50)
    cargo          = models.JSONField()
    urgency        = models.CharField(max_length=20)
    is_diversion   = models.BooleanField(default=False)
    reason         = models.TextField(null=True, blank=True)
    created_at     = models.DateTimeField(auto_now_add=True)

    def __str__(self):
        return f"{self.assignment_id} → {self.ship_name}"