from django.contrib import admin
from django.urls import path, include
from rest_framework.routers import DefaultRouter
from tracking.views import ShipViewSet, ShipPositionViewSet

router = DefaultRouter()
router.register(r'ships', ShipViewSet)
router.register(r'positions', ShipPositionViewSet, basename='position')

urlpatterns = [
    path('admin/', admin.site.urls),
    path('api/', include(router.urls)),
    path('', include('django_prometheus.urls')),
]