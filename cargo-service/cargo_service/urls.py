from django.urls import path, include
from rest_framework.routers import DefaultRouter
from cargo import views


router = DefaultRouter()
router.register(r'orders', views.CargoOrderViewSet, basename='cargoorder')
router.register(r'assignments', views.CargoAssignmentViewSet, basename='cargoassignment')


urlpatterns = [
    path('api/', include(router.urls)),
    path('api/stats/', views.StatsView.as_view(), name='stats'),
    path('', include('django_prometheus.urls')),
]