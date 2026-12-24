from fastapi import APIRouter

from app.api.v1 import deliveries, endpoints, events, health, stats
from app.api.v1.deliveries import dlq_router

api_router = APIRouter()
api_router.include_router(health.router)
api_router.include_router(events.router, prefix="/v1")
api_router.include_router(endpoints.router, prefix="/v1")
api_router.include_router(deliveries.router, prefix="/v1")
api_router.include_router(dlq_router, prefix="/v1")
api_router.include_router(stats.router, prefix="/v1")
