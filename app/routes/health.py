from __future__ import annotations

from fastapi import APIRouter, Response

from app.config import settings
from app.database import check_db_health
from app.whatsapp_manager.worker import NEONIZE_AVAILABLE

router = APIRouter(tags=["health"])


@router.get("/health")
def health_check(response: Response):
    db_ok = check_db_health()
    disk_ok = settings.data_dir.exists() and settings.data_dir.is_dir()
    healthy = db_ok and disk_ok
    if not healthy:
        response.status_code = 503
    return {
        "status": "ok" if healthy else "degraded",
        "database": "ok" if db_ok else "error",
        "data_dir": str(settings.data_dir),
        "disk_ready": disk_ok,
        "neonize_available": NEONIZE_AVAILABLE,
        "timezone": settings.timezone_name,
    }
