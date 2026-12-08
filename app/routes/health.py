from __future__ import annotations

import asyncio

from fastapi import APIRouter, Response

from app.config import settings
from app.database import check_db_health
from app.services.storage_service import cleanup_disk_space, get_detailed_storage_stats, get_disk_usage
from app.whatsapp_manager.worker import NEONIZE_AVAILABLE

router = APIRouter(tags=["health"])


@router.get("/health")
def health_check(response: Response):
    db_ok = check_db_health()
    disk_ok = settings.data_dir.exists() and settings.data_dir.is_dir()
    storage = get_disk_usage()
    healthy = db_ok and disk_ok
    if not healthy:
        response.status_code = 503
    return {
        "status": "ok" if healthy else "degraded",
        "database": "ok" if db_ok else "error",
        "data_dir": str(settings.data_dir),
        "disk_ready": disk_ok,
        "storage": storage,
        "neonize_available": NEONIZE_AVAILABLE,
        "timezone": settings.timezone_name,
    }


@router.get("/api/system/storage")
def system_storage():
    return get_detailed_storage_stats()


@router.post("/api/system/cleanup")
async def system_cleanup(aggressive: bool = False):
    """Libera espacio eliminando media entrante antigua y compactando SQLite WAL."""
    return await asyncio.to_thread(
        cleanup_disk_space,
        target_free_mb=300,
        max_used_percent=70.0,
        aggressive=aggressive,
    )
