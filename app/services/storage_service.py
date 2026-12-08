from __future__ import annotations

import logging
import os
import shutil
import time
from pathlib import Path

from sqlalchemy import text

from app.config import settings

logger = logging.getLogger(__name__)


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for root, _dirs, files in os.walk(path):
        for fname in files:
            try:
                total += (Path(root) / fname).stat().st_size
            except OSError:
                pass
    return total


def _inbound_files_oldest_first() -> list[tuple[float, int, Path]]:
    items: list[tuple[float, int, Path]] = []
    if not settings.media_dir.exists():
        return items
    for session_dir in settings.media_dir.iterdir():
        inbound_dir = session_dir / "inbound"
        if not inbound_dir.is_dir():
            continue
        for p in inbound_dir.rglob("*"):
            if p.is_file():
                try:
                    st = p.stat()
                    items.append((st.st_mtime, st.st_size, p))
                except OSError:
                    pass
    items.sort(key=lambda x: x[0])
    return items


def _outbound_chat_files_oldest_first() -> list[tuple[float, int, Path]]:
    items: list[tuple[float, int, Path]] = []
    if not settings.media_dir.exists():
        return items
    for session_dir in settings.media_dir.iterdir():
        outbound_dir = session_dir / "outbound"
        if not outbound_dir.is_dir():
            continue
        for p in outbound_dir.rglob("*"):
            if p.is_file():
                try:
                    st = p.stat()
                    items.append((st.st_mtime, st.st_size, p))
                except OSError:
                    pass
    items.sort(key=lambda x: x[0])
    return items


def get_disk_usage() -> dict:
    settings.ensure_directories()
    usage = shutil.disk_usage(settings.data_dir)
    total = max(usage.total, 1)
    used = usage.used
    free = usage.free
    used_pct = round((used / total) * 100.0, 1)

    return {
        "data_dir": str(settings.data_dir),
        "total_bytes": total,
        "used_bytes": used,
        "free_bytes": free,
        "total_mb": round(total / (1024 * 1024), 1),
        "used_mb": round(used / (1024 * 1024), 1),
        "free_mb": round(free / (1024 * 1024), 1),
        "used_percent": used_pct,
        "is_warning": used_pct >= 75.0 or (free < 250 * 1024 * 1024),
        "is_critical": used_pct >= 88.0 or (free < 120 * 1024 * 1024),
    }


def get_detailed_storage_stats() -> dict:
    base = get_disk_usage()
    inbound_bytes = sum(sz for _, sz, _ in _inbound_files_oldest_first())
    outbound_bytes = sum(sz for _, sz, _ in _outbound_chat_files_oldest_first())
    sessions_bytes = _dir_size_bytes(settings.sessions_dir)
    app_db_bytes = 0
    for suffix in ("", "-wal", "-shm"):
        p = Path(f"{settings.db_path}{suffix}")
        if p.exists():
            try:
                app_db_bytes += p.stat().st_size
            except OSError:
                pass

    return {
        **base,
        "inbound_media_mb": round(inbound_bytes / (1024 * 1024), 1),
        "outbound_media_mb": round(outbound_bytes / (1024 * 1024), 1),
        "sessions_mb": round(sessions_bytes / (1024 * 1024), 1),
        "app_db_mb": round(app_db_bytes / (1024 * 1024), 1),
    }


def has_enough_disk_space(min_free_mb: int = 120) -> bool:
    try:
        usage = shutil.disk_usage(settings.data_dir)
        return usage.free >= min_free_mb * 1024 * 1024
    except OSError:
        return True


def checkpoint_db_wal() -> None:
    """Compacta el archivo app.db-wal para liberar espacio en disco de forma segura."""
    try:
        from app.database import engine

        with engine.connect() as conn:
            conn.execute(text("PRAGMA wal_checkpoint(TRUNCATE);"))
    except Exception as exc:
        logger.debug("No se pudo ejecutar wal_checkpoint(TRUNCATE): %s", exc)


def cleanup_disk_space(
    *,
    target_free_mb: int = 250,
    max_used_percent: float = 75.0,
    max_inbound_age_days: int | None = None,
    aggressive: bool = False,
) -> dict:
    """
    Libera espacio en {DATA_DIR} eliminando primero archivos multimedia recibidos antiguos
    (media/{session_id}/inbound/) sin tocar reglas de auto-respuesta, remarketing ni sesiones.
    """
    settings.ensure_directories()
    deleted_files = 0
    freed_bytes = 0

    now_ts = time.time()
    cutoff_ts = (now_ts - max_inbound_age_days * 86400) if max_inbound_age_days else None

    def _needs_more_space() -> bool:
        if aggressive:
            return True
        u = shutil.disk_usage(settings.data_dir)
        pct = (u.used / max(u.total, 1)) * 100.0
        return u.free < target_free_mb * 1024 * 1024 or pct > max_used_percent

    # 1. Purgar media inbound (fotos/videos/audios enviados por clientes) del más antiguo al más nuevo
    for mtime, size, fpath in _inbound_files_oldest_first():
        should_remove = aggressive or _needs_more_space() or (cutoff_ts is not None and mtime < cutoff_ts)
        if not should_remove:
            break
        try:
            fpath.unlink(missing_ok=True)
            deleted_files += 1
            freed_bytes += size
        except OSError:
            pass

    # 2. Si el disco sigue en estado crítico (< 100 MB libres), purgar media outbound antigua de chats
    if not has_enough_disk_space(min_free_mb=100):
        for _mtime, size, fpath in _outbound_chat_files_oldest_first():
            if has_enough_disk_space(min_free_mb=150):
                break
            try:
                fpath.unlink(missing_ok=True)
                deleted_files += 1
                freed_bytes += size
            except OSError:
                pass

    # 3. Compactar WAL de SQLite
    checkpoint_db_wal()

    if deleted_files > 0:
        logger.warning(
            "[Storage] Limpieza automática liberó %.1f MB (%d archivo(s) eliminados)",
            freed_bytes / (1024 * 1024),
            deleted_files,
        )

    return {
        "deleted_files": deleted_files,
        "freed_mb": round(freed_bytes / (1024 * 1024), 1),
        "storage": get_detailed_storage_stats(),
    }


def emergency_startup_cleanup() -> None:
    """
    Se ejecuta al arrancar el contenedor ANTES de inicializar SQLite para desbloquear
    inmediatamente el disco si quedó lleno (database or disk is full).
    """
    settings.ensure_directories()
    stats = get_disk_usage()
    if stats["is_critical"] or stats["used_percent"] >= 82.0:
        logger.warning(
            "[Storage] Disco casi lleno al iniciar (%.1f%% usado, %.1f MB libres). Ejecutando limpieza de emergencia...",
            stats["used_percent"],
            stats["free_mb"],
        )
        cleanup_disk_space(target_free_mb=300, max_used_percent=70.0)
