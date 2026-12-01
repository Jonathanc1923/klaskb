from __future__ import annotations

import logging
import mimetypes
import re
import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path

from fastapi import HTTPException, UploadFile

from app.config import settings

logger = logging.getLogger(__name__)

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp"}
VIDEO_EXTS = {".mp4", ".mov", ".avi", ".mkv", ".webm", ".3gp"}
AUDIO_EXTS = {".mp3", ".ogg", ".opus", ".wav", ".m4a", ".aac"}


@dataclass
class SavedMedia:
    rel_path: str
    abs_path: Path
    original_filename: str
    mime_type: str
    media_kind: str
    file_size: int


def sanitize_filename(name: str) -> str:
    base = Path(name or "archivo").name
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", base).strip("._")
    return cleaned[:120] or "archivo"


def detect_media_kind(mime_type: str, filename: str = "") -> str:
    mime = (mime_type or "").lower()
    ext = Path(filename).suffix.lower()

    if mime.startswith("image/") or ext in IMAGE_EXTS:
        return "image"
    if mime.startswith("video/") or ext in VIDEO_EXTS:
        return "video"
    if mime.startswith("audio/") or ext in AUDIO_EXTS:
        return "audio"
    return "document"


def guess_mime(filename: str, fallback: str = "application/octet-stream") -> str:
    guessed, _ = mimetypes.guess_type(filename)
    return guessed or fallback


def resolve_session_media_path(session_id: str, rel_path: str) -> Path:
    """Resuelve una ruta relativa garantizando aislamiento estricto dentro de {DATA_DIR}/media/{session_id}/."""
    base_dir = settings.session_media_dir(session_id).resolve()
    candidate = (base_dir / rel_path).resolve()
    try:
        candidate.relative_to(base_dir)
    except ValueError as exc:
        raise HTTPException(status_code=403, detail="Acceso denegado a ruta fuera de la sesión") from exc
    return candidate


async def save_upload_file(session_id: str, category: str, upload: UploadFile) -> SavedMedia:
    """Guarda un archivo subido por el usuario dentro de {DATA_DIR}/media/{session_id}/{category}/."""
    original_name = sanitize_filename(upload.filename or "archivo")
    ext = Path(original_name).suffix.lower()
    unique_name = f"{uuid.uuid4().hex[:16]}_{original_name}"

    rel_path = f"{category}/{unique_name}"
    abs_path = resolve_session_media_path(session_id, rel_path)
    abs_path.parent.mkdir(parents=True, exist_ok=True)

    max_bytes = settings.max_upload_mb * 1024 * 1024
    total_size = 0

    try:
        with abs_path.open("wb") as out:
            while True:
                chunk = await upload.read(1024 * 256)
                if not chunk:
                    break
                total_size += len(chunk)
                if total_size > max_bytes:
                    raise HTTPException(
                        status_code=413,
                        detail=f"El archivo supera el límite máximo de {settings.max_upload_mb} MB",
                    )
                out.write(chunk)
    except Exception:
        abs_path.unlink(missing_ok=True)
        raise

    mime_type = upload.content_type or guess_mime(original_name)
    if mime_type == "application/octet-stream" and ext:
        mime_type = guess_mime(original_name, mime_type)
    media_kind = detect_media_kind(mime_type, original_name)

    return SavedMedia(
        rel_path=rel_path,
        abs_path=abs_path,
        original_filename=original_name,
        mime_type=mime_type,
        media_kind=media_kind,
        file_size=total_size,
    )


def save_raw_bytes(
    session_id: str,
    category: str,
    data: bytes,
    filename: str | None = None,
    mime_type: str | None = None,
) -> SavedMedia:
    """Guarda bytes descargados desde WhatsApp en la carpeta aislada de la sesión."""
    mime = mime_type or "application/octet-stream"
    ext = ""
    if filename:
        ext = Path(filename).suffix.lower()
    if not ext and mime:
        guessed_ext = mimetypes.guess_extension(mime.split(";")[0].strip())
        if guessed_ext:
            ext = ".jpg" if guessed_ext == ".jpe" else guessed_ext
    if not ext:
        ext = ".bin"

    base_name = sanitize_filename(filename or f"media{ext}")
    if not Path(base_name).suffix:
        base_name = f"{base_name}{ext}"

    unique_name = f"{uuid.uuid4().hex[:16]}_{base_name}"
    rel_path = f"{category}/{unique_name}"
    abs_path = resolve_session_media_path(session_id, rel_path)
    abs_path.parent.mkdir(parents=True, exist_ok=True)
    abs_path.write_bytes(data)

    media_kind = detect_media_kind(mime, base_name)
    return SavedMedia(
        rel_path=rel_path,
        abs_path=abs_path,
        original_filename=base_name,
        mime_type=mime,
        media_kind=media_kind,
        file_size=len(data),
    )


def delete_session_media_file(session_id: str, rel_path: str | None) -> None:
    if not rel_path:
        return
    try:
        path = resolve_session_media_path(session_id, rel_path)
        if path.exists() and path.is_file():
            path.unlink()
    except Exception:
        logger.warning("No se pudo eliminar archivo %s de sesión %s", rel_path, session_id)


def purge_session_storage(session_id: str) -> None:
    """Elimina completamente las carpetas de credenciales y media de una sesión."""
    for folder in (settings.sessions_dir / session_id, settings.media_dir / session_id):
        if folder.exists():
            shutil.rmtree(folder, ignore_errors=True)
