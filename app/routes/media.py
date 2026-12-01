from __future__ import annotations

from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse

from app.services.media_service import guess_mime, resolve_session_media_path

router = APIRouter(prefix="/api/media", tags=["media"])


@router.get("/{session_id}/{file_path:path}")
def serve_session_media(session_id: str, file_path: str):
    """Sirve archivos multimedia estrictamente dentro de {DATA_DIR}/media/{session_id}/."""
    abs_path = resolve_session_media_path(session_id, file_path)
    if not abs_path.exists() or not abs_path.is_file():
        raise HTTPException(status_code=404, detail="Archivo multimedia no encontrado")
    media_type = guess_mime(abs_path.name)
    return FileResponse(path=abs_path, media_type=media_type, filename=abs_path.name)
