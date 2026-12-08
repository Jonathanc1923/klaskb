from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel, Field
from sqlalchemy import desc, select
from sqlalchemy.orm import Session

from app.database import get_db
from app.models.session import WhatsAppSession
from app.services.ws_manager import ws_manager
from app.whatsapp_manager.manager import whatsapp_manager

router = APIRouter(prefix="/api/sessions", tags=["sessions"])


class SessionCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    auto_connect: bool = True


class SessionUpdateRequest(BaseModel):
    name: str | None = Field(None, min_length=1, max_length=120)
    auto_reply_enabled: bool | None = None


def _get_session_or_404(db: Session, session_id: str) -> WhatsAppSession:
    rec = db.get(WhatsAppSession, session_id)
    if rec is None:
        raise HTTPException(status_code=404, detail="Sesión no encontrada")
    return rec


@router.get("")
def list_sessions(db: Session = Depends(get_db)):
    records = db.execute(select(WhatsAppSession).order_by(desc(WhatsAppSession.created_at))).scalars().all()
    return [{**r.to_dict(qr_data_uri=whatsapp_manager.get_qr(r.id)), **whatsapp_manager.get_qr_info(r.id)} for r in records]


@router.post("", status_code=201)
async def create_session(body: SessionCreateRequest):
    try:
        return await whatsapp_manager.create_session(name=body.name, auto_connect=body.auto_connect)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"No se pudo crear la sesión: {exc}") from exc


@router.get("/{session_id}")
def get_session(session_id: str, db: Session = Depends(get_db)):
    rec = _get_session_or_404(db, session_id)
    return rec.to_dict(qr_data_uri=whatsapp_manager.get_qr(rec.id))


@router.patch("/{session_id}")
async def update_session(session_id: str, body: SessionUpdateRequest, db: Session = Depends(get_db)):
    rec = _get_session_or_404(db, session_id)
    if body.name is not None:
        rec.name = body.name.strip()
    if body.auto_reply_enabled is not None:
        rec.auto_reply_enabled = body.auto_reply_enabled
    db.commit()
    db.refresh(rec)
    payload = rec.to_dict(qr_data_uri=whatsapp_manager.get_qr(rec.id))
    await ws_manager.broadcast_session_and_global(session_id, "session_status", payload)
    return payload


@router.post("/{session_id}/connect")
async def connect_session(session_id: str, db: Session = Depends(get_db)):
    _get_session_or_404(db, session_id)
    await whatsapp_manager.start_session(session_id)
    rec = _get_session_or_404(db, session_id)
    return rec.to_dict(qr_data_uri=whatsapp_manager.get_qr(rec.id))


@router.post("/{session_id}/pause")
async def pause_session(session_id: str, db: Session = Depends(get_db)):
    _get_session_or_404(db, session_id)
    return await whatsapp_manager.pause_session(session_id)


@router.post("/{session_id}/resume")
async def resume_session(session_id: str, db: Session = Depends(get_db)):
    _get_session_or_404(db, session_id)
    return await whatsapp_manager.resume_session(session_id)


@router.post("/{session_id}/logout")
async def logout_session(session_id: str, db: Session = Depends(get_db)):
    _get_session_or_404(db, session_id)
    return await whatsapp_manager.logout_session(session_id)


@router.get("/{session_id}/qr")
def get_session_qr(session_id: str, response: Response, db: Session = Depends(get_db)):
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    rec = _get_session_or_404(db, session_id)
    qr_info = whatsapp_manager.get_qr_info(rec.id)
    return {
        "session_id": rec.id,
        "status": rec.status,
        "phone_number": rec.phone_number,
        "last_error": rec.last_error,
        **qr_info,
    }


@router.post("/{session_id}/qr/refresh")
async def refresh_session_qr(session_id: str, db: Session = Depends(get_db)):
    _get_session_or_404(db, session_id)
    return await whatsapp_manager.refresh_qr(session_id)


@router.post("/{session_id}/force-new-qr")
async def force_new_qr(session_id: str, db: Session = Depends(get_db)):
    """Limpia credenciales locales (conserva chats y reglas) y genera un QR nuevo inmediatamente."""
    _get_session_or_404(db, session_id)
    return await whatsapp_manager.force_new_qr(session_id)


@router.post("/{session_id}/verify")
async def verify_session(session_id: str, db: Session = Depends(get_db)):
    """Verifica contra WhatsApp si la sesión sigue realmente conectada; si no, inicia reconexión/QR."""
    _get_session_or_404(db, session_id)
    return await whatsapp_manager.verify_session_now(session_id)


@router.delete("/{session_id}")
async def delete_session(session_id: str):
    try:
        await whatsapp_manager.delete_session(session_id)
        return {"deleted": True, "id": session_id}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"No se pudo eliminar la sesión: {exc}") from exc
