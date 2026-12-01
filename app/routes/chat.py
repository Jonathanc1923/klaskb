from __future__ import annotations

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from sqlalchemy import desc, or_, select
from sqlalchemy.orm import Session

from app.database import get_db
from app.models.contact import Contact
from app.models.message import Message
from app.models.session import WhatsAppSession
from app.services.media_service import save_upload_file
from app.services.ws_manager import ws_manager
from app.whatsapp_manager.manager import whatsapp_manager
from app.whatsapp_manager.utils import clean_phone

router = APIRouter(prefix="/api/sessions/{session_id}/chats", tags=["chat"])


def _ensure_session(db: Session, session_id: str) -> WhatsAppSession:
    rec = db.get(WhatsAppSession, session_id)
    if rec is None:
        raise HTTPException(status_code=404, detail="Sesión no encontrada")
    return rec


@router.get("")
def list_chats(
    session_id: str,
    search: str | None = Query(None),
    db: Session = Depends(get_db),
):
    _ensure_session(db, session_id)
    stmt = select(Contact).where(Contact.session_id == session_id)
    if search and search.strip():
        like_term = f"%{search.strip()}%"
        stmt = stmt.where(or_(Contact.phone.ilike(like_term), Contact.profile_name.ilike(like_term)))
    stmt = stmt.order_by(desc(Contact.last_interaction_at))
    contacts = db.execute(stmt).scalars().all()
    return {"chats": [c.to_dict() for c in contacts]}


@router.get("/{contact_id}/messages")
async def get_chat_messages(
    session_id: str,
    contact_id: int,
    limit: int = Query(150, ge=1, le=500),
    db: Session = Depends(get_db),
):
    _ensure_session(db, session_id)
    contact = db.execute(
        select(Contact).where(Contact.id == contact_id, Contact.session_id == session_id)
    ).scalar_one_or_none()
    if contact is None:
        raise HTTPException(status_code=404, detail="Contacto no encontrado en esta sesión")

    if contact.unread_count > 0:
        contact.unread_count = 0
        db.commit()
        await ws_manager.broadcast_session(session_id, "contact_updated", contact.to_dict())

    msgs = (
        db.execute(
            select(Message)
            .where(Message.session_id == session_id, Message.contact_id == contact_id)
            .order_by(desc(Message.timestamp), desc(Message.id))
            .limit(limit)
        )
        .scalars()
        .all()
    )
    msgs.reverse()

    return {
        "contact": contact.to_dict(),
        "messages": [m.to_dict() for m in msgs],
    }


@router.post("/{contact_id}/read")
async def mark_chat_read(session_id: str, contact_id: int, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    contact = db.execute(
        select(Contact).where(Contact.id == contact_id, Contact.session_id == session_id)
    ).scalar_one_or_none()
    if contact is None:
        raise HTTPException(status_code=404, detail="Contacto no encontrado")
    contact.unread_count = 0
    db.commit()
    payload = contact.to_dict()
    await ws_manager.broadcast_session(session_id, "contact_updated", payload)
    return payload


@router.post("/{contact_id}/send")
async def send_chat_message(
    session_id: str,
    contact_id: int,
    text: str = Form(""),
    file: UploadFile | None = File(None),
    db: Session = Depends(get_db),
):
    _ensure_session(db, session_id)
    contact = db.execute(
        select(Contact).where(Contact.id == contact_id, Contact.session_id == session_id)
    ).scalar_one_or_none()
    if contact is None:
        raise HTTPException(status_code=404, detail="Contacto no encontrado en esta sesión")

    clean_text = (text or "").strip()
    if not clean_text and (file is None or not file.filename):
        raise HTTPException(status_code=400, detail="Debes enviar un texto o un archivo adjunto")

    try:
        if file is not None and file.filename:
            saved = await save_upload_file(session_id, "outbound", file)
            return await whatsapp_manager.send_and_record_media(
                session_id=session_id,
                phone=contact.phone,
                jid=contact.jid,
                file_path=saved.abs_path,
                rel_path=saved.rel_path,
                original_filename=saved.original_filename,
                mime_type=saved.mime_type,
                media_kind=saved.media_kind,
                caption=clean_text,
            )
        return await whatsapp_manager.send_and_record_text(
            session_id=session_id,
            phone=contact.phone,
            jid=contact.jid,
            text=clean_text,
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Error enviando mensaje: {exc}") from exc


@router.post("/send-new")
async def send_new_chat_message(
    session_id: str,
    phone: str = Form(...),
    text: str = Form(""),
    file: UploadFile | None = File(None),
    db: Session = Depends(get_db),
):
    """Permite iniciar una conversación manual hacia cualquier número desde el panel web."""
    _ensure_session(db, session_id)
    normalized_phone = clean_phone(phone)
    if len(normalized_phone) < 7:
        raise HTTPException(status_code=400, detail="Número de teléfono inválido (incluye código de país, ej. 573001234567)")

    clean_text = (text or "").strip()
    if not clean_text and (file is None or not file.filename):
        raise HTTPException(status_code=400, detail="Debes enviar un texto o un archivo adjunto")

    try:
        if file is not None and file.filename:
            saved = await save_upload_file(session_id, "outbound", file)
            return await whatsapp_manager.send_and_record_media(
                session_id=session_id,
                phone=normalized_phone,
                file_path=saved.abs_path,
                rel_path=saved.rel_path,
                original_filename=saved.original_filename,
                mime_type=saved.mime_type,
                media_kind=saved.media_kind,
                caption=clean_text,
            )
        return await whatsapp_manager.send_and_record_text(
            session_id=session_id,
            phone=normalized_phone,
            text=clean_text,
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Error enviando mensaje: {exc}") from exc
