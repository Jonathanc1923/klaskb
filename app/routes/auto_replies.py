from __future__ import annotations

import json
from typing import List

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from sqlalchemy import desc, select
from sqlalchemy.orm import Session, selectinload

from app.database import get_db
from app.models.auto_reply import AutoReplyAttachment, AutoReplyRule
from app.models.session import WhatsAppSession
from app.services.media_service import delete_session_media_file, save_upload_file

router = APIRouter(prefix="/api/sessions/{session_id}/auto-replies", tags=["auto_replies"])

VALID_MATCH_TYPES = {"contains", "exact", "starts_with"}


def _ensure_session(db: Session, session_id: str) -> None:
    if db.get(WhatsAppSession, session_id) is None:
        raise HTTPException(status_code=404, detail="Sesión no encontrada")


def _get_rule_or_404(db: Session, session_id: str, rule_id: int) -> AutoReplyRule:
    rule = db.execute(
        select(AutoReplyRule)
        .options(selectinload(AutoReplyRule.attachments))
        .where(AutoReplyRule.id == rule_id, AutoReplyRule.session_id == session_id)
    ).scalar_one_or_none()
    if rule is None:
        raise HTTPException(status_code=404, detail="Regla no encontrada en esta sesión")
    return rule


@router.get("")
def list_auto_replies(session_id: str, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    rules = (
        db.execute(
            select(AutoReplyRule)
            .options(selectinload(AutoReplyRule.attachments))
            .where(AutoReplyRule.session_id == session_id)
            .order_by(desc(AutoReplyRule.priority), AutoReplyRule.id.desc())
        )
        .scalars()
        .all()
    )
    return {"rules": [r.to_dict() for r in rules]}


@router.post("", status_code=201)
async def create_auto_reply(
    session_id: str,
    name: str = Form(...),
    keywords: str = Form(...),
    match_type: str = Form("contains"),
    response_text: str = Form(""),
    is_active: bool = Form(True),
    priority: int = Form(0),
    delay_min_sec: float = Form(3.0),
    delay_max_sec: float = Form(8.0),
    files: List[UploadFile] = File(default=[]),
    db: Session = Depends(get_db),
):
    _ensure_session(db, session_id)
    if match_type not in VALID_MATCH_TYPES:
        raise HTTPException(status_code=400, detail=f"match_type inválido. Usa: {sorted(VALID_MATCH_TYPES)}")

    valid_files = [f for f in files if f and f.filename]
    if not (response_text or "").strip() and not valid_files:
        raise HTTPException(status_code=400, detail="La regla debe tener texto de respuesta o al menos un archivo adjunto")

    clean_min = max(0.0, float(delay_min_sec))
    clean_max = max(clean_min, float(delay_max_sec))

    rule = AutoReplyRule(
        session_id=session_id,
        name=name.strip(),
        keywords=keywords.strip(),
        match_type=match_type,
        response_text=(response_text or "").strip(),
        is_active=is_active,
        priority=priority,
        delay_min_sec=clean_min,
        delay_max_sec=clean_max,
    )
    db.add(rule)
    db.flush()

    for idx, upload in enumerate(valid_files):
        saved = await save_upload_file(session_id, "auto_reply", upload)
        db.add(
            AutoReplyAttachment(
                session_id=session_id,
                rule_id=rule.id,
                media_rel_path=saved.rel_path,
                original_filename=saved.original_filename,
                media_mime=saved.mime_type,
                media_kind=saved.media_kind,
                file_size=saved.file_size,
                sort_order=idx,
            )
        )

    db.commit()
    db.expire_all()
    return _get_rule_or_404(db, session_id, rule.id).to_dict()


@router.put("/{rule_id}")
async def update_auto_reply(
    session_id: str,
    rule_id: int,
    name: str = Form(...),
    keywords: str = Form(...),
    match_type: str = Form("contains"),
    response_text: str = Form(""),
    is_active: bool = Form(True),
    priority: int = Form(0),
    delay_min_sec: float = Form(3.0),
    delay_max_sec: float = Form(8.0),
    remove_attachment_ids: str = Form("[]"),
    replace_all_attachments: bool = Form(False),
    files: List[UploadFile] = File(default=[]),
    db: Session = Depends(get_db),
):
    """Edición completa: texto, palabras clave, estado, delays, eliminar/reemplazar/agregar archivos."""
    _ensure_session(db, session_id)
    rule = _get_rule_or_404(db, session_id, rule_id)

    if match_type not in VALID_MATCH_TYPES:
        raise HTTPException(status_code=400, detail=f"match_type inválido. Usa: {sorted(VALID_MATCH_TYPES)}")

    try:
        ids_to_remove = {int(x) for x in json.loads(remove_attachment_ids or "[]")}
    except Exception:
        ids_to_remove = set()

    # Eliminar adjuntos solicitados (o todos si replace_all_attachments=True)
    for att in list(rule.attachments):
        if replace_all_attachments or att.id in ids_to_remove:
            delete_session_media_file(session_id, att.media_rel_path)
            rule.attachments.remove(att)
            db.delete(att)
    db.flush()

    valid_files = [f for f in files if f and f.filename]
    current_max_order = max((a.sort_order for a in rule.attachments), default=-1)
    for offset, upload in enumerate(valid_files, start=1):
        saved = await save_upload_file(session_id, "auto_reply", upload)
        db.add(
            AutoReplyAttachment(
                session_id=session_id,
                rule_id=rule.id,
                media_rel_path=saved.rel_path,
                original_filename=saved.original_filename,
                media_mime=saved.mime_type,
                media_kind=saved.media_kind,
                file_size=saved.file_size,
                sort_order=current_max_order + offset,
            )
        )

    clean_min = max(0.0, float(delay_min_sec))
    clean_max = max(clean_min, float(delay_max_sec))

    rule.name = name.strip()
    rule.keywords = keywords.strip()
    rule.match_type = match_type
    rule.response_text = (response_text or "").strip()
    rule.is_active = is_active
    rule.priority = priority
    rule.delay_min_sec = clean_min
    rule.delay_max_sec = clean_max

    db.commit()
    db.expire_all()
    return _get_rule_or_404(db, session_id, rule.id).to_dict()


@router.patch("/{rule_id}/toggle")
def toggle_auto_reply(session_id: str, rule_id: int, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    rule = _get_rule_or_404(db, session_id, rule_id)
    rule.is_active = not rule.is_active
    db.commit()
    db.expire_all()
    return _get_rule_or_404(db, session_id, rule.id).to_dict()


@router.delete("/{rule_id}/attachments/{attachment_id}")
def delete_auto_reply_attachment(
    session_id: str,
    rule_id: int,
    attachment_id: int,
    db: Session = Depends(get_db),
):
    _ensure_session(db, session_id)
    att = db.execute(
        select(AutoReplyAttachment).where(
            AutoReplyAttachment.id == attachment_id,
            AutoReplyAttachment.rule_id == rule_id,
            AutoReplyAttachment.session_id == session_id,
        )
    ).scalar_one_or_none()
    if att is None:
        raise HTTPException(status_code=404, detail="Adjunto no encontrado")
    delete_session_media_file(session_id, att.media_rel_path)
    db.delete(att)
    db.commit()
    return {"deleted": True, "attachment_id": attachment_id}


@router.delete("/{rule_id}")
def delete_auto_reply(session_id: str, rule_id: int, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    rule = _get_rule_or_404(db, session_id, rule_id)
    for att in rule.attachments:
        delete_session_media_file(session_id, att.media_rel_path)
    db.delete(rule)
    db.commit()
    return {"deleted": True, "id": rule_id}
