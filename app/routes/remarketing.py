from __future__ import annotations

import json

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from pydantic import BaseModel, Field
from sqlalchemy import desc, select
from sqlalchemy.orm import Session

from app.database import get_db
from app.models.remarketing import RemarketingCampaign, RemarketingLog
from app.models.session import WhatsAppSession
from app.services.contact_service import query_contacts_by_dates
from app.services.media_service import delete_session_media_file, save_upload_file
from app.services.remarketing_service import remarketing_manager

router = APIRouter(prefix="/api/sessions/{session_id}/remarketing", tags=["remarketing"])


class RemarketingPreviewRequest(BaseModel):
    date_filter_mode: str = Field("single_day", pattern="^(single_day|multiple_days|date_range)$")
    date_basis: str = Field("first_contact", pattern="^(first_contact|any_activity)$")
    target_dates: list[str] = Field(default_factory=list)
    date_range_start: str | None = None
    date_range_end: str | None = None


def _ensure_session(db: Session, session_id: str) -> None:
    if db.get(WhatsAppSession, session_id) is None:
        raise HTTPException(status_code=404, detail="Sesión no encontrada")


@router.post("/preview")
def preview_recipients(session_id: str, body: RemarketingPreviewRequest, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    dates_arg = body.target_dates if body.date_filter_mode in ("single_day", "multiple_days") else None
    start_arg = body.date_range_start if body.date_filter_mode == "date_range" else None
    end_arg = body.date_range_end if body.date_filter_mode == "date_range" else None

    if body.date_filter_mode in ("single_day", "multiple_days") and not dates_arg:
        return {"total": 0, "sample": []}
    if body.date_filter_mode == "date_range" and not (start_arg or end_arg):
        return {"total": 0, "sample": []}

    contacts = query_contacts_by_dates(
        db,
        session_id=session_id,
        dates=dates_arg,
        date_start=start_arg,
        date_end=end_arg,
        basis=body.date_basis,
    )
    return {
        "total": len(contacts),
        "sample": [c.to_dict() for c in contacts[:15]],
    }


@router.get("")
def list_campaigns(session_id: str, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    campaigns = (
        db.execute(
            select(RemarketingCampaign)
            .where(RemarketingCampaign.session_id == session_id)
            .order_by(desc(RemarketingCampaign.created_at), desc(RemarketingCampaign.id))
        )
        .scalars()
        .all()
    )
    return {"campaigns": [c.to_dict() for c in campaigns]}


@router.post("", status_code=201)
async def create_campaign(
    session_id: str,
    name: str = Form(...),
    date_filter_mode: str = Form("single_day"),
    date_basis: str = Form("first_contact"),
    target_dates: str = Form("[]"),
    date_range_start: str | None = Form(None),
    date_range_end: str | None = Form(None),
    message_text: str = Form(""),
    delay_min_sec: float = Form(15.0),
    delay_max_sec: float = Form(45.0),
    auto_start: bool = Form(True),
    file: UploadFile | None = File(None),
    db: Session = Depends(get_db),
):
    _ensure_session(db, session_id)
    if date_filter_mode not in ("single_day", "multiple_days", "date_range"):
        raise HTTPException(status_code=400, detail="date_filter_mode inválido")
    if date_basis not in ("first_contact", "any_activity"):
        raise HTTPException(status_code=400, detail="date_basis inválido")

    try:
        parsed_dates = json.loads(target_dates or "[]")
        if not isinstance(parsed_dates, list):
            parsed_dates = []
    except Exception:
        parsed_dates = [d.strip() for d in target_dates.split(",") if d.strip()]

    has_file = file is not None and bool(file.filename)
    if not (message_text or "").strip() and not has_file:
        raise HTTPException(status_code=400, detail="Debes ingresar un texto o adjuntar un archivo multimedia")

    saved = None
    if has_file and file is not None:
        saved = await save_upload_file(session_id, "remarketing", file)

    try:
        campaign = remarketing_manager.create_campaign(
            session_id=session_id,
            name=name,
            date_filter_mode=date_filter_mode,
            date_basis=date_basis,
            target_dates=[str(d).strip() for d in parsed_dates if str(d).strip()],
            date_range_start=date_range_start or None,
            date_range_end=date_range_end or None,
            message_text=message_text,
            delay_min_sec=delay_min_sec,
            delay_max_sec=delay_max_sec,
            media_rel_path=saved.rel_path if saved else None,
            media_filename=saved.original_filename if saved else None,
            media_mime=saved.mime_type if saved else None,
            media_kind=saved.media_kind if saved else None,
        )
    except ValueError as exc:
        if saved:
            delete_session_media_file(session_id, saved.rel_path)
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if auto_start:
        try:
            campaign = await remarketing_manager.start_or_resume_campaign(session_id, campaign["id"])
        except RuntimeError:
            # Si la sesión no está conectada aún, queda guardada como 'pending' lista para iniciarse
            pass

    return campaign


@router.post("/{campaign_id}/start")
@router.post("/{campaign_id}/resume")
async def start_or_resume_campaign(session_id: str, campaign_id: int, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    try:
        return await remarketing_manager.start_or_resume_campaign(session_id, campaign_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/{campaign_id}/pause")
async def pause_campaign(session_id: str, campaign_id: int, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    try:
        return await remarketing_manager.pause_campaign(session_id, campaign_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post("/{campaign_id}/cancel")
async def cancel_campaign(session_id: str, campaign_id: int, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    try:
        return await remarketing_manager.cancel_campaign(session_id, campaign_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/{campaign_id}/logs")
def get_campaign_logs(session_id: str, campaign_id: int, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    camp = db.execute(
        select(RemarketingCampaign).where(
            RemarketingCampaign.id == campaign_id,
            RemarketingCampaign.session_id == session_id,
        )
    ).scalar_one_or_none()
    if camp is None:
        raise HTTPException(status_code=404, detail="Campaña no encontrada")

    logs = (
        db.execute(
            select(RemarketingLog)
            .where(RemarketingLog.campaign_id == campaign_id, RemarketingLog.session_id == session_id)
            .order_by(RemarketingLog.id.asc())
        )
        .scalars()
        .all()
    )
    return {
        "campaign": camp.to_dict(),
        "logs": [lg.to_dict() for lg in logs],
    }


@router.delete("/{campaign_id}")
async def delete_campaign(session_id: str, campaign_id: int, db: Session = Depends(get_db)):
    _ensure_session(db, session_id)
    camp = db.execute(
        select(RemarketingCampaign).where(
            RemarketingCampaign.id == campaign_id,
            RemarketingCampaign.session_id == session_id,
        )
    ).scalar_one_or_none()
    if camp is None:
        raise HTTPException(status_code=404, detail="Campaña no encontrada")

    if camp.status == "running":
        await remarketing_manager.cancel_campaign(session_id, campaign_id)

    if camp.media_rel_path:
        delete_session_media_file(session_id, camp.media_rel_path)

    db.delete(camp)
    db.commit()
    return {"deleted": True, "id": campaign_id}
