from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import PlainTextResponse
from sqlalchemy.orm import Session

from app.database import get_db
from app.models.session import WhatsAppSession
from app.services.contact_service import contacts_to_csv, get_daily_summary, query_contacts_by_dates

router = APIRouter(prefix="/api/sessions/{session_id}/contacts", tags=["contacts"])


def _ensure_session(db: Session, session_id: str) -> None:
    if db.get(WhatsAppSession, session_id) is None:
        raise HTTPException(status_code=404, detail="Sesión no encontrada")


@router.get("/days")
def list_contact_days(
    session_id: str,
    basis: str = Query("first_contact", pattern="^(first_contact|any_activity)$"),
    db: Session = Depends(get_db),
):
    _ensure_session(db, session_id)
    return {"days": get_daily_summary(db, session_id, basis=basis)}


@router.get("")
def list_contacts(
    session_id: str,
    date: str | None = Query(None, description="Día único YYYY-MM-DD"),
    dates: str | None = Query(None, description="Múltiples días separados por coma"),
    date_start: str | None = Query(None),
    date_end: str | None = Query(None),
    basis: str = Query("first_contact", pattern="^(first_contact|any_activity)$"),
    search: str | None = Query(None),
    db: Session = Depends(get_db),
):
    _ensure_session(db, session_id)
    parsed_dates: list[str] = []
    if date:
        parsed_dates.append(date.strip())
    if dates:
        parsed_dates.extend([d.strip() for d in dates.split(",") if d.strip()])

    contacts = query_contacts_by_dates(
        db,
        session_id=session_id,
        dates=parsed_dates or None,
        date_start=date_start,
        date_end=date_end,
        basis=basis,
        search=search,
    )
    return {
        "total": len(contacts),
        "contacts": [c.to_dict() for c in contacts],
    }


@router.get("/export")
def export_contacts_csv(
    session_id: str,
    date: str | None = Query(None),
    dates: str | None = Query(None),
    date_start: str | None = Query(None),
    date_end: str | None = Query(None),
    basis: str = Query("first_contact", pattern="^(first_contact|any_activity)$"),
    db: Session = Depends(get_db),
):
    _ensure_session(db, session_id)
    parsed_dates: list[str] = []
    if date:
        parsed_dates.append(date.strip())
    if dates:
        parsed_dates.extend([d.strip() for d in dates.split(",") if d.strip()])

    contacts = query_contacts_by_dates(
        db,
        session_id=session_id,
        dates=parsed_dates or None,
        date_start=date_start,
        date_end=date_end,
        basis=basis,
    )
    csv_body = contacts_to_csv(contacts)
    return PlainTextResponse(
        content=csv_body,
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="clientes_{session_id}.csv"'},
    )
