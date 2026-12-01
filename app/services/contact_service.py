from __future__ import annotations

import csv
import io
from datetime import datetime, timezone

from sqlalchemy import desc, func, or_, select
from sqlalchemy.orm import Session

from app.config import settings
from app.models.contact import Contact, ContactDailyActivity


def upsert_contact_interaction(
    db: Session,
    *,
    session_id: str,
    phone: str,
    jid: str,
    profile_name: str | None = None,
    preview: str | None = None,
    is_inbound: bool = True,
    occurred_at: datetime | None = None,
) -> Contact:
    """Registra automáticamente un cliente y su actividad diaria (YYYY-MM-DD) aislado por session_id."""
    now = occurred_at or datetime.now(timezone.utc)
    day_str = settings.to_local_date_str(now)

    contact = db.execute(
        select(Contact).where(Contact.session_id == session_id, Contact.phone == phone)
    ).scalar_one_or_none()

    if contact is None:
        contact = Contact(
            session_id=session_id,
            phone=phone,
            jid=jid,
            profile_name=profile_name or None,
            first_contact_date=day_str,
            last_interaction_date=day_str,
            first_contact_at=now,
            last_interaction_at=now,
            last_message_preview=(preview or "")[:300],
            message_count=1,
            unread_count=1 if is_inbound else 0,
        )
        db.add(contact)
        db.flush()
    else:
        if profile_name and (not contact.profile_name or contact.profile_name != profile_name):
            contact.profile_name = profile_name
        if jid:
            contact.jid = jid
        contact.last_interaction_at = now
        contact.last_interaction_date = day_str
        if preview is not None:
            contact.last_message_preview = preview[:300]
        contact.message_count = (contact.message_count or 0) + 1
        if is_inbound:
            contact.unread_count = (contact.unread_count or 0) + 1

    # Registro de actividad por día YYYY-MM-DD (permite filtrar por primer contacto o cualquier día activo)
    daily = db.execute(
        select(ContactDailyActivity).where(
            ContactDailyActivity.session_id == session_id,
            ContactDailyActivity.contact_id == contact.id,
            ContactDailyActivity.activity_date == day_str,
        )
    ).scalar_one_or_none()

    if daily is None:
        daily = ContactDailyActivity(
            session_id=session_id,
            contact_id=contact.id,
            activity_date=day_str,
            messages_in_day=1,
            first_seen_at=now,
            last_seen_at=now,
        )
        db.add(daily)
    else:
        daily.messages_in_day += 1
        daily.last_seen_at = now

    db.flush()
    return contact


def get_daily_summary(db: Session, session_id: str, basis: str = "first_contact") -> list[dict]:
    """Devuelve días YYYY-MM-DD agrupados con conteo de clientes para la sesión."""
    if basis == "any_activity":
        rows = db.execute(
            select(
                ContactDailyActivity.activity_date.label("date"),
                func.count(func.distinct(ContactDailyActivity.contact_id)).label("count"),
            )
            .where(ContactDailyActivity.session_id == session_id)
            .group_by(ContactDailyActivity.activity_date)
            .order_by(desc(ContactDailyActivity.activity_date))
        ).all()
    else:
        rows = db.execute(
            select(
                Contact.first_contact_date.label("date"),
                func.count(Contact.id).label("count"),
            )
            .where(Contact.session_id == session_id)
            .group_by(Contact.first_contact_date)
            .order_by(desc(Contact.first_contact_date))
        ).all()

    return [{"date": r.date, "count": int(r.count)} for r in rows]


def query_contacts_by_dates(
    db: Session,
    *,
    session_id: str,
    dates: list[str] | None = None,
    date_start: str | None = None,
    date_end: str | None = None,
    basis: str = "first_contact",
    search: str | None = None,
) -> list[Contact]:
    """Filtra clientes de una sesión por día(s), rango de fechas o búsqueda de texto."""
    stmt = select(Contact).where(Contact.session_id == session_id)

    clean_dates = [d.strip() for d in (dates or []) if d and d.strip()]

    if basis == "any_activity" and (clean_dates or date_start or date_end):
        act_subq = select(ContactDailyActivity.contact_id).where(ContactDailyActivity.session_id == session_id)
        if clean_dates:
            act_subq = act_subq.where(ContactDailyActivity.activity_date.in_(clean_dates))
        if date_start:
            act_subq = act_subq.where(ContactDailyActivity.activity_date >= date_start)
        if date_end:
            act_subq = act_subq.where(ContactDailyActivity.activity_date <= date_end)
        stmt = stmt.where(Contact.id.in_(act_subq))
    else:
        if clean_dates:
            stmt = stmt.where(Contact.first_contact_date.in_(clean_dates))
        if date_start:
            stmt = stmt.where(Contact.first_contact_date >= date_start)
        if date_end:
            stmt = stmt.where(Contact.first_contact_date <= date_end)

    if search and search.strip():
        like_term = f"%{search.strip()}%"
        stmt = stmt.where(
            or_(
                Contact.phone.ilike(like_term),
                Contact.profile_name.ilike(like_term),
            )
        )

    stmt = stmt.order_by(desc(Contact.last_interaction_at))
    return list(db.execute(stmt).scalars().all())


def contacts_to_csv(contacts: list[Contact]) -> str:
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(
        [
            "Telefono",
            "Nombre Perfil",
            "Fecha Primer Contacto",
            "Ultima Interaccion Fecha",
            "Total Mensajes",
            "Primer Contacto ISO",
            "Ultima Interaccion ISO",
        ]
    )
    for c in contacts:
        writer.writerow(
            [
                c.phone,
                c.profile_name or "",
                c.first_contact_date,
                c.last_interaction_date,
                c.message_count,
                c.first_contact_at.isoformat() if c.first_contact_at else "",
                c.last_interaction_at.isoformat() if c.last_interaction_at else "",
            ]
        )
    return output.getvalue()
