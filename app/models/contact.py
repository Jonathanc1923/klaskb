from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Contact(Base):
    """Cliente captado automáticamente dentro de una sesión específica."""

    __tablename__ = "contacts"
    __table_args__ = (
        UniqueConstraint("session_id", "phone", name="uq_contacts_session_phone"),
        Index("ix_contacts_session_first_date", "session_id", "first_contact_date"),
        Index("ix_contacts_session_last_interaction", "session_id", "last_interaction_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("whatsapp_sessions.id", ondelete="CASCADE"), nullable=False, index=True
    )
    phone: Mapped[str] = mapped_column(String(32), nullable=False)
    jid: Mapped[str] = mapped_column(String(128), nullable=False)
    profile_name: Mapped[str | None] = mapped_column(String(160), nullable=True)

    # Fechas en formato YYYY-MM-DD (zona horaria configurada) para agrupación diaria rápida
    first_contact_date: Mapped[str] = mapped_column(String(10), nullable=False, index=True)
    last_interaction_date: Mapped[str] = mapped_column(String(10), nullable=False, index=True)

    first_contact_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_utcnow)
    last_interaction_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_utcnow)

    last_message_preview: Mapped[str | None] = mapped_column(Text, nullable=True)
    message_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    unread_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    session = relationship("WhatsAppSession", back_populates="contacts")
    messages = relationship("Message", back_populates="contact", cascade="all, delete-orphan", passive_deletes=True)
    daily_activities = relationship(
        "ContactDailyActivity", back_populates="contact", cascade="all, delete-orphan", passive_deletes=True
    )

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "session_id": self.session_id,
            "phone": self.phone,
            "jid": self.jid,
            "is_lid": bool(self.jid and self.jid.endswith("@lid")),
            "profile_name": self.profile_name,
            "display_name": self.profile_name or f"+{self.phone}",
            "first_contact_date": self.first_contact_date,
            "last_interaction_date": self.last_interaction_date,
            "first_contact_at": self.first_contact_at.isoformat() if self.first_contact_at else None,
            "last_interaction_at": self.last_interaction_at.isoformat() if self.last_interaction_at else None,
            "last_message_preview": self.last_message_preview or "",
            "message_count": self.message_count,
            "unread_count": self.unread_count,
        }


class ContactDailyActivity(Base):
    """Registro por día (YYYY-MM-DD) de cada cliente que interactuó en una sesión."""

    __tablename__ = "contact_daily_activities"
    __table_args__ = (
        UniqueConstraint("session_id", "contact_id", "activity_date", name="uq_daily_activity_session_contact_date"),
        Index("ix_daily_activity_session_date", "session_id", "activity_date"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("whatsapp_sessions.id", ondelete="CASCADE"), nullable=False, index=True
    )
    contact_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("contacts.id", ondelete="CASCADE"), nullable=False, index=True
    )
    activity_date: Mapped[str] = mapped_column(String(10), nullable=False)
    messages_in_day: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_utcnow)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_utcnow)

    contact = relationship("Contact", back_populates="daily_activities")
