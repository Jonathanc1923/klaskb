from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import Boolean, DateTime, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class WhatsAppSession(Base):
    """Sesión independiente de WhatsApp. Toda la data de la app se aísla por session_id."""

    __tablename__ = "whatsapp_sessions"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    phone_number: Mapped[str | None] = mapped_column(String(32), nullable=True)
    # disconnected | connecting | qr_ready | connected | paused | logged_out | error
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="disconnected", index=True)
    is_paused: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    auto_reply_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_connected_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_utcnow)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, onupdate=_utcnow
    )

    contacts = relationship("Contact", back_populates="session", cascade="all, delete-orphan", passive_deletes=True)
    messages = relationship("Message", back_populates="session", cascade="all, delete-orphan", passive_deletes=True)
    auto_reply_rules = relationship(
        "AutoReplyRule", back_populates="session", cascade="all, delete-orphan", passive_deletes=True
    )
    remarketing_campaigns = relationship(
        "RemarketingCampaign", back_populates="session", cascade="all, delete-orphan", passive_deletes=True
    )

    def to_dict(self, qr_data_uri: str | None = None) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "phone_number": self.phone_number,
            "status": self.status,
            "is_paused": self.is_paused,
            "auto_reply_enabled": self.auto_reply_enabled,
            "last_error": self.last_error,
            "last_connected_at": self.last_connected_at.isoformat() if self.last_connected_at else None,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            "qr_data_uri": qr_data_uri,
        }
