from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import Boolean, DateTime, ForeignKey, Index, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Message(Base):
    """Historial de mensajes entrantes y salientes estrictamente aislado por session_id."""

    __tablename__ = "messages"
    __table_args__ = (
        Index("ix_messages_session_contact_ts", "session_id", "contact_id", "timestamp"),
        Index("ix_messages_session_wa_id", "session_id", "wa_message_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("whatsapp_sessions.id", ondelete="CASCADE"), nullable=False, index=True
    )
    contact_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("contacts.id", ondelete="CASCADE"), nullable=False, index=True
    )
    wa_message_id: Mapped[str | None] = mapped_column(String(128), nullable=True)

    # inbound | outbound
    direction: Mapped[str] = mapped_column(String(16), nullable=False)
    # text | image | video | audio | document | sticker
    message_type: Mapped[str] = mapped_column(String(24), nullable=False, default="text")
    content: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Ruta relativa dentro de {DATA_DIR}/media/{session_id}/
    media_rel_path: Mapped[str | None] = mapped_column(String(255), nullable=True)
    media_filename: Mapped[str | None] = mapped_column(String(255), nullable=True)
    media_mime: Mapped[str | None] = mapped_column(String(120), nullable=True)

    is_auto_reply: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_remarketing: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_utcnow, index=True)

    session = relationship("WhatsAppSession", back_populates="messages")
    contact = relationship("Contact", back_populates="messages")

    def to_dict(self) -> dict:
        media_url = f"/api/media/{self.session_id}/{self.media_rel_path}" if self.media_rel_path else None
        return {
            "id": self.id,
            "session_id": self.session_id,
            "contact_id": self.contact_id,
            "wa_message_id": self.wa_message_id,
            "direction": self.direction,
            "message_type": self.message_type,
            "content": self.content or "",
            "media_url": media_url,
            "media_filename": self.media_filename,
            "media_mime": self.media_mime,
            "is_auto_reply": self.is_auto_reply,
            "is_remarketing": self.is_remarketing,
            "timestamp": self.timestamp.isoformat() if self.timestamp else None,
        }
