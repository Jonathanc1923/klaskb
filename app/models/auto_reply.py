from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class AutoReplyRule(Base):
    """Regla de respuesta automática por palabras clave, aislada por session_id."""

    __tablename__ = "auto_reply_rules"
    __table_args__ = (Index("ix_auto_reply_session_active_prio", "session_id", "is_active", "priority"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("whatsapp_sessions.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    # Palabras clave separadas por coma o salto de línea
    keywords: Mapped[str] = mapped_column(Text, nullable=False)
    # contains | exact | starts_with
    match_type: Mapped[str] = mapped_column(String(24), nullable=False, default="contains")
    response_text: Mapped[str] = mapped_column(Text, nullable=False, default="")

    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    # Anti-baneo: rango de espera aleatoria simulando "escribiendo..."
    delay_min_sec: Mapped[float] = mapped_column(Float, nullable=False, default=3.0)
    delay_max_sec: Mapped[float] = mapped_column(Float, nullable=False, default=8.0)

    trigger_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_utcnow)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, onupdate=_utcnow
    )

    session = relationship("WhatsAppSession", back_populates="auto_reply_rules")
    attachments = relationship(
        "AutoReplyAttachment",
        back_populates="rule",
        cascade="all, delete-orphan",
        passive_deletes=True,
        order_by="AutoReplyAttachment.sort_order.asc(), AutoReplyAttachment.id.asc()",
    )

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "session_id": self.session_id,
            "name": self.name,
            "keywords": self.keywords,
            "keywords_list": [k.strip() for k in self.keywords.replace("\n", ",").split(",") if k.strip()],
            "match_type": self.match_type,
            "response_text": self.response_text,
            "is_active": self.is_active,
            "priority": self.priority,
            "delay_min_sec": self.delay_min_sec,
            "delay_max_sec": self.delay_max_sec,
            "trigger_count": self.trigger_count,
            "attachments": [att.to_dict() for att in self.attachments],
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }


class AutoReplyAttachment(Base):
    """Uno o varios archivos multimedia asociados a una regla de respuesta automática."""

    __tablename__ = "auto_reply_attachments"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("whatsapp_sessions.id", ondelete="CASCADE"), nullable=False, index=True
    )
    rule_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("auto_reply_rules.id", ondelete="CASCADE"), nullable=False, index=True
    )
    # Ruta relativa dentro de {DATA_DIR}/media/{session_id}/
    media_rel_path: Mapped[str] = mapped_column(String(255), nullable=False)
    original_filename: Mapped[str] = mapped_column(String(255), nullable=False)
    media_mime: Mapped[str] = mapped_column(String(120), nullable=False)
    # image | video | audio | document
    media_kind: Mapped[str] = mapped_column(String(24), nullable=False)
    file_size: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    sort_order: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_utcnow)

    rule = relationship("AutoReplyRule", back_populates="attachments")

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "session_id": self.session_id,
            "rule_id": self.rule_id,
            "media_rel_path": self.media_rel_path,
            "media_url": f"/api/media/{self.session_id}/{self.media_rel_path}",
            "original_filename": self.original_filename,
            "media_mime": self.media_mime,
            "media_kind": self.media_kind,
            "file_size": self.file_size,
            "sort_order": self.sort_order,
        }
