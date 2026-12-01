from __future__ import annotations

import json
from datetime import datetime, timezone

from sqlalchemy import DateTime, Float, ForeignKey, Index, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class RemarketingCampaign(Base):
    """Campaña de remarketing con cola anti-baneo e historial persistente por session_id."""

    __tablename__ = "remarketing_campaigns"
    __table_args__ = (Index("ix_remarketing_session_created", "session_id", "created_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("whatsapp_sessions.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(160), nullable=False)

    # single_day | multiple_days | date_range
    date_filter_mode: Mapped[str] = mapped_column(String(24), nullable=False, default="single_day")
    # first_contact | any_activity
    date_basis: Mapped[str] = mapped_column(String(24), nullable=False, default="first_contact")
    # JSON list de fechas YYYY-MM-DD incluidas en la campaña
    target_dates_json: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    date_range_start: Mapped[str | None] = mapped_column(String(10), nullable=True)
    date_range_end: Mapped[str | None] = mapped_column(String(10), nullable=True)

    message_text: Mapped[str] = mapped_column(Text, nullable=False, default="")
    media_rel_path: Mapped[str | None] = mapped_column(String(255), nullable=True)
    media_filename: Mapped[str | None] = mapped_column(String(255), nullable=True)
    media_mime: Mapped[str | None] = mapped_column(String(120), nullable=True)
    media_kind: Mapped[str | None] = mapped_column(String(24), nullable=True)

    delay_min_sec: Mapped[float] = mapped_column(Float, nullable=False, default=15.0)
    delay_max_sec: Mapped[float] = mapped_column(Float, nullable=False, default=45.0)

    # pending | running | paused | completed | cancelled | failed
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending", index=True)
    total_recipients: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    sent_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_utcnow)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    session = relationship("WhatsAppSession", back_populates="remarketing_campaigns")
    logs = relationship("RemarketingLog", back_populates="campaign", cascade="all, delete-orphan", passive_deletes=True)

    def to_dict(self) -> dict:
        try:
            target_dates = json.loads(self.target_dates_json or "[]")
        except json.JSONDecodeError:
            target_dates = []
        media_url = f"/api/media/{self.session_id}/{self.media_rel_path}" if self.media_rel_path else None
        pending_count = max(self.total_recipients - self.sent_count - self.failed_count, 0)
        progress_pct = (
            round(((self.sent_count + self.failed_count) / self.total_recipients) * 100, 1)
            if self.total_recipients > 0
            else 100.0
        )
        return {
            "id": self.id,
            "session_id": self.session_id,
            "name": self.name,
            "date_filter_mode": self.date_filter_mode,
            "date_basis": self.date_basis,
            "target_dates": target_dates,
            "date_range_start": self.date_range_start,
            "date_range_end": self.date_range_end,
            "message_text": self.message_text,
            "media_url": media_url,
            "media_filename": self.media_filename,
            "media_mime": self.media_mime,
            "media_kind": self.media_kind,
            "delay_min_sec": self.delay_min_sec,
            "delay_max_sec": self.delay_max_sec,
            "status": self.status,
            "total_recipients": self.total_recipients,
            "sent_count": self.sent_count,
            "failed_count": self.failed_count,
            "pending_count": pending_count,
            "progress_pct": progress_pct,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
        }


class RemarketingLog(Base):
    """Detalle por destinatario de cada campaña (permite reanudar sin duplicados y auditar fallos)."""

    __tablename__ = "remarketing_logs"
    __table_args__ = (Index("ix_remarketing_logs_campaign_status", "campaign_id", "status"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("whatsapp_sessions.id", ondelete="CASCADE"), nullable=False, index=True
    )
    campaign_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("remarketing_campaigns.id", ondelete="CASCADE"), nullable=False, index=True
    )
    contact_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("contacts.id", ondelete="SET NULL"), nullable=True
    )
    phone: Mapped[str] = mapped_column(String(32), nullable=False)
    profile_name: Mapped[str | None] = mapped_column(String(160), nullable=True)

    # pending | sent | failed | skipped
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending")
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    campaign = relationship("RemarketingCampaign", back_populates="logs")

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "session_id": self.session_id,
            "campaign_id": self.campaign_id,
            "contact_id": self.contact_id,
            "phone": self.phone,
            "profile_name": self.profile_name,
            "status": self.status,
            "error_message": self.error_message,
            "sent_at": self.sent_at.isoformat() if self.sent_at else None,
        }
