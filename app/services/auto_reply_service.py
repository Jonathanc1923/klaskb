from __future__ import annotations

import asyncio
import logging
import random

from sqlalchemy import desc, select
from sqlalchemy.orm import selectinload

from app.database import db_session
from app.models.auto_reply import AutoReplyRule
from app.services.media_service import resolve_session_media_path
from app.whatsapp_manager.manager import whatsapp_manager
from app.whatsapp_manager.utils import normalize_text

logger = logging.getLogger(__name__)


def _matches_rule(normalized_msg: str, keywords_raw: str, match_type: str) -> bool:
    if not normalized_msg or not keywords_raw:
        return False

    candidates = [normalize_text(k) for k in keywords_raw.replace("\n", ",").split(",")]
    candidates = [c for c in candidates if c]
    if not candidates:
        return False

    if match_type == "exact":
        return any(normalized_msg == kw for kw in candidates)
    if match_type == "starts_with":
        return any(normalized_msg.startswith(kw) for kw in candidates)
    # Por defecto: contains
    return any(kw in normalized_msg for kw in candidates)


async def handle_auto_reply(
    *,
    session_id: str,
    contact_id: int,
    phone: str,
    jid: str,
    incoming_text: str,
    wa_message_id: str | None = None,
    raw_chat_jid: str | None = None,
    raw_sender_jid: str | None = None,
) -> None:
    """Evalúa reglas activas de la sesión, marca como leído y responde con delay aleatorio + 'escribiendo...'."""
    normalized_msg = normalize_text(incoming_text)
    if not normalized_msg:
        return

    matched_rule_data: dict | None = None

    with db_session() as db:
        rules = (
            db.execute(
                select(AutoReplyRule)
                .options(selectinload(AutoReplyRule.attachments))
                .where(
                    AutoReplyRule.session_id == session_id,
                    AutoReplyRule.is_active.is_(True),
                )
                .order_by(desc(AutoReplyRule.priority), AutoReplyRule.id.asc())
            )
            .scalars()
            .all()
        )

        for rule in rules:
            if _matches_rule(normalized_msg, rule.keywords, rule.match_type):
                rule.trigger_count = (rule.trigger_count or 0) + 1
                matched_rule_data = {
                    "id": rule.id,
                    "name": rule.name,
                    "response_text": (rule.response_text or "").strip(),
                    "delay_min_sec": max(0.0, float(rule.delay_min_sec or 0.0)),
                    "delay_max_sec": max(0.0, float(rule.delay_max_sec or 0.0)),
                    "attachments": [
                        {
                            "media_rel_path": att.media_rel_path,
                            "original_filename": att.original_filename,
                            "media_mime": att.media_mime,
                            "media_kind": att.media_kind,
                        }
                        for att in rule.attachments
                    ],
                }
                break

    if matched_rule_data is None:
        logger.info(
            "[%s] Sin coincidencia de auto-respuesta para %s (texto=%r, reglas_activas=%d)",
            session_id,
            jid,
            normalized_msg[:60],
            len(rules),
        )
        return

    low = matched_rule_data["delay_min_sec"]
    high = max(low, matched_rule_data["delay_max_sec"])
    typing_delay = random.uniform(low, high) if high > 0 else 0.0

    response_text: str = matched_rule_data["response_text"]
    attachments: list[dict] = matched_rule_data["attachments"]

    logger.info(
        "[%s] Regla #%d ('%s') activada para %s (jid=%s, delay=%.1fs, adjuntos=%d)",
        session_id,
        matched_rule_data["id"],
        matched_rule_data["name"],
        phone,
        jid,
        typing_delay,
        len(attachments),
    )

    try:
        # Marcar como leído en WhatsApp (doble check azul) y en el panel web antes de empezar a escribir
        await whatsapp_manager.mark_message_read(
            session_id=session_id,
            contact_id=contact_id,
            wa_message_id=wa_message_id,
            chat_jid=raw_chat_jid or jid,
            sender_jid=raw_sender_jid or raw_chat_jid or jid,
        )

        # Caso 1: Solo texto
        if not attachments:
            if response_text:
                await whatsapp_manager.send_and_record_text(
                    session_id=session_id,
                    phone=phone,
                    jid=jid,
                    text=response_text,
                    is_auto_reply=True,
                    typing_sec=typing_delay,
                )
            return

        # Caso 2: Un único adjunto no-audio -> enviar texto como caption directamente
        if len(attachments) == 1 and attachments[0]["media_kind"] != "audio":
            att = attachments[0]
            file_path = resolve_session_media_path(session_id, att["media_rel_path"])
            await whatsapp_manager.send_and_record_media(
                session_id=session_id,
                phone=phone,
                jid=jid,
                file_path=file_path,
                rel_path=att["media_rel_path"],
                original_filename=att["original_filename"],
                mime_type=att["media_mime"],
                media_kind=att["media_kind"],
                caption=response_text,
                is_auto_reply=True,
                typing_sec=typing_delay,
            )
            return

        # Caso 3: Múltiples adjuntos o audio -> enviar texto primero y luego cada adjunto con pausa natural
        first_typing = typing_delay
        if response_text:
            await whatsapp_manager.send_and_record_text(
                session_id=session_id,
                phone=phone,
                jid=jid,
                text=response_text,
                is_auto_reply=True,
                typing_sec=first_typing,
            )
            first_typing = 0.0

        for idx, att in enumerate(attachments):
            gap = first_typing if idx == 0 and first_typing > 0 else random.uniform(1.2, 2.5)
            file_path = resolve_session_media_path(session_id, att["media_rel_path"])
            if not file_path.exists():
                logger.warning("[%s] Adjunto faltante en regla #%d: %s", session_id, matched_rule_data["id"], file_path)
                continue
            await whatsapp_manager.send_and_record_media(
                session_id=session_id,
                phone=phone,
                jid=jid,
                file_path=file_path,
                rel_path=att["media_rel_path"],
                original_filename=att["original_filename"],
                mime_type=att["media_mime"],
                media_kind=att["media_kind"],
                caption="",
                is_auto_reply=True,
                typing_sec=gap,
            )
    except Exception:
        logger.exception("[%s] Error enviando respuesta automática para %s (jid=%s)", session_id, phone, jid)
