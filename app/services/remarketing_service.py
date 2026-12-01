from __future__ import annotations

import asyncio
import json
import logging
import random
from dataclasses import dataclass, field
from datetime import datetime, timezone

from sqlalchemy import select

from app.database import db_session
from app.models.contact import Contact
from app.models.remarketing import RemarketingCampaign, RemarketingLog
from app.services.contact_service import query_contacts_by_dates
from app.services.media_service import resolve_session_media_path
from app.services.ws_manager import ws_manager
from app.whatsapp_manager.manager import whatsapp_manager

logger = logging.getLogger(__name__)


@dataclass
class _CampaignControl:
    session_id: str
    task: asyncio.Task | None = None
    pause_event: asyncio.Event = field(default_factory=asyncio.Event)
    cancelled: bool = False

    def __post_init__(self) -> None:
        self.pause_event.set()


class RemarketingManager:
    """
    Cola asíncrona anti-baneo de Remarketing:
    - Ejecuta envíos en segundo plano con delay aleatorio configurable entre mensajes.
    - Permite pausar, reanudar y cancelar en tiempo real sin duplicar destinatarios.
    - Persiste historial completo y logs por contacto en SQLite (WAL).
    """

    def __init__(self) -> None:
        self._controls: dict[int, _CampaignControl] = {}

    async def startup(self) -> None:
        """Al reiniciar el servidor, pausa campañas que quedaron en 'running' para reanudación segura."""
        with db_session() as db:
            stale = db.execute(
                select(RemarketingCampaign).where(RemarketingCampaign.status == "running")
            ).scalars().all()
            for camp in stale:
                camp.status = "paused"
                logger.info(
                    "[Remarketing] Campaña #%d (sesión %s) marcada como 'paused' tras reinicio.",
                    camp.id,
                    camp.session_id,
                )

    async def shutdown(self) -> None:
        for camp_id, ctrl in list(self._controls.items()):
            ctrl.cancelled = True
            ctrl.pause_event.set()
            if ctrl.task and not ctrl.task.done():
                ctrl.task.cancel()
        self._controls.clear()

    async def cancel_session_campaigns(self, session_id: str) -> None:
        for camp_id, ctrl in list(self._controls.items()):
            if ctrl.session_id == session_id:
                await self.cancel_campaign(session_id, camp_id)

    def create_campaign(
        self,
        *,
        session_id: str,
        name: str,
        date_filter_mode: str,
        date_basis: str,
        target_dates: list[str],
        date_range_start: str | None,
        date_range_end: str | None,
        message_text: str,
        delay_min_sec: float,
        delay_max_sec: float,
        media_rel_path: str | None = None,
        media_filename: str | None = None,
        media_mime: str | None = None,
        media_kind: str | None = None,
    ) -> dict:
        clean_min = max(1.0, float(delay_min_sec))
        clean_max = max(clean_min, float(delay_max_sec))

        with db_session() as db:
            dates_arg = target_dates if date_filter_mode in ("single_day", "multiple_days") else None
            start_arg = date_range_start if date_filter_mode == "date_range" else None
            end_arg = date_range_end if date_filter_mode == "date_range" else None

            contacts = query_contacts_by_dates(
                db,
                session_id=session_id,
                dates=dates_arg,
                date_start=start_arg,
                date_end=end_arg,
                basis=date_basis,
            )

            if not contacts:
                raise ValueError("No se encontraron clientes para las fechas seleccionadas en esta sesión.")

            # Guardar listado exacto de fechas cubiertas
            if date_filter_mode == "date_range":
                recorded_dates = sorted(
                    {
                        c.first_contact_date if date_basis == "first_contact" else c.last_interaction_date
                        for c in contacts
                    }
                )
            else:
                recorded_dates = sorted({d.strip() for d in target_dates if d and d.strip()})

            campaign = RemarketingCampaign(
                session_id=session_id,
                name=name.strip() or f"Campaña {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M')}",
                date_filter_mode=date_filter_mode,
                date_basis=date_basis,
                target_dates_json=json.dumps(recorded_dates),
                date_range_start=start_arg,
                date_range_end=end_arg,
                message_text=(message_text or "").strip(),
                media_rel_path=media_rel_path,
                media_filename=media_filename,
                media_mime=media_mime,
                media_kind=media_kind,
                delay_min_sec=clean_min,
                delay_max_sec=clean_max,
                status="pending",
                total_recipients=len(contacts),
                sent_count=0,
                failed_count=0,
            )
            db.add(campaign)
            db.flush()

            for c in contacts:
                db.add(
                    RemarketingLog(
                        session_id=session_id,
                        campaign_id=campaign.id,
                        contact_id=c.id,
                        phone=c.phone,
                        profile_name=c.profile_name,
                        status="pending",
                    )
                )
            db.flush()
            return campaign.to_dict()

    async def start_or_resume_campaign(self, session_id: str, campaign_id: int) -> dict:
        worker = whatsapp_manager.get_worker(session_id)
        if worker is None or not worker.is_connected():
            raise RuntimeError("Conecta la sesión de WhatsApp antes de iniciar o reanudar una campaña.")

        with db_session() as db:
            camp = db.execute(
                select(RemarketingCampaign).where(
                    RemarketingCampaign.id == campaign_id,
                    RemarketingCampaign.session_id == session_id,
                )
            ).scalar_one_or_none()
            if camp is None:
                raise ValueError("Campaña no encontrada en esta sesión.")
            if camp.status in ("completed", "cancelled"):
                raise ValueError(f"La campaña ya está en estado '{camp.status}'.")

            camp.status = "running"
            if camp.started_at is None:
                camp.started_at = datetime.now(timezone.utc)
            payload = camp.to_dict()

        ctrl = self._controls.get(campaign_id)
        if ctrl is not None and ctrl.task is not None and not ctrl.task.done():
            ctrl.cancelled = False
            ctrl.pause_event.set()
        else:
            ctrl = _CampaignControl(session_id=session_id)
            ctrl.task = asyncio.create_task(
                self._run_campaign_loop(session_id, campaign_id, ctrl),
                name=f"remarketing-{session_id}-{campaign_id}",
            )
            self._controls[campaign_id] = ctrl

        await ws_manager.broadcast_session(session_id, "remarketing_progress", payload)
        return payload

    async def pause_campaign(self, session_id: str, campaign_id: int) -> dict:
        ctrl = self._controls.get(campaign_id)
        if ctrl is not None:
            ctrl.pause_event.clear()

        with db_session() as db:
            camp = db.execute(
                select(RemarketingCampaign).where(
                    RemarketingCampaign.id == campaign_id,
                    RemarketingCampaign.session_id == session_id,
                )
            ).scalar_one_or_none()
            if camp is None:
                raise ValueError("Campaña no encontrada.")
            if camp.status == "running":
                camp.status = "paused"
            payload = camp.to_dict()

        await ws_manager.broadcast_session(session_id, "remarketing_progress", payload)
        return payload

    async def cancel_campaign(self, session_id: str, campaign_id: int) -> dict:
        ctrl = self._controls.get(campaign_id)
        if ctrl is not None:
            ctrl.cancelled = True
            ctrl.pause_event.set()
            if ctrl.task and not ctrl.task.done():
                ctrl.task.cancel()

        with db_session() as db:
            camp = db.execute(
                select(RemarketingCampaign).where(
                    RemarketingCampaign.id == campaign_id,
                    RemarketingCampaign.session_id == session_id,
                )
            ).scalar_one_or_none()
            if camp is None:
                raise ValueError("Campaña no encontrada.")
            if camp.status not in ("completed", "cancelled"):
                camp.status = "cancelled"
                camp.completed_at = datetime.now(timezone.utc)
                pending_logs = db.execute(
                    select(RemarketingLog).where(
                        RemarketingLog.campaign_id == campaign_id,
                        RemarketingLog.status == "pending",
                    )
                ).scalars().all()
                for lg in pending_logs:
                    lg.status = "skipped"
            payload = camp.to_dict()

        await ws_manager.broadcast_session(session_id, "remarketing_progress", payload)
        return payload

    async def _interruptible_sleep(self, seconds: float, ctrl: _CampaignControl) -> bool:
        """Espera respetando pausa y cancelación casi instantáneamente. Devuelve False si se canceló."""
        remaining = max(0.0, seconds)
        while remaining > 0:
            if ctrl.cancelled:
                return False
            await ctrl.pause_event.wait()
            if ctrl.cancelled:
                return False
            step = min(0.5, remaining)
            await asyncio.sleep(step)
            remaining -= step
        return not ctrl.cancelled

    async def _run_campaign_loop(self, session_id: str, campaign_id: int, ctrl: _CampaignControl) -> None:
        logger.info("[Remarketing] Iniciando campaña #%d en sesión %s", campaign_id, session_id)
        try:
            while not ctrl.cancelled:
                await ctrl.pause_event.wait()
                if ctrl.cancelled:
                    break

                # Obtener siguiente destinatario pendiente
                with db_session() as db:
                    camp = db.get(RemarketingCampaign, campaign_id)
                    if camp is None or camp.status in ("cancelled", "completed"):
                        break

                    next_log = db.execute(
                        select(RemarketingLog)
                        .where(
                            RemarketingLog.campaign_id == campaign_id,
                            RemarketingLog.status == "pending",
                        )
                        .order_by(RemarketingLog.id.asc())
                        .limit(1)
                    ).scalar_one_or_none()

                    if next_log is None:
                        camp.status = "completed"
                        camp.completed_at = datetime.now(timezone.utc)
                        final_payload = camp.to_dict()
                        db.flush()
                        await ws_manager.broadcast_session(session_id, "remarketing_progress", final_payload)
                        logger.info("[Remarketing] Campaña #%d completada.", campaign_id)
                        break

                    log_id = next_log.id
                    phone = next_log.phone
                    contact_row = db.get(Contact, next_log.contact_id) if next_log.contact_id else None
                    target_jid = (
                        contact_row.jid
                        if (contact_row is not None and contact_row.jid)
                        else f"{phone}@s.whatsapp.net"
                    )
                    message_text = camp.message_text or ""
                    media_rel_path = camp.media_rel_path
                    media_filename = camp.media_filename
                    media_mime = camp.media_mime
                    media_kind = camp.media_kind
                    delay_min = camp.delay_min_sec
                    delay_max = camp.delay_max_sec

                # Verificar conexión antes de enviar; si se desconectó, pausar automáticamente
                worker = whatsapp_manager.get_worker(session_id)
                if worker is None or not worker.is_connected():
                    logger.warning(
                        "[Remarketing] Sesión %s desconectada durante campaña #%d. Pausando campaña.",
                        session_id,
                        campaign_id,
                    )
                    await self.pause_campaign(session_id, campaign_id)
                    continue

                # Enviar mensaje simulando escritura humana (2-4s) respetando JID (@s.whatsapp.net o @lid)
                typing_sec = random.uniform(2.0, 4.0)
                send_error: str | None = None
                try:
                    if media_rel_path:
                        file_path = resolve_session_media_path(session_id, media_rel_path)
                        await whatsapp_manager.send_and_record_media(
                            session_id=session_id,
                            phone=phone,
                            jid=target_jid,
                            file_path=file_path,
                            rel_path=media_rel_path,
                            original_filename=media_filename or file_path.name,
                            mime_type=media_mime or "application/octet-stream",
                            media_kind=media_kind or "document",
                            caption=message_text,
                            is_remarketing=True,
                            typing_sec=typing_sec,
                        )
                    else:
                        await whatsapp_manager.send_and_record_text(
                            session_id=session_id,
                            phone=phone,
                            jid=target_jid,
                            text=message_text,
                            is_remarketing=True,
                            typing_sec=typing_sec,
                        )
                except Exception as exc:
                    send_error = str(exc)
                    logger.warning(
                        "[Remarketing] Error enviando a %s en campaña #%d: %s",
                        phone,
                        campaign_id,
                        send_error,
                    )

                # Actualizar log y contadores
                has_more = False
                with db_session() as db:
                    camp = db.get(RemarketingCampaign, campaign_id)
                    log_row = db.get(RemarketingLog, log_id)
                    if camp is None or log_row is None:
                        break
                    log_row.sent_at = datetime.now(timezone.utc)
                    if send_error is None:
                        log_row.status = "sent"
                        camp.sent_count += 1
                    else:
                        log_row.status = "failed"
                        log_row.error_message = send_error[:500]
                        camp.failed_count += 1

                    remaining = db.execute(
                        select(RemarketingLog.id)
                        .where(
                            RemarketingLog.campaign_id == campaign_id,
                            RemarketingLog.status == "pending",
                        )
                        .limit(1)
                    ).scalar_one_or_none()

                    if remaining is None:
                        camp.status = "completed"
                        camp.completed_at = datetime.now(timezone.utc)
                    else:
                        has_more = True

                    progress_payload = camp.to_dict()

                await ws_manager.broadcast_session(session_id, "remarketing_progress", progress_payload)

                if not has_more:
                    logger.info("[Remarketing] Campaña #%d finalizada.", campaign_id)
                    break

                # Delay aleatorio anti-baneo antes del siguiente cliente
                wait_sec = random.uniform(delay_min, max(delay_min, delay_max))
                logger.debug("[Remarketing] Campaña #%d esperando %.1fs antes del siguiente envío", campaign_id, wait_sec)
                keep_going = await self._interruptible_sleep(wait_sec, ctrl)
                if not keep_going:
                    break
        except asyncio.CancelledError:
            logger.info("[Remarketing] Tarea de campaña #%d cancelada.", campaign_id)
        except Exception:
            logger.exception("[Remarketing] Error fatal en campaña #%d", campaign_id)
            with db_session() as db:
                camp = db.get(RemarketingCampaign, campaign_id)
                if camp is not None and camp.status == "running":
                    camp.status = "failed"
                    payload = camp.to_dict()
                    await ws_manager.broadcast_session(session_id, "remarketing_progress", payload)
        finally:
            self._controls.pop(campaign_id, None)


remarketing_manager = RemarketingManager()
