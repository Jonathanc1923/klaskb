from __future__ import annotations

import asyncio
import logging
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import select

from app.config import settings
from app.database import db_session
from app.models.contact import Contact
from app.models.message import Message
from app.models.session import WhatsAppSession
from app.services.contact_service import upsert_contact_interaction
from app.services.media_service import purge_session_storage
from app.services.storage_service import checkpoint_db_wal, cleanup_disk_space, get_disk_usage
from app.services.ws_manager import ws_manager
from app.whatsapp_manager.worker import SessionWorker

logger = logging.getLogger(__name__)


class WhatsAppManager:
    """
    Orquestador multisesión 24/7:
    - Mantiene un SessionWorker totalmente aislado por cada session_id.
    - Al iniciar la app, restaura y reconecta automáticamente todas las sesiones persistidas
      en {DATA_DIR}/sessions/ sin volver a solicitar código QR.
    - Ejecuta un watchdog en segundo plano para reconectar sesiones caídas.
    """

    def __init__(self) -> None:
        self._workers: dict[str, SessionWorker] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._watchdog_task: asyncio.Task | None = None
        self._running = False

    async def startup(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._running = True
        settings.ensure_directories()

        # Reconciliar carpetas persistentes en {DATA_DIR}/sessions/ con la BD
        self._reconcile_disk_sessions()

        # Reconectar automáticamente todas las sesiones activas (no pausadas y no logged_out)
        with db_session() as db:
            sessions = db.execute(select(WhatsAppSession)).scalars().all()
            to_start = [
                s.id for s in sessions if (not s.is_paused and s.status != "logged_out")
            ]

        logger.info("Restaurando %d sesión(es) de WhatsApp persistidas...", len(to_start))
        for session_id in to_start:
            await self.start_session(session_id)

        self._watchdog_task = asyncio.create_task(self._watchdog_loop(), name="wa-watchdog")

    async def shutdown(self) -> None:
        self._running = False
        if self._watchdog_task is not None:
            self._watchdog_task.cancel()
            try:
                await self._watchdog_task
            except asyncio.CancelledError:
                pass
        for worker in list(self._workers.values()):
            worker.stop(mark_paused=False)
        self._workers.clear()

    def _reconcile_disk_sessions(self) -> None:
        """Si existen carpetas de sesiones en Persistent Disk sin fila en DB, las registra automáticamente."""
        if not settings.sessions_dir.exists():
            return
        with db_session() as db:
            existing_ids = set(db.execute(select(WhatsAppSession.id)).scalars().all())
            for entry in settings.sessions_dir.iterdir():
                if entry.is_dir() and (entry / "neonize.db").exists() and entry.name not in existing_ids:
                    logger.info("Detectada sesión huérfana en disco '%s', registrando en BD...", entry.name)
                    db.add(
                        WhatsAppSession(
                            id=entry.name,
                            name=f"Sesión {entry.name[:8]}",
                            status="disconnected",
                            is_paused=False,
                        )
                    )

    async def _watchdog_loop(self) -> None:
        """
        Watchdog 24/7:
        - Comprueba continuamente si cada sesión activa sigue conectada realmente a WhatsApp.
        - Si una sesión se desconectó o perdió autenticación, limpia credenciales inválidas
          y genera un código QR nuevo automáticamente.
        - Protege el disco persistente compactando WAL y limpiando media entrante antigua
          antes de que SQLite pueda quedarse sin espacio.
        """
        check_interval = min(settings.watchdog_interval_sec, 6)
        last_storage_check = 0.0

        while self._running:
            try:
                await asyncio.sleep(check_interval)
                now_mono = time.monotonic()

                # Mantenimiento automático de disco cada 3 minutos (evita 'database or disk is full')
                if now_mono - last_storage_check >= 180.0:
                    last_storage_check = now_mono
                    stats = get_disk_usage()
                    if stats["is_critical"] or stats["used_percent"] >= 82.0:
                        await asyncio.to_thread(cleanup_disk_space, target_free_mb=250, max_used_percent=72.0)
                    else:
                        await asyncio.to_thread(checkpoint_db_wal)

                with db_session() as db:
                    active_sessions = db.execute(
                        select(WhatsAppSession).where(WhatsAppSession.is_paused.is_(False))
                    ).scalars().all()
                    session_rows = [(s.id, s.status) for s in active_sessions]

                for sid, db_status in session_rows:
                    worker = self._workers.get(sid)

                    # 1. Sin worker -> arrancar (si quedó en logged_out, limpiar creds para emitir QR nuevo)
                    if worker is None:
                        if db_status == "logged_out":
                            self._wipe_session_credentials(sid)
                        logger.info("[Watchdog] Iniciando worker para sesión %s (estado DB=%s)", sid, db_status)
                        await self.start_session(sid)
                        continue

                    # 2. Sesión cerrada desde WhatsApp -> regenerar QR automáticamente
                    if worker.needs_fresh_qr:
                        logger.warning("[Watchdog] Sesión %s requiere QR nuevo; reiniciando emparejamiento...", sid)
                        await self.force_new_qr(sid)
                        continue

                    # 3. Hilo muerto sin estar pausada -> reconectar (tras 3 fallos seguidos, pedir QR nuevo)
                    if not worker.is_alive() and not worker.stop_requested.is_set():
                        if now_mono >= worker.next_retry_at:
                            if worker.retry_count >= 3:
                                logger.warning(
                                    "[Watchdog] Sesión %s falló %d reconexiones; limpiando credenciales para generar QR nuevo.",
                                    sid,
                                    worker.retry_count,
                                )
                                await self.force_new_qr(sid)
                            else:
                                logger.info("[Watchdog] Reconectando sesión %s (intento %d)", sid, worker.retry_count + 1)
                                worker.start()
                        continue

                    # 4. Atascada en 'connecting' > 40s sin conectar ni generar QR -> reiniciar limpio
                    if worker.status == "connecting" and (now_mono - worker.state_changed_at) >= 40.0:
                        logger.warning("[Watchdog] Sesión %s atascada en 'connecting' (>40s); reiniciando...", sid)
                        if worker.retry_count >= 2:
                            await self.force_new_qr(sid)
                        else:
                            worker.stop(mark_paused=False)
                            await asyncio.sleep(0.3)
                            worker.retry_count += 1
                            worker.start()
                        continue

                    # 5. Sonda REAL de conexión cada 45s para sesiones que figuran 'connected'
                    if worker.status == "connected" and (now_mono - worker.last_verified_at) >= 45.0:
                        ok, is_logged_out = await worker.probe_real_connection()
                        if ok:
                            worker.consecutive_probe_failures = 0
                            worker.last_verified_at = now_mono
                        else:
                            worker.consecutive_probe_failures += 1
                            worker.last_verified_at = now_mono
                            if is_logged_out or worker.consecutive_probe_failures >= 2:
                                logger.warning(
                                    "[Watchdog] Sesión %s dejó de estar conectada realmente (logged_out=%s, fallos=%d). Regenerando...",
                                    sid,
                                    is_logged_out,
                                    worker.consecutive_probe_failures,
                                )
                                if is_logged_out:
                                    await self.force_new_qr(sid)
                                else:
                                    worker.stop(mark_paused=False)
                                    await asyncio.sleep(0.3)
                                    self._workers.pop(sid, None)
                                    await self._handle_status_change(
                                        sid,
                                        "disconnected",
                                        worker.phone_number,
                                        "Conexión perdida. Reconectando automáticamente...",
                                    )
                                    await self.start_session(sid)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("[Watchdog] Error inesperado en ciclo de monitoreo")

    def _wipe_session_credentials(self, session_id: str) -> None:
        db_file = settings.session_db_path(session_id)
        for suffix in ("", "-wal", "-shm"):
            try:
                Path(f"{db_file}{suffix}").unlink(missing_ok=True)
            except OSError:
                pass

    def get_worker(self, session_id: str) -> SessionWorker | None:
        return self._workers.get(session_id)

    def get_qr(self, session_id: str) -> str | None:
        worker = self._workers.get(session_id)
        return worker.qr_data_uri if worker else None

    def get_qr_info(self, session_id: str) -> dict:
        worker = self._workers.get(session_id)
        if worker is None:
            return {"qr_data_uri": None, "qr_seq": 0, "qr_updated_at": None}
        return {
            "qr_data_uri": worker.qr_data_uri,
            "qr_seq": worker.qr_seq,
            "qr_updated_at": worker.qr_updated_at,
        }

    async def refresh_qr(self, session_id: str) -> dict:
        """Fuerza la regeneración inmediata de un nuevo QR si la sesión aún no está vinculada."""
        worker = self._workers.get(session_id)
        if worker is not None and worker.is_connected():
            ok, is_logged_out = await worker.probe_real_connection()
            if ok:
                with db_session() as db:
                    rec = db.get(WhatsAppSession, session_id)
                    if rec is None:
                        raise ValueError(f"Sesión '{session_id}' no encontrada")
                    return {**rec.to_dict(qr_data_uri=None), **self.get_qr_info(session_id)}
            if is_logged_out:
                return await self.force_new_qr(session_id)

        if worker is not None:
            worker.stop(mark_paused=False)
            await asyncio.sleep(0.4)
            self._workers.pop(session_id, None)

        await self.start_session(session_id)
        with db_session() as db:
            rec = db.get(WhatsAppSession, session_id)
            if rec is None:
                raise ValueError(f"Sesión '{session_id}' no encontrada")
            return {**rec.to_dict(qr_data_uri=self.get_qr(session_id)), **self.get_qr_info(session_id)}

    async def force_new_qr(self, session_id: str) -> dict:
        """
        Descarta las credenciales de WhatsApp (neonize.db) conservando chats/clientes/reglas
        y reinicia el worker para emitir un código QR nuevo inmediatamente.
        """
        worker = self._workers.pop(session_id, None)
        if worker is not None:
            worker.stop(mark_paused=False)
            await asyncio.sleep(0.4)

        self._wipe_session_credentials(session_id)

        with db_session() as db:
            rec = db.get(WhatsAppSession, session_id)
            if rec is None:
                raise ValueError(f"Sesión '{session_id}' no encontrada")
            rec.is_paused = False
            rec.status = "connecting"
            rec.last_error = None
            payload = {**rec.to_dict(qr_data_uri=None), **self.get_qr_info(session_id)}

        await ws_manager.broadcast_session_and_global(session_id, "session_status", payload)
        await self.start_session(session_id)
        return payload

    async def verify_session_now(self, session_id: str) -> dict:
        """Ejecuta una verificación real inmediata; si está desconectada, inicia reconexión / QR nuevo."""
        worker = self._workers.get(session_id)
        if worker is None:
            await self.start_session(session_id)
        elif worker.status == "connected":
            ok, is_logged_out = await worker.probe_real_connection()
            if ok:
                worker.last_verified_at = time.monotonic()
                worker.consecutive_probe_failures = 0
            elif is_logged_out:
                return await self.force_new_qr(session_id)
            else:
                worker.stop(mark_paused=False)
                await asyncio.sleep(0.3)
                self._workers.pop(session_id, None)
                await self.start_session(session_id)
        elif not worker.is_alive():
            await self.start_session(session_id)

        with db_session() as db:
            rec = db.get(WhatsAppSession, session_id)
            if rec is None:
                raise ValueError(f"Sesión '{session_id}' no encontrada")
            return {**rec.to_dict(qr_data_uri=self.get_qr(session_id)), **self.get_qr_info(session_id)}

    async def create_session(self, name: str, auto_connect: bool = True) -> dict:
        # Si el disco está crítico, liberar espacio antes de escribir en SQLite
        if get_disk_usage()["is_critical"]:
            await asyncio.to_thread(cleanup_disk_space, target_free_mb=250, max_used_percent=72.0)

        session_id = f"wa_{uuid.uuid4().hex[:10]}"
        settings.session_dir(session_id)
        settings.session_media_dir(session_id)

        with db_session() as db:
            record = WhatsAppSession(
                id=session_id,
                name=name.strip(),
                status="disconnected",
                is_paused=not auto_connect,
                auto_reply_enabled=True,
            )
            db.add(record)
            db.flush()
            payload = record.to_dict(qr_data_uri=None)

        await ws_manager.broadcast_global("session_created", payload)

        if auto_connect:
            await self.start_session(session_id)
            with db_session() as db:
                refreshed = db.get(WhatsAppSession, session_id)
                if refreshed:
                    payload = {**refreshed.to_dict(qr_data_uri=self.get_qr(session_id)), **self.get_qr_info(session_id)}

        return payload

    async def start_session(self, session_id: str) -> None:
        assert self._loop is not None
        with db_session() as db:
            record = db.get(WhatsAppSession, session_id)
            if record is None:
                raise ValueError(f"Sesión '{session_id}' no encontrada")
            record.is_paused = False
            if record.status in ("paused", "logged_out", "error"):
                record.status = "connecting"
                record.last_error = None

        worker = self._workers.get(session_id)
        if worker is None:
            worker = SessionWorker(
                session_id=session_id,
                loop=self._loop,
                on_status_change=self._handle_status_change,
                on_qr_code=self._handle_qr_code,
                on_incoming_message=self._handle_incoming_message,
            )
            self._workers[session_id] = worker

        worker.retry_count = 0
        worker.next_retry_at = 0.0
        worker.start()

    async def pause_session(self, session_id: str) -> dict:
        worker = self._workers.get(session_id)
        if worker is not None:
            worker.stop(mark_paused=True)

        with db_session() as db:
            record = db.get(WhatsAppSession, session_id)
            if record is None:
                raise ValueError(f"Sesión '{session_id}' no encontrada")
            record.is_paused = True
            record.status = "paused"
            payload = record.to_dict(qr_data_uri=None)

        await ws_manager.broadcast_session_and_global(session_id, "session_status", payload)
        return payload

    async def resume_session(self, session_id: str) -> dict:
        await self.start_session(session_id)
        with db_session() as db:
            record = db.get(WhatsAppSession, session_id)
            if record is None:
                raise ValueError(f"Sesión '{session_id}' no encontrada")
            payload = record.to_dict(qr_data_uri=self.get_qr(session_id))
        await ws_manager.broadcast_session_and_global(session_id, "session_status", payload)
        return payload

    async def logout_session(self, session_id: str) -> dict:
        worker = self._workers.get(session_id)
        if worker is not None:
            await asyncio.to_thread(worker.logout)
        else:
            # Limpiar archivo local si no había worker corriendo
            db_file = settings.session_db_path(session_id)
            for suffix in ("", "-wal", "-shm"):
                Path(f"{db_file}{suffix}").unlink(missing_ok=True)

        with db_session() as db:
            record = db.get(WhatsAppSession, session_id)
            if record is None:
                raise ValueError(f"Sesión '{session_id}' no encontrada")
            record.status = "logged_out"
            record.phone_number = None
            payload = record.to_dict(qr_data_uri=None)

        await ws_manager.broadcast_session_and_global(session_id, "session_status", payload)
        return payload

    async def delete_session(self, session_id: str) -> None:
        # 1. Detener campañas activas de remarketing y worker de esta sesión
        from app.services.remarketing_service import remarketing_manager

        await remarketing_manager.cancel_session_campaigns(session_id)

        worker = self._workers.pop(session_id, None)
        if worker is not None:
            worker.stop(mark_paused=True)
            await asyncio.sleep(0.3)

        # 2. Purgar PRIMERO los archivos en disco (sesión + media) para liberar espacio inmediato
        #    y evitar que SQLite falle con 'database or disk is full' al ejecutar DELETE.
        await asyncio.to_thread(purge_session_storage, session_id)
        await asyncio.to_thread(checkpoint_db_wal)

        # 3. Eliminar el registro en BD (con reintento tras limpieza si el disco seguía lleno)
        try:
            with db_session() as db:
                record = db.get(WhatsAppSession, session_id)
                if record is not None:
                    db.delete(record)
        except Exception as exc:
            logger.warning("[%s] Error al borrar en BD (%s); liberando espacio y reintentando...", session_id, exc)
            await asyncio.to_thread(cleanup_disk_space, target_free_mb=250, max_used_percent=70.0)
            with db_session() as db:
                record = db.get(WhatsAppSession, session_id)
                if record is not None:
                    db.delete(record)

        await asyncio.to_thread(checkpoint_db_wal)
        await ws_manager.broadcast_global("session_deleted", {"id": session_id})

    # --- Callbacks puenteados desde SessionWorker ---

    async def _handle_status_change(
        self,
        session_id: str,
        status: str,
        phone_number: str | None,
        error_msg: str | None,
    ) -> None:
        payload: dict | None = None
        with db_session() as db:
            record = db.get(WhatsAppSession, session_id)
            if record is None:
                return
            if record.is_paused and status != "paused":
                return
            record.status = status
            if phone_number:
                record.phone_number = phone_number
            record.last_error = error_msg
            if status == "connected":
                record.last_connected_at = datetime.now(timezone.utc)
            payload = {
                **record.to_dict(qr_data_uri=self.get_qr(session_id)),
                **self.get_qr_info(session_id),
            }

        if payload:
            await ws_manager.broadcast_session_and_global(session_id, "session_status", payload)

    async def _handle_qr_code(self, session_id: str, qr_data_uri: str) -> None:
        payload: dict | None = None
        with db_session() as db:
            record = db.get(WhatsAppSession, session_id)
            if record is None:
                return
            record.status = "qr_ready"
            record.last_error = None
            payload = {
                **record.to_dict(qr_data_uri=qr_data_uri),
                **self.get_qr_info(session_id),
            }

        if payload:
            await ws_manager.broadcast_session_and_global(session_id, "session_qr", payload)

    async def _handle_incoming_message(self, session_id: str, data: dict[str, Any]) -> None:
        is_from_me: bool = bool(data.get("is_from_me", False))
        wa_message_id: str | None = data.get("wa_message_id") or None
        content: str = data.get("content") or ""
        message_type: str = data.get("message_type") or "text"

        preview = content.strip()
        if not preview and data.get("media_rel_path"):
            labels = {
                "image": "📷 Imagen",
                "video": "🎥 Video",
                "audio": "🎵 Audio",
                "document": f"📄 {data.get('media_filename') or 'Documento'}",
                "sticker": "🏷️ Sticker",
            }
            preview = labels.get(message_type, "📎 Archivo")

        msg_dict: dict | None = None
        contact_dict: dict | None = None
        auto_reply_enabled = False
        is_paused = False

        with db_session() as db:
            session_rec = db.get(WhatsAppSession, session_id)
            if session_rec is None:
                return
            auto_reply_enabled = bool(session_rec.auto_reply_enabled)
            is_paused = bool(session_rec.is_paused)

            # Evitar duplicados si el mensaje ya fue registrado (p.ej. enviado desde la web)
            if wa_message_id:
                existing = db.execute(
                    select(Message.id).where(
                        Message.session_id == session_id,
                        Message.wa_message_id == wa_message_id,
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    return

            contact = upsert_contact_interaction(
                db,
                session_id=session_id,
                phone=data["phone"],
                jid=data["jid"],
                profile_name=data.get("profile_name"),
                preview=preview,
                is_inbound=not is_from_me,
                occurred_at=data.get("occurred_at"),
            )

            message = Message(
                session_id=session_id,
                contact_id=contact.id,
                wa_message_id=wa_message_id,
                direction="outbound" if is_from_me else "inbound",
                message_type=message_type,
                content=content,
                media_rel_path=data.get("media_rel_path"),
                media_filename=data.get("media_filename"),
                media_mime=data.get("media_mime"),
                is_auto_reply=False,
                is_remarketing=False,
                timestamp=data.get("occurred_at") or datetime.now(timezone.utc),
            )
            db.add(message)
            db.flush()

            msg_dict = message.to_dict()
            contact_dict = contact.to_dict()

        if msg_dict and contact_dict:
            await ws_manager.broadcast_session(
                session_id,
                "new_message",
                {"message": msg_dict, "contact": contact_dict},
            )

        # Disparar motor de respuestas automáticas únicamente para mensajes entrantes de clientes
        if not is_from_me and not is_paused and auto_reply_enabled and content.strip():
            from app.services.auto_reply_service import handle_auto_reply

            asyncio.create_task(
                handle_auto_reply(
                    session_id=session_id,
                    contact_id=contact_dict["id"],  # type: ignore[index]
                    phone=data["phone"],
                    jid=data["jid"],
                    incoming_text=content,
                    wa_message_id=wa_message_id,
                    raw_chat_jid=data.get("raw_chat_jid"),
                    raw_sender_jid=data.get("raw_sender_jid"),
                )
            )

    # --- Helpers de envío unificados (registra en historial + stream WebSocket) ---

    async def mark_message_read(
        self,
        *,
        session_id: str,
        contact_id: int,
        wa_message_id: str | None,
        chat_jid: str,
        sender_jid: str | None = None,
    ) -> None:
        """Marca el mensaje como leído en WhatsApp (check azul) y limpia el contador de no leídos en la web."""
        worker = self._workers.get(session_id)
        if worker is not None and worker.is_connected() and wa_message_id:
            await worker.mark_read(wa_message_id, chat_target=chat_jid, sender_target=sender_jid)

        contact_dict: dict | None = None
        with db_session() as db:
            contact = db.get(Contact, contact_id)
            if contact is not None and contact.session_id == session_id and contact.unread_count > 0:
                contact.unread_count = 0
                db.flush()
                contact_dict = contact.to_dict()

        if contact_dict is not None:
            await ws_manager.broadcast_session(session_id, "contact_updated", contact_dict)

    async def send_and_record_text(
        self,
        *,
        session_id: str,
        phone: str,
        text: str,
        jid: str | None = None,
        is_auto_reply: bool = False,
        is_remarketing: bool = False,
        typing_sec: float = 0.0,
    ) -> dict:
        worker = self._workers.get(session_id)
        if worker is None or not worker.is_connected():
            raise RuntimeError("La sesión no está conectada a WhatsApp.")

        target_jid = jid or f"{phone}@s.whatsapp.net"
        if typing_sec > 0:
            await worker.send_typing(target_jid, typing_sec, is_audio=False)

        wa_msg_id = await worker.send_text(target_jid, text)
        return await self._record_outbound_message(
            session_id=session_id,
            phone=phone,
            jid=target_jid,
            wa_message_id=wa_msg_id,
            message_type="text",
            content=text,
            is_auto_reply=is_auto_reply,
            is_remarketing=is_remarketing,
        )

    async def send_and_record_media(
        self,
        *,
        session_id: str,
        phone: str,
        file_path: Path,
        rel_path: str,
        original_filename: str,
        mime_type: str,
        media_kind: str,
        caption: str = "",
        jid: str | None = None,
        is_auto_reply: bool = False,
        is_remarketing: bool = False,
        typing_sec: float = 0.0,
    ) -> dict:
        worker = self._workers.get(session_id)
        if worker is None or not worker.is_connected():
            raise RuntimeError("La sesión no está conectada a WhatsApp.")

        target_jid = jid or f"{phone}@s.whatsapp.net"
        if typing_sec > 0:
            await worker.send_typing(target_jid, typing_sec, is_audio=(media_kind == "audio"))

        wa_msg_id = await worker.send_media(
            target=target_jid,
            file_path=file_path,
            caption=caption,
            mime_type=mime_type,
            media_kind=media_kind,
            original_filename=original_filename,
        )
        return await self._record_outbound_message(
            session_id=session_id,
            phone=phone,
            jid=target_jid,
            wa_message_id=wa_msg_id,
            message_type=media_kind,
            content=caption,
            media_rel_path=rel_path,
            media_filename=original_filename,
            media_mime=mime_type,
            is_auto_reply=is_auto_reply,
            is_remarketing=is_remarketing,
        )

    async def _record_outbound_message(
        self,
        *,
        session_id: str,
        phone: str,
        wa_message_id: str | None,
        message_type: str,
        jid: str | None = None,
        content: str = "",
        media_rel_path: str | None = None,
        media_filename: str | None = None,
        media_mime: str | None = None,
        is_auto_reply: bool = False,
        is_remarketing: bool = False,
    ) -> dict:
        preview = (content or "").strip() or f"📎 {media_filename or message_type}"
        resolved_jid = jid or f"{phone}@s.whatsapp.net"
        now = datetime.now(timezone.utc)

        with db_session() as db:
            contact = upsert_contact_interaction(
                db,
                session_id=session_id,
                phone=phone,
                jid=resolved_jid,
                preview=preview,
                is_inbound=False,
                occurred_at=now,
            )
            msg = Message(
                session_id=session_id,
                contact_id=contact.id,
                wa_message_id=wa_message_id,
                direction="outbound",
                message_type=message_type,
                content=content,
                media_rel_path=media_rel_path,
                media_filename=media_filename,
                media_mime=media_mime,
                is_auto_reply=is_auto_reply,
                is_remarketing=is_remarketing,
                timestamp=now,
            )
            db.add(msg)
            db.flush()
            msg_dict = msg.to_dict()
            contact_dict = contact.to_dict()

        await ws_manager.broadcast_session(
            session_id,
            "new_message",
            {"message": msg_dict, "contact": contact_dict},
        )
        return msg_dict


whatsapp_manager = WhatsAppManager()
