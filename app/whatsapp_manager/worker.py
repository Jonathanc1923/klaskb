from __future__ import annotations

import asyncio
import logging
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable

from app.config import settings
from app.services.media_service import detect_media_kind, save_raw_bytes
from app.services.storage_service import cleanup_disk_space, has_enough_disk_space
from app.whatsapp_manager.utils import clean_phone, extract_message_details, qr_bytes_to_data_uri

logger = logging.getLogger(__name__)

# Importación defensiva de neonize para tolerar diferencias entre versiones y entornos locales
NEONIZE_AVAILABLE = False
NEONIZE_IMPORT_ERROR: str | None = None

try:
    from neonize.client import NewClient
    from neonize.events import (
        ConnectedEv,
        DisconnectedEv,
        LoggedOutEv,
        MessageEv,
        PairStatusEv,
    )

    try:
        from neonize.events import QREv
    except ImportError:
        QREv = None  # type: ignore

    try:
        from neonize.utils.jid import build_jid
    except ImportError:
        from neonize.utils import build_jid  # type: ignore

    try:
        from neonize.utils.enum import ChatPresence, ChatPresenceMedia, Presence, ReceiptType
    except ImportError:
        ReceiptType = None  # type: ignore
        try:
            from neonize.utils.enum import ChatPresence, ChatPresenceMedia, Presence
        except ImportError:
            try:
                from neonize.utils.enum import ChatPresence, ChatPresenceMedia

                Presence = None  # type: ignore
            except ImportError:
                try:
                    from neonize.types import ChatPresence, ChatPresenceMedia  # type: ignore

                    Presence = None  # type: ignore
                except ImportError:
                    ChatPresence = None  # type: ignore
                    ChatPresenceMedia = None  # type: ignore
                    Presence = None  # type: ignore

    NEONIZE_AVAILABLE = True
except Exception as exc:  # pragma: no cover
    NEONIZE_IMPORT_ERROR = str(exc)
    NewClient = None  # type: ignore
    ConnectedEv = DisconnectedEv = LoggedOutEv = MessageEv = PairStatusEv = QREv = None  # type: ignore
    build_jid = None  # type: ignore
    ChatPresence = ChatPresenceMedia = Presence = ReceiptType = None  # type: ignore
    logger.warning("neonize no está disponible en este entorno: %s", exc)


def _resolve_enum_attr(enum_cls: Any, *candidates: str) -> Any:
    if enum_cls is None:
        return None
    for name in candidates:
        if hasattr(enum_cls, name):
            return getattr(enum_cls, name)
    # Búsqueda tolerante insensible a mayúsculas/prefijos en __members__
    members = getattr(enum_cls, "__members__", None)
    if isinstance(members, dict):
        lowered_candidates = [c.lower() for c in candidates]
        for member_name, member_val in members.items():
            m_low = member_name.lower()
            if any(cand in m_low for cand in lowered_candidates):
                return member_val
    return None


class SessionWorker:
    """
    Worker aislado 1:1 para una sesión de WhatsApp sobre neonize (whatsmeow).
    Corre su cliente bloqueante en un hilo daemon dedicado y puentea todos los eventos
    hacia el event loop principal de FastAPI.
    """

    def __init__(
        self,
        *,
        session_id: str,
        loop: asyncio.AbstractEventLoop,
        on_status_change: Callable[[str, str, str | None, str | None], Awaitable[None]],
        on_qr_code: Callable[[str, str], Awaitable[None]],
        on_incoming_message: Callable[[str, dict[str, Any]], Awaitable[None]],
    ) -> None:
        self.session_id = session_id
        self.loop = loop
        self._on_status_change = on_status_change
        self._on_qr_code = on_qr_code
        self._on_incoming_message = on_incoming_message

        self.db_path: Path = settings.session_db_path(session_id)
        self.client: Any = None
        self.thread: threading.Thread | None = None
        self.stop_requested = threading.Event()
        self._send_lock = asyncio.Lock()

        self.status: str = "disconnected"
        self.phone_number: str | None = None
        self.qr_data_uri: str | None = None
        self.qr_seq: int = 0
        self.qr_updated_at: str | None = None
        self._last_qr_raw: str | None = None
        self.last_error: str | None = None
        self.retry_count: int = 0
        self.next_retry_at: float = 0.0
        self.state_changed_at: float = time.monotonic()
        self.last_verified_at: float = 0.0
        self.consecutive_probe_failures: int = 0
        self.needs_fresh_qr: bool = False

    def is_alive(self) -> bool:
        return self.thread is not None and self.thread.is_alive()

    def is_connected(self) -> bool:
        if self.status != "connected" or self.client is None or not self.is_alive():
            return False
        client_flag = getattr(self.client, "connected", True)
        if isinstance(client_flag, bool) and not client_flag:
            return False
        return True

    def wipe_credentials(self) -> None:
        """Elimina credenciales locales neonize.db* para forzar la generación de un QR nuevo."""
        for suffix in ("", "-wal", "-shm"):
            p = Path(f"{self.db_path}{suffix}")
            try:
                p.unlink(missing_ok=True)
            except OSError:
                pass

    async def probe_real_connection(self) -> tuple[bool, bool]:
        """
        Comprueba realmente contra WhatsApp si la sesión sigue activa.
        Retorna (is_really_connected, is_logged_out).
        """
        if self.client is None or not self.is_alive():
            return False, False

        client_flag = getattr(self.client, "connected", None)
        if isinstance(client_flag, bool) and not client_flag:
            return False, False

        if not hasattr(self.client, "send_presence"):
            return self.status == "connected", False

        avail = _resolve_enum_attr(Presence, "AVAILABLE", "PRESENCE_AVAILABLE")

        def _do_probe() -> tuple[bool, bool]:
            try:
                self.client.send_presence(avail if avail is not None else "available")
                return True, False
            except Exception as exc:
                msg = str(exc).lower()
                logged_out = any(
                    tok in msg
                    for tok in ("logged out", "not logged in", "unauthorized", "401", "no device", "unpaired")
                )
                logger.warning("[%s] Sonda de conexión falló: %s (logged_out=%s)", self.session_id, exc, logged_out)
                return False, logged_out

        return await asyncio.to_thread(_do_probe)

    def _schedule_async(self, coro: Awaitable[Any]) -> None:
        if self.loop.is_closed():
            return
        future = asyncio.run_coroutine_threadsafe(coro, self.loop)

        def _log_exc(fut):
            try:
                fut.result()
            except Exception:
                logger.exception("[%s] Error en callback asíncrono", self.session_id)

        future.add_done_callback(_log_exc)

    def start(self) -> None:
        if self.is_alive():
            return

        if not NEONIZE_AVAILABLE:
            self.status = "error"
            self.last_error = (
                f"Motor neonize no disponible en este entorno ({NEONIZE_IMPORT_ERROR}). "
                "Despliega con el Dockerfile incluido o instala neonize + libmagic + ffmpeg."
            )
            self._schedule_async(self._on_status_change(self.session_id, "error", None, self.last_error))
            return

        self.stop_requested.clear()
        self.qr_data_uri = None
        self._last_qr_raw = None
        self.status = "connecting"
        self.state_changed_at = time.monotonic()
        self.consecutive_probe_failures = 0
        self.last_error = None
        self._schedule_async(self._on_status_change(self.session_id, "connecting", self.phone_number, None))

        self.thread = threading.Thread(
            target=self._run_loop,
            name=f"wa-session-{self.session_id}",
            daemon=True,
        )
        self.thread.start()

    def stop(self, mark_paused: bool = False) -> None:
        self.stop_requested.set()
        self.qr_data_uri = None
        self._last_qr_raw = None
        if self.client is not None:
            try:
                self.client.disconnect()
            except Exception as exc:
                logger.debug("[%s] Error al desconectar cliente: %s", self.session_id, exc)
        self.status = "paused" if mark_paused else "disconnected"

    def logout(self) -> None:
        self.stop_requested.set()
        self.qr_data_uri = None
        if self.client is not None:
            try:
                self.client.logout()
            except Exception as exc:
                logger.warning("[%s] Error en logout remoto (se limpiará local): %s", self.session_id, exc)
                try:
                    self.client.disconnect()
                except Exception:
                    pass
        # Eliminar credenciales locales de neonize para forzar nuevo QR si se reconecta
        for suffix in ("", "-wal", "-shm"):
            p = Path(f"{self.db_path}{suffix}")
            p.unlink(missing_ok=True)
        self.status = "logged_out"
        self.phone_number = None

    def _run_loop(self) -> None:
        """Punto de entrada en hilo dedicado para la conexión neonize."""
        try:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            client = NewClient(str(self.db_path))
            self.client = client
            self._register_handlers(client)
            logger.info("[%s] Iniciando cliente neonize en %s", self.session_id, self.db_path)
            client.connect()
        except Exception as exc:
            if not self.stop_requested.is_set():
                logger.exception("[%s] Error en hilo neonize: %s", self.session_id, exc)
                self.status = "error"
                self.last_error = str(exc)
                self._bump_backoff()
                self._schedule_async(
                    self._on_status_change(self.session_id, "error", self.phone_number, str(exc))
                )
        finally:
            was_qr = self.status == "qr_ready"
            self.qr_data_uri = None
            self._last_qr_raw = None
            if not self.stop_requested.is_set() and self.status not in ("logged_out", "paused", "error"):
                self.status = "disconnected"
                if was_qr:
                    # Si terminó el ciclo de QR por timeout (~100s), reconectar rápido para emitir un QR nuevo
                    self.retry_count = 0
                    self.next_retry_at = time.monotonic() + 2.0
                    logger.info("[%s] Ciclo de QR finalizado por timeout; generando nuevo QR en 2s...", self.session_id)
                else:
                    self._bump_backoff()
                self._schedule_async(
                    self._on_status_change(self.session_id, "disconnected", self.phone_number, self.last_error)
                )

    def _bump_backoff(self) -> None:
        self.retry_count += 1
        delay = min(5 * (2 ** min(self.retry_count - 1, 4)), 60)
        self.next_retry_at = time.monotonic() + delay

    def _handle_raw_qr(self, data_qr: bytes | str) -> None:
        if self.stop_requested.is_set() or not data_qr:
            return
        raw_str = (
            data_qr.decode("utf-8", errors="ignore").strip()
            if isinstance(data_qr, bytes) and not data_qr.startswith(b"\x89PNG")
            else (data_qr.strip() if isinstance(data_qr, str) else None)
        )
        # Ignorar señales de control no-QR (timeout/success/error)
        if raw_str is not None:
            lowered = raw_str.lower()
            if lowered in ("", "timeout", "success", "error", "err-client-outdated"):
                if lowered == "timeout":
                    self.qr_data_uri = None
                    self._last_qr_raw = None
                    logger.info("[%s] QR expirado (timeout); esperando nuevo código...", self.session_id)
                return
            if raw_str == self._last_qr_raw:
                return
            self._last_qr_raw = raw_str

        data_uri = qr_bytes_to_data_uri(data_qr)
        self.qr_data_uri = data_uri
        self.qr_seq += 1
        self.qr_updated_at = datetime.now(timezone.utc).isoformat()
        self.status = "qr_ready"
        self.last_error = None
        logger.info("[%s] Nuevo código QR generado (#%d)", self.session_id, self.qr_seq)
        self._schedule_async(self._on_qr_code(self.session_id, data_uri))

    def _register_handlers(self, client: Any) -> None:
        # 1. Callback principal de QR (neonize/events.py -> self._qr)
        def on_qr(_client: Any, data_qr: bytes) -> None:
            try:
                self._handle_raw_qr(data_qr)
            except Exception as exc:
                logger.exception("[%s] Error procesando QR: %s", self.session_id, exc)

        if hasattr(client.event, "qr"):
            client.event.qr(on_qr)
        if hasattr(client, "qr") and callable(getattr(client, "qr")):
            try:
                client.qr(on_qr)
            except Exception:
                pass

        # Hook secundario QREv (respaldo si la versión de neonize emite códigos por QREv)
        if QREv is not None:
            @client.event(QREv)
            def on_qr_ev(_client: Any, ev: Any) -> None:
                try:
                    codes = list(getattr(ev, "Codes", []) or [])
                    if codes:
                        self._handle_raw_qr(codes[-1])
                except Exception as exc:
                    logger.debug("[%s] Error leyendo QREv: %s", self.session_id, exc)

        # 2. Evento conectado
        @client.event(ConnectedEv)
        def on_connected(_client: Any, _ev: Any) -> None:
            self.qr_data_uri = None
            self._last_qr_raw = None
            self.status = "connected"
            self.state_changed_at = time.monotonic()
            self.last_verified_at = time.monotonic()
            self.consecutive_probe_failures = 0
            self.needs_fresh_qr = False
            self.last_error = None
            self.retry_count = 0
            self.next_retry_at = 0.0
            phone = self._extract_own_phone(_client)
            if phone:
                self.phone_number = phone
            # Anunciar presencia AVAILABLE para que WhatsApp muestre indicadores "escribiendo..."
            self._send_available_presence_sync(_client)
            logger.info("[%s] Sesión WhatsApp conectada (teléfono=%s)", self.session_id, self.phone_number)
            self._schedule_async(self._on_status_change(self.session_id, "connected", self.phone_number, None))

        # 3. Evento PairStatus (captura número inmediatamente al escanear QR)
        @client.event(PairStatusEv)
        def on_pair(_client: Any, ev: Any) -> None:
            try:
                user = getattr(getattr(ev, "ID", None), "User", None)
                if user:
                    self.phone_number = clean_phone(str(user))
                    logger.info("[%s] Dispositivo vinculado: %s", self.session_id, self.phone_number)
                    self._schedule_async(
                        self._on_status_change(self.session_id, self.status, self.phone_number, None)
                    )
            except Exception:
                logger.debug("[%s] No se pudo leer PairStatusEv", self.session_id)

        # 4. Evento desconectado
        @client.event(DisconnectedEv)
        def on_disconnected(_client: Any, _ev: Any) -> None:
            if self.stop_requested.is_set():
                return
            self.qr_data_uri = None
            self._last_qr_raw = None
            self.status = "disconnected"
            self._bump_backoff()
            logger.warning("[%s] Desconectado de WhatsApp; watchdog reintentará automáticamente", self.session_id)
            self._schedule_async(
                self._on_status_change(self.session_id, "disconnected", self.phone_number, None)
            )

        # 5. Evento sesión cerrada desde el teléfono -> limpiar credenciales y generar QR nuevo automáticamente
        @client.event(LoggedOutEv)
        def on_logged_out(_client: Any, _ev: Any) -> None:
            self.qr_data_uri = None
            self._last_qr_raw = None
            self.status = "logged_out"
            self.state_changed_at = time.monotonic()
            self.needs_fresh_qr = True
            self.retry_count = 0
            self.next_retry_at = time.monotonic() + 2.0
            logger.warning(
                "[%s] Sesión desconectada/cerrada en WhatsApp (LoggedOutEv). Se generará un nuevo QR automáticamente.",
                self.session_id,
            )
            try:
                _client.disconnect()
            except Exception:
                pass
            self._schedule_async(
                self._on_status_change(
                    self.session_id,
                    "disconnected",
                    self.phone_number,
                    "Sesión desconectada en WhatsApp. Generando un nuevo código QR automáticamente...",
                )
            )

        # 6. Evento de mensaje entrante / sincronizado
        @client.event(MessageEv)
        def on_message(_client: Any, ev: Any) -> None:
            try:
                payload = self._parse_message_event(_client, ev)
                if payload is not None:
                    self._schedule_async(self._on_incoming_message(self.session_id, payload))
            except Exception:
                logger.exception("[%s] Error procesando MessageEv", self.session_id)

    def _extract_own_phone(self, client: Any) -> str | None:
        try:
            me = client.get_me()
            if me is None:
                return None
            jid = getattr(me, "JID", None) or getattr(me, "jid", None)
            user = getattr(jid, "User", None) if jid is not None else None
            if user:
                return clean_phone(str(user))
        except Exception:
            pass
        return None

    def _resolve_peer_identity(self, client: Any, source: Any, info: Any, is_from_me: bool) -> tuple[str, str] | None:
        """
        Resuelve el teléfono real (@s.whatsapp.net) incluso cuando WhatsApp entrega el mensaje
        con LID (@lid). Orden de resolución:
        1. Campos alternos SenderAlt / RecipientAlt / Chat / Sender con Server == 's.whatsapp.net'.
        2. Conversión vía client.get_pn_from_lid(lid_jid) usando la tabla LID de whatsmeow.
        3. Fallback seguro conservando el JID @lid exacto para que las respuestas y remarketing
           se envíen correctamente a <lid>@lid (nunca a <lid>@s.whatsapp.net).
        """
        chat_obj = getattr(source, "Chat", None)
        sender_obj = getattr(source, "Sender", None)
        sender_alt = getattr(source, "SenderAlt", None) or getattr(info, "SenderAlt", None)
        recipient_alt = getattr(source, "RecipientAlt", None) or getattr(info, "RecipientAlt", None)

        if is_from_me:
            candidates = [recipient_alt, chat_obj]
        else:
            candidates = [sender_alt, sender_obj, chat_obj, recipient_alt]

        # 1. Buscar JID con número real (@s.whatsapp.net)
        for jid_obj in candidates:
            if jid_obj is None:
                continue
            server = str(getattr(jid_obj, "Server", "") or "").strip()
            user = clean_phone(str(getattr(jid_obj, "User", "") or ""))
            if user and server == "s.whatsapp.net":
                return user, f"{user}@s.whatsapp.net"

        # 2. Si viene como @lid, resolver el número real con get_pn_from_lid
        lid_obj = None
        for jid_obj in candidates:
            if jid_obj is None:
                continue
            server = str(getattr(jid_obj, "Server", "") or "").strip()
            user = clean_phone(str(getattr(jid_obj, "User", "") or ""))
            if user and server == "lid":
                lid_obj = jid_obj
                break

        if lid_obj is not None and hasattr(client, "get_pn_from_lid"):
            try:
                pn_jid = client.get_pn_from_lid(lid_obj)
                pn_user = clean_phone(str(getattr(pn_jid, "User", "") or ""))
                pn_server = str(getattr(pn_jid, "Server", "") or "").strip()
                if pn_user and pn_server in ("s.whatsapp.net", ""):
                    logger.info(
                        "[%s] LID %s@lid resuelto a teléfono real +%s",
                        self.session_id,
                        getattr(lid_obj, "User", ""),
                        pn_user,
                    )
                    return pn_user, f"{pn_user}@s.whatsapp.net"
            except Exception as exc:
                logger.debug("[%s] get_pn_from_lid no pudo resolver LID: %s", self.session_id, exc)

        # 3. Fallback: conservar el JID original (incluyendo @lid si aplica)
        for jid_obj in candidates:
            if jid_obj is None:
                continue
            server = str(getattr(jid_obj, "Server", "") or "").strip() or "s.whatsapp.net"
            user = clean_phone(str(getattr(jid_obj, "User", "") or ""))
            if user:
                return user, f"{user}@{server}"

        return None

    def _build_target_jid(self, target: str) -> Any:
        """Construye un JID de neonize respetando el servidor real (@s.whatsapp.net o @lid)."""
        raw = (target or "").strip()
        if "@" in raw:
            user_part, server_part = raw.split("@", 1)
            user = clean_phone(user_part)
            server = server_part.strip() or "s.whatsapp.net"
            return build_jid(user, server=server)
        return build_jid(clean_phone(raw), server="s.whatsapp.net")

    def resolve_lid_to_pn(self, jid_str: str) -> tuple[str, str] | None:
        """Intenta resolver un JID @lid existente a número de teléfono real (@s.whatsapp.net)."""
        if not jid_str or "@lid" not in jid_str or not self.is_connected():
            return None
        if not hasattr(self.client, "get_pn_from_lid"):
            return None
        try:
            lid_jid = self._build_target_jid(jid_str)
            pn_jid = self.client.get_pn_from_lid(lid_jid)
            pn_user = clean_phone(str(getattr(pn_jid, "User", "") or ""))
            pn_server = str(getattr(pn_jid, "Server", "") or "").strip()
            if pn_user and pn_server in ("s.whatsapp.net", ""):
                return pn_user, f"{pn_user}@s.whatsapp.net"
        except Exception:
            pass
        return None

    def _parse_message_event(self, client: Any, ev: Any) -> dict[str, Any] | None:
        info = getattr(ev, "Info", None)
        if info is None:
            return None

        source = getattr(info, "MessageSource", None)
        if source is None:
            return None

        chat_jid_obj = getattr(source, "Chat", None)
        sender_jid_obj = getattr(source, "Sender", None)
        chat_server = str(getattr(chat_jid_obj, "Server", "") or "")
        chat_user = str(getattr(chat_jid_obj, "User", "") or "")
        sender_server = str(getattr(sender_jid_obj, "Server", "") or "")
        sender_user = str(getattr(sender_jid_obj, "User", "") or "")
        is_group = bool(getattr(source, "IsGroup", False)) or chat_server == "g.us"

        # Ignorar grupos, estados (status@broadcast) y canales/newsletters para mantener CRM limpio
        if is_group or chat_user == "status" or chat_server in ("broadcast", "newsletter"):
            return None

        is_from_me = bool(getattr(source, "IsFromMe", False))
        wa_message_id = str(getattr(info, "ID", "") or "")
        push_name = str(getattr(info, "PushName", "") or "").strip() or None

        resolved = self._resolve_peer_identity(client, source, info, is_from_me)
        if resolved is None:
            return None
        phone, jid_str = resolved

        raw_chat_jid = f"{clean_phone(chat_user)}@{chat_server}" if (chat_user and chat_server) else jid_str
        raw_sender_jid = f"{clean_phone(sender_user)}@{sender_server}" if (sender_user and sender_server) else raw_chat_jid

        details = extract_message_details(getattr(ev, "Message", None))

        # Ignorar eventos de protocolo vacíos (receipts, reacciones vacías, key distribution)
        if not details["text"] and not details["has_media"]:
            return None

        logger.info(
            "[%s] Mensaje %s de %s (jid=%s, tipo=%s, texto=%r)",
            self.session_id,
            "saliente" if is_from_me else "entrante",
            phone,
            jid_str,
            details["message_type"],
            (details["text"] or "")[:60],
        )

        media_rel_path: str | None = None
        media_filename: str | None = details["filename"]
        media_mime: str | None = details["mime_type"]

        if details["has_media"]:
            if not has_enough_disk_space(min_free_mb=120):
                cleanup_disk_space(target_free_mb=220, max_used_percent=75.0)
            if has_enough_disk_space(min_free_mb=80):
                try:
                    raw_bytes = client.download_any(ev.Message)
                    if raw_bytes:
                        saved = save_raw_bytes(
                            session_id=self.session_id,
                            category="inbound",
                            data=raw_bytes,
                            filename=media_filename,
                            mime_type=media_mime,
                        )
                        media_rel_path = saved.rel_path
                        media_filename = saved.original_filename
                        media_mime = saved.mime_type
                except Exception as exc:
                    logger.warning("[%s] No se pudo descargar media entrante: %s", self.session_id, exc)
            else:
                logger.warning(
                    "[%s] Disco con poco espacio (<80MB); se omitió descarga de media entrante para proteger la BD.",
                    self.session_id,
                )

        # Timestamp del mensaje (segundos o milisegundos)
        raw_ts = getattr(info, "Timestamp", None)
        occurred_at = datetime.now(timezone.utc)
        if isinstance(raw_ts, (int, float)) and raw_ts > 0:
            ts_sec = raw_ts / 1000.0 if raw_ts > 1e12 else float(raw_ts)
            try:
                occurred_at = datetime.fromtimestamp(ts_sec, tz=timezone.utc)
            except Exception:
                pass

        return {
            "wa_message_id": wa_message_id,
            "phone": phone,
            "jid": jid_str,
            "raw_chat_jid": raw_chat_jid,
            "raw_sender_jid": raw_sender_jid,
            "profile_name": None if is_from_me else push_name,
            "is_from_me": is_from_me,
            "message_type": details["message_type"],
            "content": details["text"],
            "media_rel_path": media_rel_path,
            "media_filename": media_filename,
            "media_mime": media_mime,
            "occurred_at": occurred_at,
        }

    def _send_available_presence_sync(self, client: Any | None = None) -> None:
        """Envía presencia global AVAILABLE (requisito de WhatsApp para mostrar 'escribiendo...')."""
        target_client = client or self.client
        if target_client is None or not hasattr(target_client, "send_presence"):
            return
        avail = _resolve_enum_attr(Presence, "AVAILABLE", "PRESENCE_AVAILABLE")
        try:
            target_client.send_presence(avail if avail is not None else "available")
        except Exception as exc:
            logger.debug("[%s] No se pudo enviar presencia AVAILABLE: %s", self.session_id, exc)

    # --- Operaciones de envío thread-safe ---

    async def mark_read(self, message_id: str, chat_target: str, sender_target: str | None = None) -> None:
        """Envía confirmación de lectura (doble check azul) en WhatsApp para el mensaje recibido."""
        if not self.is_connected() or not message_id:
            return
        if not hasattr(self.client, "mark_read"):
            return

        chat_jid = self._build_target_jid(chat_target)
        sender_jid = self._build_target_jid(sender_target or chat_target)
        read_receipt = _resolve_enum_attr(ReceiptType, "READ", "RECEIPT_TYPE_READ")

        def _do_mark_read() -> None:
            if read_receipt is not None:
                self.client.mark_read(message_id, chat=chat_jid, sender=sender_jid, receipt=read_receipt)
            else:
                self.client.mark_read(message_id, chat=chat_jid, sender=sender_jid)

        try:
            await asyncio.to_thread(_do_mark_read)
            logger.info("[%s] Mensaje %s marcado como leído en WhatsApp (%s)", self.session_id, message_id, chat_target)
        except Exception as exc:
            logger.warning("[%s] No se pudo marcar como leído %s (%s): %s", self.session_id, message_id, chat_target, exc)

    async def send_typing(self, target: str, duration_sec: float, *, is_audio: bool = False) -> None:
        """Simula el estado 'escribiendo...' (o 'grabando audio...') durante duration_sec."""
        if not self.is_connected() or duration_sec <= 0:
            if duration_sec > 0:
                await asyncio.sleep(duration_sec)
            return

        composing = _resolve_enum_attr(ChatPresence, "CHAT_PRESENCE_COMPOSING", "COMPOSING")
        paused = _resolve_enum_attr(ChatPresence, "CHAT_PRESENCE_PAUSED", "PAUSED")
        if is_audio:
            media = _resolve_enum_attr(ChatPresenceMedia, "CHAT_PRESENCE_MEDIA_AUDIO", "AUDIO")
        else:
            media = _resolve_enum_attr(ChatPresenceMedia, "CHAT_PRESENCE_MEDIA_TEXT", "TEXT")

        if composing is None or media is None:
            logger.warning(
                "[%s] Enums de presencia no disponibles (ChatPresence=%s, ChatPresenceMedia=%s)",
                self.session_id,
                ChatPresence,
                ChatPresenceMedia,
            )
            await asyncio.sleep(duration_sec)
            return

        jid = self._build_target_jid(target)
        logger.info(
            "[%s] Simulando '%s' para %s durante %.1fs",
            self.session_id,
            "grabando audio..." if is_audio else "escribiendo...",
            target,
            duration_sec,
        )

        # WhatsApp exige presencia AVAILABLE activa para entregar el estado 'escribiendo...'
        await asyncio.to_thread(self._send_available_presence_sync)

        # Mantener vivo el indicador renovándolo cada 5 segundos si el delay es largo
        remaining = float(duration_sec)
        while remaining > 0 and self.is_connected():
            try:
                await asyncio.to_thread(self.client.send_chat_presence, jid, composing, media)
            except Exception as exc:
                logger.warning("[%s] Error enviando presencia COMPOSING a %s: %s", self.session_id, target, exc)
                break
            chunk = min(5.0, remaining)
            await asyncio.sleep(chunk)
            remaining -= chunk

        if remaining > 0:
            await asyncio.sleep(remaining)

        if paused is not None and self.is_connected():
            try:
                await asyncio.to_thread(self.client.send_chat_presence, jid, paused, media)
            except Exception as exc:
                logger.debug("[%s] Error enviando presencia PAUSED a %s: %s", self.session_id, target, exc)

    async def send_text(self, target: str, text: str) -> str | None:
        if not self.is_connected():
            raise RuntimeError(f"La sesión '{self.session_id}' no está conectada a WhatsApp.")

        jid = self._build_target_jid(target)
        logger.info("[%s] Enviando texto a %s", self.session_id, target)

        async with self._send_lock:
            resp = await asyncio.to_thread(self.client.send_message, jid, text)
            return str(getattr(resp, "ID", "") or "") or None

    async def send_media(
        self,
        target: str,
        file_path: Path,
        *,
        caption: str = "",
        mime_type: str = "",
        media_kind: str | None = None,
        original_filename: str | None = None,
    ) -> str | None:
        if not self.is_connected():
            raise RuntimeError(f"La sesión '{self.session_id}' no está conectada a WhatsApp.")

        if not file_path.exists():
            raise FileNotFoundError(f"Archivo multimedia no encontrado: {file_path}")

        jid = self._build_target_jid(target)
        kind = media_kind or detect_media_kind(mime_type, original_filename or file_path.name)
        filename = original_filename or file_path.name
        logger.info("[%s] Enviando media (%s: %s) a %s", self.session_id, kind, filename, target)

        async with self._send_lock:
            resp = await asyncio.to_thread(
                self._send_media_sync,
                jid,
                str(file_path),
                kind,
                caption,
                filename,
                mime_type,
            )
            return str(getattr(resp, "ID", "") or "") or None

    def _send_media_sync(
        self,
        jid: Any,
        file_path_str: str,
        kind: str,
        caption: str,
        filename: str,
        mime_type: str,
    ) -> Any:
        cap = caption or ""
        if kind == "image":
            return self.client.send_image(jid, file_path_str, caption=cap)
        if kind == "video":
            return self.client.send_video(jid, file_path_str, caption=cap)
        if kind == "audio":
            is_ptt = filename.lower().endswith((".ogg", ".opus")) or "ogg" in (mime_type or "").lower()
            resp = self.client.send_audio(jid, file_path_str, ptt=is_ptt)
            if cap:
                self.client.send_message(jid, cap)
            return resp
        # document (PDF, DOCX, XLSX, ZIP, etc.)
        return self.client.send_document(
            jid,
            file_path_str,
            caption=cap,
            filename=filename,
        )
