from __future__ import annotations

import base64
import io
import re
import unicodedata
from typing import Any

import segno


def normalize_text(text: str) -> str:
    """Normaliza texto eliminando tildes/diacríticos y convirtiendo a minúsculas."""
    if not text:
        return ""
    decomposed = unicodedata.normalize("NFD", text)
    without_accents = "".join(ch for ch in decomposed if unicodedata.category(ch) != "Mn")
    return " ".join(without_accents.lower().strip().split())


def clean_phone(raw: str) -> str:
    """Extrae únicamente los dígitos de un teléfono o JID."""
    if not raw:
        return ""
    # Si viene como JID tipo 573001234567:12@s.whatsapp.net -> tomar parte antes de : y @
    part = raw.split("@")[0].split(":")[0]
    return re.sub(r"\D+", "", part)


def qr_bytes_to_data_uri(data_qr: bytes | str) -> str:
    """Convierte el payload QR de neonize (texto crudo o bytes PNG) en un data URI PNG listo para <img>."""
    if isinstance(data_qr, bytes) and data_qr.startswith(b"\x89PNG"):
        b64 = base64.b64encode(data_qr).decode("ascii")
        return f"data:image/png;base64,{b64}"

    payload = data_qr.decode("utf-8", errors="ignore") if isinstance(data_qr, bytes) else str(data_qr)
    qr = segno.make_qr(payload)
    buf = io.BytesIO()
    qr.save(buf, kind="png", scale=7, border=2, dark="#0f172a", light="#ffffff")
    b64 = base64.b64encode(buf.getvalue()).decode("ascii")
    return f"data:image/png;base64,{b64}"


def extract_message_details(proto_msg: Any) -> dict[str, Any]:
    """Extrae texto, tipo de mensaje y metadatos multimedia de un protobuf Message de neonize."""
    result: dict[str, Any] = {
        "text": "",
        "message_type": "text",
        "has_media": False,
        "mime_type": None,
        "filename": None,
    }
    if proto_msg is None:
        return result

    # Desenvolver mensajes efímeros o viewOnce si vienen anidados
    try:
        if proto_msg.HasField("ephemeralMessage") and proto_msg.ephemeralMessage.HasField("message"):
            proto_msg = proto_msg.ephemeralMessage.message
        elif proto_msg.HasField("viewOnceMessage") and proto_msg.viewOnceMessage.HasField("message"):
            proto_msg = proto_msg.viewOnceMessage.message
        elif proto_msg.HasField("viewOnceMessageV2") and proto_msg.viewOnceMessageV2.HasField("message"):
            proto_msg = proto_msg.viewOnceMessageV2.message
    except Exception:
        pass

    try:
        if getattr(proto_msg, "conversation", ""):
            result["text"] = proto_msg.conversation
            return result
    except Exception:
        pass

    try:
        if proto_msg.HasField("extendedTextMessage"):
            result["text"] = proto_msg.extendedTextMessage.text or ""
            return result
    except Exception:
        pass

    media_fields = [
        ("imageMessage", "image", "imagen.jpg"),
        ("videoMessage", "video", "video.mp4"),
        ("audioMessage", "audio", "audio.ogg"),
        ("documentMessage", "document", "documento"),
        ("stickerMessage", "sticker", "sticker.webp"),
    ]
    for field_name, msg_type, default_name in media_fields:
        try:
            if proto_msg.HasField(field_name):
                sub = getattr(proto_msg, field_name)
                result["message_type"] = msg_type
                result["has_media"] = True
                result["text"] = getattr(sub, "caption", "") or ""
                result["mime_type"] = getattr(sub, "mimetype", None) or None
                result["filename"] = getattr(sub, "fileName", None) or default_name
                return result
        except Exception:
            continue

    # Document with caption wrapper
    try:
        if proto_msg.HasField("documentWithCaptionMessage"):
            inner = proto_msg.documentWithCaptionMessage.message
            if inner.HasField("documentMessage"):
                sub = inner.documentMessage
                result["message_type"] = "document"
                result["has_media"] = True
                result["text"] = getattr(sub, "caption", "") or ""
                result["mime_type"] = getattr(sub, "mimetype", None) or None
                result["filename"] = getattr(sub, "fileName", None) or "documento"
                return result
    except Exception:
        pass

    return result
