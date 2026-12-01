from __future__ import annotations

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.services.ws_manager import ws_manager

router = APIRouter(tags=["websockets"])


@router.websocket("/ws/sessions")
async def ws_global_sessions(websocket: WebSocket):
    """Canal global de estado de sesiones y códigos QR en tiempo real."""
    await ws_manager.connect_global(websocket)
    try:
        while True:
            text = await websocket.receive_text()
            if text == "ping":
                await websocket.send_json({"event": "pong"})
    except WebSocketDisconnect:
        await ws_manager.disconnect_global(websocket)
    except Exception:
        await ws_manager.disconnect_global(websocket)


@router.websocket("/ws/sessions/{session_id}")
async def ws_session_stream(websocket: WebSocket, session_id: str):
    """Canal WebSocket estrictamente aislado para Chat en Vivo y Remarketing de una sesión."""
    await ws_manager.connect_session(session_id, websocket)
    try:
        while True:
            text = await websocket.receive_text()
            if text == "ping":
                await websocket.send_json({"event": "pong"})
    except WebSocketDisconnect:
        await ws_manager.disconnect_session(session_id, websocket)
    except Exception:
        await ws_manager.disconnect_session(session_id, websocket)
