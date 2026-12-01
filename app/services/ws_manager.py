from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from typing import Any

from fastapi import WebSocket

logger = logging.getLogger(__name__)


class WebSocketManager:
    """Gestor de WebSockets con canales estrictamente aislados por session_id."""

    def __init__(self) -> None:
        self._global_clients: set[WebSocket] = set()
        self._session_clients: dict[str, set[WebSocket]] = defaultdict(set)
        self._lock = asyncio.Lock()

    async def connect_global(self, websocket: WebSocket) -> None:
        await websocket.accept()
        async with self._lock:
            self._global_clients.add(websocket)

    async def disconnect_global(self, websocket: WebSocket) -> None:
        async with self._lock:
            self._global_clients.discard(websocket)

    async def connect_session(self, session_id: str, websocket: WebSocket) -> None:
        await websocket.accept()
        async with self._lock:
            self._session_clients[session_id].add(websocket)

    async def disconnect_session(self, session_id: str, websocket: WebSocket) -> None:
        async with self._lock:
            if session_id in self._session_clients:
                self._session_clients[session_id].discard(websocket)
                if not self._session_clients[session_id]:
                    self._session_clients.pop(session_id, None)

    async def broadcast_global(self, event: str, payload: dict[str, Any]) -> None:
        message = {"event": event, "data": payload}
        async with self._lock:
            targets = list(self._global_clients)
        await self._send_many(targets, message, session_id=None)

    async def broadcast_session(self, session_id: str, event: str, payload: dict[str, Any]) -> None:
        message = {"event": event, "session_id": session_id, "data": payload}
        async with self._lock:
            targets = list(self._session_clients.get(session_id, set()))
        await self._send_many(targets, message, session_id=session_id)

    async def broadcast_session_and_global(self, session_id: str, event: str, payload: dict[str, Any]) -> None:
        await self.broadcast_global(event, payload)
        await self.broadcast_session(session_id, event, payload)

    async def _send_many(self, targets: list[WebSocket], message: dict[str, Any], session_id: str | None) -> None:
        if not targets:
            return
        dead: list[WebSocket] = []
        for ws in targets:
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        if dead:
            async with self._lock:
                for ws in dead:
                    if session_id is None:
                        self._global_clients.discard(ws)
                    elif session_id in self._session_clients:
                        self._session_clients[session_id].discard(ws)


ws_manager = WebSocketManager()
