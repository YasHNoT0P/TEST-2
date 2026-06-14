"""
backend/websocket_manager.py
============================
Thread-safe WebSocket connection pool.
Manages all connected dashboard clients and fan-out broadcasts.
"""

import asyncio
import json
import logging
from typing import Any
from fastapi import WebSocket

log = logging.getLogger("ws_manager")


class ConnectionManager:
    """
    Manages the pool of connected WebSocket clients.

    Design decisions:
      - Uses a set for O(1) add/remove
      - Broadcasts are concurrent (asyncio.gather) not sequential
      - Dead connections are silently pruned on send failure
    """

    def __init__(self):
        self.active_connections: set[WebSocket] = set()
        self._lock = asyncio.Lock()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        async with self._lock:
            self.active_connections.add(websocket)
        log.info(f"Client connected. Total clients: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        self.active_connections.discard(websocket)
        log.info(f"Client disconnected. Total clients: {len(self.active_connections)}")

    async def broadcast(self, data: Any):
        """
        Fan-out data to all connected clients concurrently.
        Automatically removes stale connections on failure.
        """
        if not self.active_connections:
            return

        payload = json.dumps(data, default=str)
        dead: list[WebSocket] = []

        results = await asyncio.gather(
            *[self._safe_send(ws, payload) for ws in self.active_connections],
            return_exceptions=True,
        )

        for ws, result in zip(list(self.active_connections), results):
            if isinstance(result, Exception):
                dead.append(ws)

        for ws in dead:
            self.disconnect(ws)

    async def _safe_send(self, websocket: WebSocket, payload: str):
        try:
            await websocket.send_text(payload)
        except Exception as e:
            log.debug(f"Failed to send to client: {e}")
            raise
