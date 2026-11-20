"""Backend Práctica #2: puente MQTT -> FastAPI -> WebSocket.

Ejecutar:  uv run uvicorn main:app --host 0.0.0.0 --port 8000
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse

MQTT_HOST = "localhost"
MQTT_PORT = 1883
TOPIC_TELEM = "ceti/iot/+/telemetria"
TOPIC_STATUS = "ceti/iot/+/status"
HISTORY_SIZE = 100

BASE_DIR = Path(__file__).resolve().parent
log = logging.getLogger("iot-backend")
logging.basicConfig(level=logging.INFO)


class ConnectionManager:
    """Administra los clientes WebSocket conectados y difunde mensajes."""

    def __init__(self) -> None:
        self.active: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.active.discard(ws)

    async def broadcast(self, message: dict[str, Any]) -> None:
        dead: list[WebSocket] = []
        for ws in self.active:
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()
history: deque[dict[str, Any]] = deque(maxlen=HISTORY_SIZE)
node_status: dict[str, bool] = {}
queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()


def make_mqtt_client(loop: asyncio.AbstractEventLoop) -> mqtt.Client:
    """Cliente paho (hilo propio); entrega los mensajes al loop de asyncio."""
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    def on_connect(c: mqtt.Client, _u: Any, _f: Any, rc: Any, _p: Any = None) -> None:
        log.info("MQTT conectado (rc=%s)", rc)
        c.subscribe([(TOPIC_TELEM, 0), (TOPIC_STATUS, 1)])

    def on_message(_c: mqtt.Client, _u: Any, msg: mqtt.MQTTMessage) -> None:
        try:
            data = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            log.warning("Payload inválido en %s", msg.topic)
            return
        kind = "status" if msg.topic.endswith("/status") else "telemetria"
        loop.call_soon_threadsafe(queue.put_nowait, {"type": kind, "data": data})

    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    return client


async def dispatcher() -> None:
    """Consume la cola, guarda historial, marca nodos en línea y difunde por WebSocket."""
    while True:
        item = await queue.get()
        if item["type"] == "telemetria":
            data = item["data"]
            node = data.get("node_id", "?")
            history.append(data)
            if not node_status.get(node):
                node_status[node] = True
                await manager.broadcast({"type": "status", "data": {"node_id": node, "online": True}})
        else:
            node = item["data"].get("node_id", "?")
            node_status[node] = bool(item["data"].get("online"))
        await manager.broadcast(item)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()
    client = make_mqtt_client(loop)
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=30)
    client.loop_start()
    task = asyncio.create_task(dispatcher())
    try:
        yield
    finally:
        task.cancel()
        client.loop_stop()
        client.disconnect()


app = FastAPI(title="Middleware IoT - CETI", lifespan=lifespan)


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(BASE_DIR / "static" / "index.html")


@app.get("/api/health")
async def health() -> JSONResponse:
    return JSONResponse({"ok": True, "clientes_ws": len(manager.active), "nodos": node_status})


@app.get("/api/history")
async def get_history() -> list[dict[str, Any]]:
    return list(history)


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    await manager.connect(ws)
    try:
        await ws.send_json({"type": "history", "data": list(history)})
        for node_id, online in node_status.items():
            await ws.send_json({"type": "status", "data": {"node_id": node_id, "online": online}})
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(ws)