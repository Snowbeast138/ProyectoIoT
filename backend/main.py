"""Backend Práctica #3: MQTT <-> FastAPI <-> WebSocket + persistencia SQLite asíncrona + métricas.

Ejecutar:  uv run uvicorn main:app --host 0.0.0.0 --port 8000

Dependencias:  uv add fastapi "uvicorn[standard]" paho-mqtt sqlalchemy aiosqlite

Flujos
  Telemetría : ESP32 -> Mosquitto -> (hilo paho) -> cola -> event loop -> SQLite + WebSocket
  Control    : Dashboard -> WebSocket /ws/telemetria -> FastAPI -> MQTT (control) -> ESP32
               ESP32 -> MQTT (estado) -> FastAPI -> WebSocket (acuse + RTT del comando)
"""
from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import math
import statistics
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import paho.mqtt.client as mqtt
from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field, ValidationError
from sqlalchemy import BigInteger, DateTime, Float, Integer, String, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from collections import deque
calibracion: deque[float] = deque(maxlen=20)
offset_ms: float = 0.0

# ----------------------------- Configuración -----------------------------
MQTT_HOST = "localhost"
MQTT_PORT = 1883
NODE_SLUG = "esp32_edge_01"
TOPIC_TELEM = "ceti/iot/+/telemetria"
TOPIC_STATUS = "ceti/iot/+/status"
TOPIC_ESTADO = "ceti/iot/+/estado"
TOPIC_CONTROL = f"ceti/iot/{NODE_SLUG}/control"

DB_URL = "sqlite+aiosqlite:///./iot_practica3.db"
HISTORY_SIZE = 150
COMMAND_TIMEOUT_S = 5.0
EPOCH_MIN_MS = 1_500_000_000_000  # timestamps menores no son hora Unix real (ESP32 sin NTP)

BASE_DIR = Path(__file__).resolve().parent
log = logging.getLogger("iot-backend")
logging.basicConfig(level=logging.INFO)


# ----------------------------- Base de datos -----------------------------
class Base(DeclarativeBase):
    pass


class LecturaIoT(Base):
    """Un registro por cada mensaje de telemetría recibido."""

    __tablename__ = "lecturas_iot"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    node_id: Mapped[str] = mapped_column(String(64), index=True)
    sesion: Mapped[int] = mapped_column(Integer, index=True)          # una por prueba/medición
    intervalo_ms: Mapped[Optional[int]] = mapped_column(Integer)      # intervalo de envío configurado
    valor: Mapped[float] = mapped_column(Float)                       # sensor_value
    sequence_id: Mapped[int] = mapped_column(Integer)
    timestamp_ms: Mapped[Optional[int]] = mapped_column(BigInteger)   # t_envío (Unix ms)
    uptime_ms: Mapped[Optional[int]] = mapped_column(BigInteger)      # millis() del ESP32
    latencia: Mapped[Optional[float]] = mapped_column(Float)          # ms = t_recepción - t_envío
    temperatura: Mapped[Optional[float]] = mapped_column(Float)
    humedad: Mapped[Optional[float]] = mapped_column(Float)
    rssi: Mapped[Optional[int]] = mapped_column(Integer)
    fecha_registro: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )


engine = create_async_engine(DB_URL, echo=False)
Session = async_sessionmaker(engine, expire_on_commit=False)


# ----------------------------- Validación de payload -----------------------------
class Telemetria(BaseModel):
    node_id: str = "?"
    sensor_value: float
    sequence_id: int = Field(ge=0)
    timestamp_ms: int
    uptime_ms: Optional[int] = None
    interval_ms: Optional[int] = None
    temp_filtered: Optional[float] = None
    hum_filtered: Optional[float] = None
    gas_filtered: Optional[float] = None
    estado_temp: Optional[str] = None
    estado_gas: Optional[str] = None
    rssi: Optional[int] = None
    heap_free: Optional[int] = None


# ----------------------------- Métricas -----------------------------
def percentile(sorted_vals: list[float], p: float) -> float:
    """Percentil por rango más cercano (nearest-rank)."""
    k = max(1, math.ceil(p / 100 * len(sorted_vals)))
    return sorted_vals[k - 1]


def calcular_metricas(seqs: set[int] | list[int], lats: list[float]) -> dict[str, Any]:
    """P = (1 - recibidos / (seq_max - seq_min + 1)) * 100 ;  L = t_recepción - t_envío."""
    out: dict[str, Any] = {"recibidos": 0, "esperados": 0, "perdidos": 0, "perdida_pct": 0.0}
    unicos = set(seqs)
    if unicos:
        esperados = max(unicos) - min(unicos) + 1
        recibidos = len(unicos)
        out.update(
            recibidos=recibidos,
            esperados=esperados,
            perdidos=esperados - recibidos,
            perdida_pct=round((1 - recibidos / esperados) * 100, 3),
            seq_min=min(unicos),
            seq_max=max(unicos),
        )
    if lats:
        s = sorted(lats)
        out.update(
            lat_n=len(s),
            lat_media=round(statistics.fmean(s), 3),
            lat_mediana=round(statistics.median(s), 3),
            lat_p95=round(percentile(s, 95), 3),
            lat_min=round(s[0], 3),
            lat_max=round(s[-1], 3),
            lat_jitter=round(statistics.pstdev(s), 3) if len(s) > 1 else 0.0,
        )
    return out


class Prueba:
    """Medición en curso: se reinicia al cambiar el intervalo o al reiniciarse el ESP32."""

    def __init__(self, sesion: int, intervalo_ms: Optional[int]) -> None:
        self.sesion = sesion
        self.intervalo_ms = intervalo_ms
        self.seqs: set[int] = set()
        self.lats: list[float] = []
        self.last_uptime: Optional[int] = None

    def resumen(self) -> dict[str, Any]:
        m = calcular_metricas(self.seqs, self.lats)
        m.update(sesion=self.sesion, intervalo_ms=self.intervalo_ms)
        return m


# ----------------------------- Estado global -----------------------------
class ConnectionManager:
    def __init__(self) -> None:
        self.active: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.active.discard(ws)

    async def broadcast(self, message: dict[str, Any]) -> None:
        dead: list[WebSocket] = []
        for ws in list(self.active):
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
pending: dict[str, dict[str, Any]] = {}  # comandos esperando acuse
estado_actuador: dict[str, Any] = {"led": None, "interval_ms": None}
prueba: Prueba = Prueba(1, None)
mqtt_client: Optional[mqtt.Client] = None


# ----------------------------- MQTT (hilo propio de paho) -----------------------------
def make_mqtt_client(loop: asyncio.AbstractEventLoop) -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    def on_connect(c: mqtt.Client, _u: Any, _f: Any, rc: Any, _p: Any = None) -> None:
        log.info("MQTT conectado (rc=%s)", rc)
        c.subscribe([(TOPIC_TELEM, 0), (TOPIC_STATUS, 1), (TOPIC_ESTADO, 1)])

    def on_message(_c: mqtt.Client, _u: Any, msg: mqtt.MQTTMessage) -> None:
        # Las marcas de tiempo se toman AQUÍ, lo más cerca posible de la llegada del paquete
        t_rx_ms = time.time() * 1000
        t_rx_mono = time.perf_counter()
        try:
            data = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            log.warning("Payload inválido en %s", msg.topic)
            return
        if msg.topic.endswith("/telemetria"):
            kind = "telemetria"
        elif msg.topic.endswith("/estado"):
            kind = "ack"
        else:
            kind = "status"
        loop.call_soon_threadsafe(
            queue.put_nowait,
            {"type": kind, "data": data, "t_rx_ms": t_rx_ms, "t_rx_mono": t_rx_mono},
        )

    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    return client


# ----------------------------- Procesamiento (event loop) -----------------------------
async def guardar(row: LecturaIoT) -> None:
    async with Session() as s:
        s.add(row)
        await s.commit()


async def procesar_telemetria(raw: dict[str, Any], t_rx_ms: float) -> None:
    global prueba
    try:
        t = Telemetria.model_validate(raw)
    except ValidationError as e:
        log.warning("Telemetría rechazada: %s", e.errors()[0])
        return

    # ¿Nueva medición? (cambió el intervalo o el ESP32 se reinició)
    reinicio = prueba.last_uptime is not None and t.uptime_ms is not None and t.uptime_ms < prueba.last_uptime
    cambio_intervalo = (
        prueba.intervalo_ms is not None and t.interval_ms is not None and t.interval_ms != prueba.intervalo_ms
    )
    if reinicio or cambio_intervalo:
        prueba = Prueba(prueba.sesion + 1, t.interval_ms)
        log.info("Nueva sesión de medición #%s (intervalo=%s ms)", prueba.sesion, t.interval_ms)
    elif prueba.intervalo_ms is None:
        prueba.intervalo_ms = t.interval_ms
    prueba.last_uptime = t.uptime_ms

    latencia: Optional[float] = None
    if t.timestamp_ms >= EPOCH_MIN_MS:
        latencia = round(t_rx_ms - t.timestamp_ms + offset_ms, 3)

    if t.sequence_id not in prueba.seqs:  # un duplicado no cuenta como paquete nuevo
        prueba.seqs.add(t.sequence_id)
        if latencia is not None:
            prueba.lats.append(latencia)

    try:
        await guardar(
            LecturaIoT(
                node_id=t.node_id,
                sesion=prueba.sesion,
                intervalo_ms=t.interval_ms,
                valor=t.sensor_value,
                sequence_id=t.sequence_id,
                timestamp_ms=t.timestamp_ms,
                uptime_ms=t.uptime_ms,
                latencia=latencia,
                temperatura=t.temp_filtered,
                humedad=t.hum_filtered,
                rssi=t.rssi,
            )
        )
    except Exception:
        log.exception("Error guardando en SQLite")

    msg = {
        "type": "telemetria",
        "data": {**t.model_dump(), "latencia": latencia, "sesion": prueba.sesion},
        "metricas": prueba.resumen(),
    }
    history.append(msg)
    if not node_status.get(t.node_id):
        node_status[t.node_id] = True
        await manager.broadcast({"type": "status", "data": {"node_id": t.node_id, "online": True}})
    await manager.broadcast(msg)


async def procesar_ack(data: dict[str, Any], t_rx_mono: float, t_rx_ms: float) -> None:
    global offset_ms
    cid = data.get("command_id")
    info = pending.pop(cid, None) if cid else None
    rtt = round((t_rx_mono - info["t0"]) * 1000, 3) if info else None
    if info and data.get("t_esp_ms") is not None:
        calibracion.append(data["t_esp_ms"] - (info["t0_ms"] + t_rx_ms) / 2)
        offset_ms = statistics.median(calibracion)
        log.info("Desfase de reloj ESP32: %.1f ms (muestras=%d)", offset_ms, len(calibracion))
    if data.get("applied"):
        if data.get("action") == "led":
            estado_actuador["led"] = data.get("state")
        if data.get("interval_ms") is not None:
            estado_actuador["interval_ms"] = data.get("interval_ms")
    await manager.broadcast({"type": "ack", "data": {**data, "rtt_ms": rtt}})


async def dispatcher() -> None:
    while True:
        item = await queue.get()
        try:
            if item["type"] == "telemetria":
                await procesar_telemetria(item["data"], item["t_rx_ms"])
            elif item["type"] == "ack":
                await procesar_ack(item["data"], item["t_rx_mono"], item["t_rx_ms"])
            else:
                node = item["data"].get("node_id", "?")
                node_status[node] = bool(item["data"].get("online"))
                await manager.broadcast(item_publico(item))
        except Exception:
            log.exception("Error en el dispatcher")


def item_publico(item: dict[str, Any]) -> dict[str, Any]:
    return {"type": item["type"], "data": item["data"]}


# ----------------------------- Control (Web -> ESP32) -----------------------------
async def vencimiento(cid: str) -> None:
    await asyncio.sleep(COMMAND_TIMEOUT_S)
    if pending.pop(cid, None) is not None:
        await manager.broadcast({"type": "ack", "data": {"command_id": cid, "applied": False, "state": "VENCIDO"}})


async def enviar_comando(cmd: dict[str, Any]) -> dict[str, Any]:
    action = cmd.get("action")
    if action == "led" and cmd.get("state") in ("ON", "OFF"):
        payload = {"action": "led", "state": cmd["state"]}
    elif action == "set_interval" and isinstance(cmd.get("interval_ms"), int) and 50 <= cmd["interval_ms"] <= 60000:
        payload = {"action": "set_interval", "interval_ms": cmd["interval_ms"]}
    else:
        return {"type": "error", "data": {"detalle": f"Comando no válido: {cmd}"}}

    if mqtt_client is None or not mqtt_client.is_connected():
        return {"type": "error", "data": {"detalle": "Sin conexión con el broker MQTT"}}

    cid = uuid.uuid4().hex[:8]
    payload["command_id"] = cid
    pending[cid] = {"t0": time.perf_counter(), "t0_ms": time.time() * 1000, **payload}
    mqtt_client.publish(TOPIC_CONTROL, json.dumps(payload), qos=1)
    asyncio.create_task(vencimiento(cid))
    return {"type": "comando", "data": {**payload, "estado": "pendiente"}}


def reiniciar_metricas() -> dict[str, Any]:
    global prueba
    prueba = Prueba(prueba.sesion + 1, prueba.intervalo_ms)
    return {"type": "metricas", "metricas": prueba.resumen()}


# ----------------------------- App -----------------------------
@asynccontextmanager
async def lifespan(_app: FastAPI):
    global mqtt_client, prueba
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with Session() as s:
        ultima = (await s.execute(select(func.max(LecturaIoT.sesion)))).scalar()
    prueba = Prueba((ultima or 0) + 1, None)
    log.info("Base inicializada. Primera sesión de medición: #%s", prueba.sesion)

    loop = asyncio.get_running_loop()
    mqtt_client = make_mqtt_client(loop)
    mqtt_client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=30)
    mqtt_client.loop_start()
    task = asyncio.create_task(dispatcher())
    try:
        yield
    finally:
        task.cancel()
        mqtt_client.loop_stop()
        mqtt_client.disconnect()
        await engine.dispose()


app = FastAPI(title="Práctica 3 - IoT Full-Stack - CETI", lifespan=lifespan)


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(BASE_DIR / "static" / "index.html")


@app.get("/api/health")
async def health() -> JSONResponse:
    return JSONResponse(
        {
            "ok": True,
            "mqtt": bool(mqtt_client and mqtt_client.is_connected()),
            "clientes_ws": len(manager.active),
            "nodos": node_status,
            "sesion_actual": prueba.sesion,
        }
    )


@app.get("/api/v1/lecturas")
async def lecturas(limite: int = Query(100, ge=1, le=5000)) -> list[dict[str, Any]]:
    async with Session() as s:
        rows = (await s.execute(select(LecturaIoT).order_by(LecturaIoT.id.desc()).limit(limite))).scalars().all()
    return [
        {
            "id": r.id,
            "valor": r.valor,
            "sequence_id": r.sequence_id,
            "latencia": r.latencia,
            "sesion": r.sesion,
            "intervalo_ms": r.intervalo_ms,
            "fecha_registro": r.fecha_registro.isoformat(),
        }
        for r in rows
    ]


@app.get("/api/v1/pruebas")
async def pruebas() -> list[dict[str, Any]]:
    """Métricas por sesión de medición, calculadas desde la base de datos."""
    async with Session() as s:
        rows = (
            await s.execute(
                select(LecturaIoT.sesion, LecturaIoT.intervalo_ms, LecturaIoT.sequence_id, LecturaIoT.latencia).order_by(
                    LecturaIoT.id
                )
            )
        ).all()
    grupos: dict[int, dict[str, Any]] = {}
    for sesion, intervalo, seq, lat in rows:
        g = grupos.setdefault(sesion, {"intervalo_ms": intervalo, "seqs": set(), "lats": []})
        if seq not in g["seqs"]:
            g["seqs"].add(seq)
            if lat is not None:
                g["lats"].append(lat)
    return [
        {"sesion": k, "intervalo_ms": g["intervalo_ms"], **calcular_metricas(g["seqs"], g["lats"])}
        for k, g in sorted(grupos.items())
    ]


@app.get("/api/v1/export.csv")
async def export_csv() -> Response:
    async with Session() as s:
        rows = (await s.execute(select(LecturaIoT).order_by(LecturaIoT.id))).scalars().all()
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["id", "sesion", "intervalo_ms", "sequence_id", "valor", "timestamp_ms", "latencia_ms", "fecha_registro"])
    for r in rows:
        w.writerow([r.id, r.sesion, r.intervalo_ms, r.sequence_id, r.valor, r.timestamp_ms, r.latencia, r.fecha_registro.isoformat()])
    return Response(
        buf.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=lecturas_iot.csv"},
    )


@app.websocket("/ws/telemetria")
async def ws_telemetria(ws: WebSocket) -> None:
    await manager.connect(ws)
    try:
        await ws.send_json({"type": "history", "data": list(history), "metricas": prueba.resumen()})
        await ws.send_json({"type": "actuador", "data": estado_actuador})
        for node_id, online in node_status.items():
            await ws.send_json({"type": "status", "data": {"node_id": node_id, "online": online}})
        while True:
            raw = await ws.receive_text()
            try:
                cmd = json.loads(raw)
                if not isinstance(cmd, dict):
                    raise ValueError
            except ValueError:
                await ws.send_json({"type": "error", "data": {"detalle": "JSON inválido"}})
                continue
            if cmd.get("action") == "reset_metrics":
                await manager.broadcast(reiniciar_metricas())
                continue
            respuesta = await enviar_comando(cmd)
            if respuesta["type"] == "error":
                await ws.send_json(respuesta)
            else:
                await manager.broadcast(respuesta)
    except WebSocketDisconnect:
        manager.disconnect(ws)
