"""Backend Práctica #6: MQTT <-> FastAPI <-> WebSocket + SQLite + Random Forest + Alertas Telegram Asíncronas.

Ejecutar:
    uv run uvicorn main:app --host 0.0.0.0 --port 8000

Dependencias adicionales para Práctica 6:
    uv add httpx python-dotenv joblib pandas scikit-learn

Flujos
  Telemetría : ESP32 -> Mosquitto -> (hilo paho) -> cola -> event loop -> SQLite + Inferencia RF + WebSocket
  Alertas    : Si RF predice 2 (Crítico) y pasó ALERT_COOLDOWN_SEG -> httpx.AsyncClient -> Telegram Bot API + CSV
  Aviso temp : Si temp_filtered > TEMP_AVISO_UMBRAL y pasó TEMP_COOLDOWN_SEG -> mensaje aparte a Telegram (sin RF, sin CSV)
  Control    : Dashboard -> WebSocket /ws/telemetria -> FastAPI -> MQTT (control) -> ESP32
"""
from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import math
import os
import statistics
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import httpx
import joblib
import paho.mqtt.client as mqtt
import pandas as pd
from dotenv import load_dotenv
from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field, ValidationError
from sqlalchemy import BigInteger, DateTime, Float, Integer, String, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# ----------------------------- Variables de entorno (.env) -----------------------------
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
ALERT_COOLDOWN_SEG = float(os.getenv("ALERT_COOLDOWN_SEG", "5"))
# Aviso de temperatura (independiente del Random Forest): mensaje aparte en Telegram
TEMP_AVISO_UMBRAL = float(os.getenv("TEMP_AVISO_UMBRAL", "28.5"))
TEMP_COOLDOWN_SEG = float(os.getenv("TEMP_COOLDOWN_SEG", "300"))
RF_MODEL_PATH = Path(os.getenv("RF_MODEL_PATH", str(BASE_DIR / "modelo_random_forest_iot.pkl")))
BITACORA_CSV_PATH = BASE_DIR / "bitacora_alertas_latencia.csv"

RF_FEATURES = ["gas_raw", "temperatura", "humedad", "wifi_rssi", "delta_t_ms", "intervalo_ms"]
RF_CLASES = {0: "Normal", 1: "Advertencia", 2: "Crítico"}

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

log = logging.getLogger("iot-backend")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)


# ----------------------------- Base de datos -----------------------------
class Base(DeclarativeBase):
    pass


class LecturaIoT(Base):
    """Un registro por cada mensaje de telemetría recibido."""

    __tablename__ = "lecturas_iot"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    node_id: Mapped[str] = mapped_column(String(64), index=True)
    sesion: Mapped[int] = mapped_column(Integer, index=True)
    intervalo_ms: Mapped[Optional[int]] = mapped_column(Integer)
    valor: Mapped[float] = mapped_column(Float)
    sequence_id: Mapped[int] = mapped_column(Integer)
    timestamp_ms: Mapped[Optional[int]] = mapped_column(BigInteger)
    uptime_ms: Mapped[Optional[int]] = mapped_column(BigInteger)
    latencia: Mapped[Optional[float]] = mapped_column(Float)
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
        self.last_rx_ms: Optional[float] = None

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
pending: dict[str, dict[str, Any]] = {}
estado_actuador: dict[str, Any] = {"led": None, "interval_ms": None}
prueba: Prueba = Prueba(1, None)
mqtt_client: Optional[mqtt.Client] = None

# Estado de IA y Alertas Móviles
rf_model: Any = None
http_client: Optional[httpx.AsyncClient] = None
ultimo_disparo_alerta_mono: float = 0.0
contador_alertas: int = 0
ultimo_aviso_temp_mono: Optional[float] = None
contador_avisos_temp: int = 0


# ----------------------------- IA (Random Forest) & Telegram -----------------------------
def _inferir_rf_sync(features_dict: dict[str, float]) -> tuple[int, dict[str, float], float]:
    """Ejecuta inferencia Random Forest (llamado vía asyncio.to_thread para no bloquear el Event Loop)."""
    t0 = time.perf_counter()
    entrada = pd.DataFrame([{k: features_dict[k] for k in RF_FEATURES}])
    clase = int(rf_model.predict(entrada)[0])
    probs = rf_model.predict_proba(entrada)[0]
    lat_inf_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    prob_dict = {
        "Normal": round(float(probs[0]), 4),
        "Advertencia": round(float(probs[1]), 4),
        "Crítico": round(float(probs[2]), 4),
    }
    return clase, prob_dict, lat_inf_ms


def _registrar_alerta_csv(registro: dict[str, Any]) -> None:
    archivo_nuevo = not BITACORA_CSV_PATH.exists()
    campos = [
        "alerta_num",
        "timestamp_utc",
        "node_id",
        "sesion",
        "sequence_id",
        "gas_raw",
        "temperatura",
        "humedad",
        "wifi_rssi",
        "delta_t_ms",
        "intervalo_ms",
        "prob_critico",
        "latencia_esp32_ms",
        "latencia_inferencia_ms",
        "latencia_telegram_ms",
        "latencia_e2e_ms",
        "http_status",
        "enviado_ok",
    ]
    with BITACORA_CSV_PATH.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=campos)
        if archivo_nuevo:
            w.writeheader()
        w.writerow(registro)


async def enviar_alerta_telegram(
    *,
    alerta_num: int,
    node_id: str,
    sesion: int,
    sequence_id: int,
    features: dict[str, float],
    probs: dict[str, float],
    latencia_esp32_ms: Optional[float],
    latencia_inf_ms: float,
) -> None:
    """Envía alerta HTML a Telegram de forma estrictamente asíncrona y registra latencia end-to-end."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID or http_client is None:
        log.warning("Alerta #%d omitida: configura TELEGRAM_BOT_TOKEN y TELEGRAM_CHAT_ID en .env", alerta_num)
        return

    ahora_utc = datetime.now(timezone.utc)
    ts_str = ahora_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
    lat_esp_val = latencia_esp32_ms if latencia_esp32_ms is not None else 0.0

    mensaje_html = (
        f"🚨 <b>ALERTA CRÍTICA DE GAS IoT — #{alerta_num}</b> 🚨\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📡 <b>Nodo:</b> <code>{node_id}</code> (Sesión #{sesion})\n"
        f"🔢 <b>Secuencia:</b> <code>#{sequence_id}</code>\n"
        f"🕒 <b>Marca de tiempo:</b> {ts_str}\n\n"
        f"• <b>Gas (MQ135):</b> <code>{features['gas_raw']:.1f} ADC</code>\n"
        f"• <b>Temperatura:</b> <code>{features['temperatura']:.2f} °C</code>\n"
        f"• <b>Humedad:</b> <code>{features['humedad']:.1f} %</code>\n"
    )

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": mensaje_html,
        "parse_mode": "HTML",
    }

    t_tg0 = time.perf_counter()
    http_status = 0
    enviado_ok = False
    try:
        resp = await http_client.post(url, json=payload, timeout=10.0)
        http_status = resp.status_code
        enviado_ok = resp.status_code == 200
        if not enviado_ok:
            log.error("Telegram rechazó la alerta #%d (HTTP %s): %s", alerta_num, http_status, resp.text)
    except Exception as exc:
        log.error("Error enviando alerta #%d a Telegram: %s", alerta_num, exc)

    latencia_tg_ms = round((time.perf_counter() - t_tg0) * 1000.0, 3)
    latencia_e2e_ms = round(lat_esp_val + latencia_inf_ms + latencia_tg_ms, 3)

    registro = {
        "alerta_num": alerta_num,
        "timestamp_utc": ahora_utc.isoformat(),
        "node_id": node_id,
        "sesion": sesion,
        "sequence_id": sequence_id,
        "gas_raw": round(features["gas_raw"], 2),
        "temperatura": round(features["temperatura"], 2),
        "humedad": round(features["humedad"], 2),
        "wifi_rssi": int(features["wifi_rssi"]),
        "delta_t_ms": round(features["delta_t_ms"], 3),
        "intervalo_ms": int(features["intervalo_ms"]),
        "prob_critico": probs["Crítico"],
        "latencia_esp32_ms": round(lat_esp_val, 3),
        "latencia_inferencia_ms": latencia_inf_ms,
        "latencia_telegram_ms": latencia_tg_ms,
        "latencia_e2e_ms": latencia_e2e_ms,
        "http_status": http_status,
        "enviado_ok": enviado_ok,
    }
    await asyncio.to_thread(_registrar_alerta_csv, registro)

    log.info(
        "[ALERTA #%d] seq=%d | gas=%.1f | temp=%.2f°C | ESP32=%.1fms + RF=%.1fms + TG=%.1fms => E2E=%.1fms | ok=%s",
        alerta_num,
        sequence_id,
        features["gas_raw"],
        features["temperatura"],
        lat_esp_val,
        latencia_inf_ms,
        latencia_tg_ms,
        latencia_e2e_ms,
        enviado_ok,
    )
    await manager.broadcast({"type": "alerta_movil", "data": registro})


async def enviar_aviso_temperatura(
    *,
    aviso_num: int,
    node_id: str,
    sesion: int,
    sequence_id: int,
    temperatura: float,
    humedad: Optional[float],
    gas_raw: float,
) -> None:
    """Aviso de temperatura alta por Telegram. No usa el RF ni escribe en la bitácora de alertas críticas."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID or http_client is None:
        log.warning("Aviso de temperatura #%d omitido: configura TELEGRAM_BOT_TOKEN y TELEGRAM_CHAT_ID en .env", aviso_num)
        return

    ts_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    hum_txt = f"{humedad:.1f} %" if humedad is not None else "N/D"
    mensaje_html = (
        f"🌡️ <b>ALERTA CRÍTICA TEMPERATURA IoT — #{aviso_num}</b> 🌡️\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📡 <b>Nodo:</b> <code>{node_id}</code> (Sesión #{sesion})\n"
        f"🔢 <b>Secuencia:</b> <code>#{sequence_id}</code>\n"
        f"🕒 <b>Marca de tiempo:</b> {ts_str}\n\n"
        f"• <b>Temperatura:</b> <code>{temperatura:.2f} °C</code> (umbral: {TEMP_AVISO_UMBRAL:.1f} °C)\n"
        f"• <b>Humedad:</b> <code>{hum_txt}</code>\n"
        f"• <b>Gas (MQ135):</b> <code>{gas_raw:.1f} ADC</code>\n\n"
    )
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": mensaje_html, "parse_mode": "HTML"}
    try:
        resp = await http_client.post(url, json=payload, timeout=10.0)
        if resp.status_code != 200:
            log.error("Telegram rechazó el aviso de temperatura #%d (HTTP %s): %s", aviso_num, resp.status_code, resp.text)
        else:
            log.info("[AVISO TEMP #%d] %.2f°C > %.1f°C enviado a Telegram", aviso_num, temperatura, TEMP_AVISO_UMBRAL)
    except Exception as exc:
        log.error("Error enviando aviso de temperatura #%d a Telegram: %s", aviso_num, exc)


# ----------------------------- MQTT (hilo propio de paho) -----------------------------
def make_mqtt_client(loop: asyncio.AbstractEventLoop) -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    def on_connect(c: mqtt.Client, _u: Any, _f: Any, rc: Any, _p: Any = None) -> None:
        log.info("MQTT conectado (rc=%s)", rc)
        c.subscribe([(TOPIC_TELEM, 0), (TOPIC_STATUS, 1), (TOPIC_ESTADO, 1)])

    def on_message(_c: mqtt.Client, _u: Any, msg: mqtt.MQTTMessage) -> None:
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
    global prueba, ultimo_disparo_alerta_mono, contador_alertas
    global ultimo_aviso_temp_mono, contador_avisos_temp
    try:
        t = Telemetria.model_validate(raw)
    except ValidationError as e:
        log.warning("Telemetría rechazada: %s", e.errors()[0])
        return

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

    # Cálculo de delta_t_ms respecto al paquete anterior de la misma sesión
    intervalo_cfg = float(t.interval_ms or prueba.intervalo_ms or 1000)
    if prueba.last_rx_ms is not None:
        delta_t_ms = round(max(0.0, t_rx_ms - prueba.last_rx_ms), 3)
    else:
        delta_t_ms = intervalo_cfg
    prueba.last_rx_ms = t_rx_ms

    latencia: Optional[float] = None
    if t.timestamp_ms >= EPOCH_MIN_MS:
        latencia = round(t_rx_ms - t.timestamp_ms + offset_ms, 3)

    if t.sequence_id not in prueba.seqs:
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

    # Inferencia en tiempo real con Random Forest (no bloqueante)
    rf_info: Optional[dict[str, Any]] = None
    if rf_model is not None:
        features = {
            "gas_raw": float(t.sensor_value),
            "temperatura": float(t.temp_filtered) if t.temp_filtered is not None else 25.0,
            "humedad": float(t.hum_filtered) if t.hum_filtered is not None else 50.0,
            #"latencia_ms": float(latencia) if latencia is not None else 20.0,
            "wifi_rssi": float(t.rssi) if t.rssi is not None else -50.0,
            "delta_t_ms": float(delta_t_ms),
            "intervalo_ms": intervalo_cfg,
        }
        try:
            clase, probs, lat_inf_ms = await asyncio.to_thread(_inferir_rf_sync, features)
            rf_info = {
                "estado_codigo": clase,
                "estado_etiqueta": RF_CLASES[clase],
                "probabilidades": probs,
                "latencia_inferencia_ms": lat_inf_ms,
            }
            # Disparo exclusivo cuando el Random Forest predice 2 (Crítico) + Cooldown
            if clase == 2:
                ahora_mono = time.perf_counter()
                if (ahora_mono - ultimo_disparo_alerta_mono) >= ALERT_COOLDOWN_SEG:
                    ultimo_disparo_alerta_mono = ahora_mono
                    contador_alertas += 1
                    asyncio.create_task(
                        enviar_alerta_telegram(
                            alerta_num=contador_alertas,
                            node_id=t.node_id,
                            sesion=prueba.sesion,
                            sequence_id=t.sequence_id,
                            features=features,
                            probs=probs,
                            latencia_esp32_ms=latencia,
                            latencia_inf_ms=lat_inf_ms,
                        )
                    )
        except Exception:
            log.exception("Error ejecutando inferencia Random Forest")

    # Aviso de temperatura (independiente del RF): solo si supera el umbral y pasó el cooldown
    if t.temp_filtered is not None and t.temp_filtered > TEMP_AVISO_UMBRAL:
        ahora_mono = time.perf_counter()
        if ultimo_aviso_temp_mono is None or (ahora_mono - ultimo_aviso_temp_mono) >= TEMP_COOLDOWN_SEG:
            ultimo_aviso_temp_mono = ahora_mono
            contador_avisos_temp += 1
            asyncio.create_task(
                enviar_aviso_temperatura(
                    aviso_num=contador_avisos_temp,
                    node_id=t.node_id,
                    sesion=prueba.sesion,
                    sequence_id=t.sequence_id,
                    temperatura=float(t.temp_filtered),
                    humedad=float(t.hum_filtered) if t.hum_filtered is not None else None,
                    gas_raw=float(t.sensor_value),
                )
            )

    msg = {
        "type": "telemetria",
        "data": {**t.model_dump(), "latencia": latencia, "delta_t_ms": delta_t_ms, "sesion": prueba.sesion, "rf": rf_info},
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
    global mqtt_client, prueba, rf_model, http_client
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with Session() as s:
        ultima = (await s.execute(select(func.max(LecturaIoT.sesion)))).scalar()
    prueba = Prueba((ultima or 0) + 1, None)
    log.info("Base inicializada. Primera sesión de medición: #%s", prueba.sesion)

    if RF_MODEL_PATH.exists():
        rf_model = joblib.load(RF_MODEL_PATH)
        log.info("Modelo Random Forest cargado desde %s", RF_MODEL_PATH)
    else:
        log.warning("No se encontró %s; la inferencia RF y alertas estarán desactivadas", RF_MODEL_PATH)

    http_client = httpx.AsyncClient()
    log.info(
        "Canal Telegram: %s | Cooldown: %.1f s",
        "CONFIGURADO" if (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID) else "SIN CREDENCIALES (.env)",
        ALERT_COOLDOWN_SEG,
    )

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
        await http_client.aclose()
        await engine.dispose()


app = FastAPI(title="Práctica 6 - IoT + Random Forest + Alertas Telegram - CETI", lifespan=lifespan)


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(BASE_DIR / "static" / "index.html")


@app.get("/api/health")
async def health() -> JSONResponse:
    return JSONResponse(
        {
            "ok": True,
            "mqtt": bool(mqtt_client and mqtt_client.is_connected()),
            "rf_cargado": rf_model is not None,
            "telegram_configurado": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
            "cooldown_seg": ALERT_COOLDOWN_SEG,
            "alertas_enviadas": contador_alertas,
            "avisos_temperatura": contador_avisos_temp,
            "clientes_ws": len(manager.active),
            "nodos": node_status,
            "sesion_actual": prueba.sesion,
        }
    )


@app.get("/api/v1/alertas/metricas")
async def alertas_metricas() -> JSONResponse:
    """Calcula media, mediana y P95 de latencia end-to-end desde bitacora_alertas_latencia.csv."""
    if not BITACORA_CSV_PATH.exists():
        return JSONResponse({"total_alertas": 0, "mensaje": "Aún no hay alertas registradas."})
    lats_e2e: list[float] = []
    lats_tg: list[float] = []
    with BITACORA_CSV_PATH.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("enviado_ok") == "True":
                lats_e2e.append(float(row["latencia_e2e_ms"]))
                lats_tg.append(float(row["latencia_telegram_ms"]))
    if not lats_e2e:
        return JSONResponse({"total_alertas": 0, "mensaje": "No hay alertas exitosas registradas."})
    s_e2e = sorted(lats_e2e)
    s_tg = sorted(lats_tg)
    return JSONResponse(
        {
            "total_alertas_ok": len(s_e2e),
            "e2e_media_ms": round(statistics.fmean(s_e2e), 3),
            "e2e_mediana_ms": round(statistics.median(s_e2e), 3),
            "e2e_p95_ms": round(percentile(s_e2e, 95), 3),
            "e2e_min_ms": round(s_e2e[0], 3),
            "e2e_max_ms": round(s_e2e[-1], 3),
            "telegram_media_ms": round(statistics.fmean(s_tg), 3),
            "telegram_mediana_ms": round(statistics.median(s_tg), 3),
            "telegram_p95_ms": round(percentile(s_tg, 95), 3),
        }
    )


@app.get("/api/v1/alertas.csv")
async def export_alertas_csv() -> Response:
    if not BITACORA_CSV_PATH.exists():
        return Response("Sin alertas registradas aún\n", media_type="text/plain", status_code=404)
    return FileResponse(BITACORA_CSV_PATH, media_type="text/csv", filename="bitacora_alertas_latencia.csv")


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
