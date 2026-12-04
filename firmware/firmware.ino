/*
 * Práctica #3 - Sistema IoT Full-Stack Bidireccional, Persistencia y Métricas
 * ESP32 -> MQTT (Mosquitto) -> FastAPI -> SQLite + WebSocket -> Dashboard
 * Dashboard -> WebSocket -> FastAPI -> MQTT -> ESP32 (LED / intervalo de envío)
 *
 * Continúa la Práctica #2 (DHT11 + MQ135, filtro de promedio móvil, umbrales)
 * y agrega:
 *   - Payload con sensor_value, sequence_id y timestamp_ms (obligatorios)
 *   - Suscripción al tópico de control + callback MQTT (LED y cambio de intervalo)
 *   - Acuse de cada comando por el tópico de estado (con command_id)
 *   - Intervalo de publicación configurable (100 / 500 / 1000 ms) para las pruebas
 *
 * Integrantes:
 *  - Guillermo Isaac Vallin Cueva
 *  - Claudio Maximiliano Guzmán Durán
 *
 * Librerías: PubSubClient, ArduinoJson (v6/v7), DHT sensor library (Adafruit)
 */

#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <DHT.h>
#include <sys/time.h>
#include <time.h>

// ---------------------- RED Y BROKER (CAMBIAR) ----------------------
const char* WIFI_SSID = "INFINITUMC8BF";
const char* WIFI_PASS = "Hz29xZuStT";
const char* MQTT_HOST = "192.168.1.78";   // IP de la PC donde corre Mosquitto
const uint16_t MQTT_PORT = 1883;

const char* NODE_ID       = "ESP32_EDGE_01";
const char* TOPIC_TELEM   = "ceti/iot/esp32_edge_01/telemetria";
const char* TOPIC_STATUS  = "ceti/iot/esp32_edge_01/status";
const char* TOPIC_CONTROL = "ceti/iot/esp32_edge_01/control";   // Web -> ESP32
const char* TOPIC_ESTADO  = "ceti/iot/esp32_edge_01/estado";    // ESP32 -> Web (acuse)

// ---------------------- PINES ----------------------
#define DHTPIN 4
#define DHTTYPE DHT11
#define MQ135_PIN 34
#define LED_PIN 13

DHT dht(DHTPIN, DHTTYPE);

// ---------------------- UMBRALES ----------------------
#define UMBRAL_TEMP   28.5
#define UMBRAL_GAS    2200

// ---------------------- FILTRO PROMEDIO MÓVIL ----------------------
#define WINDOW_SIZE 10

struct MediaMovil {
  float buf[WINDOW_SIZE];
  int idx = 0;
  int n = 0;
  float add(float v) {
    buf[idx] = v;
    idx = (idx + 1) % WINDOW_SIZE;
    if (n < WINDOW_SIZE) n++;
    float s = 0;
    for (int i = 0; i < n; i++) s += buf[i];
    return s / n;
  }
};

MediaMovil fTemp, fHum, fGas;

// ---------------------- TEMPORIZACIÓN ----------------------
// El DHT11 NO se puede leer más rápido que ~1 Hz, así que se lee cada 2 s y se
// reutiliza el último valor; el MQ135 (ADC) sí se lee en cada publicación.
const unsigned long DHT_INTERVAL_MS       = 2000;
const unsigned long RECONNECT_INTERVAL_MS = 5000;
unsigned long publishIntervalMs = 1000;     // cambiable por MQTT: 100 / 500 / 1000
unsigned long lastDhtRead   = 0;
unsigned long lastPublish   = 0;
unsigned long prevReconnect = 0;
unsigned long sequenceId    = 0;            // sequence_id: contador global de mensajes

// Últimos valores del DHT11
bool  dhtListo = false;
float tempRaw = 0, humRaw = 0, tempFilt = 0, humFilt = 0;

bool ledOn = false;

WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

float r2(float x) { return round(x * 100.0) / 100.0; }

// Tiempo Unix en ms (requiere NTP). Devuelve false si todavía no hay hora válida.
bool epochMs(int64_t &out) {
  struct timeval tv;
  gettimeofday(&tv, nullptr);
  if (tv.tv_sec < 1700000000) return false;
  out = (int64_t)tv.tv_sec * 1000LL + tv.tv_usec / 1000;
  return true;
}

// ---------------------- ACUSE DE COMANDO ----------------------
void publicarEstado(const char* action, const char* state, bool applied, const char* commandId) {
  StaticJsonDocument<320> doc;               // antes: 256
  doc["node_id"]     = NODE_ID;
  doc["action"]      = action;
  doc["state"]       = state;
  doc["applied"]     = applied;
  doc["command_id"]  = commandId;
  doc["interval_ms"] = publishIntervalMs;
  doc["uptime_ms"]   = millis();

  int64_t ms;                                // NUEVO: hora de la ESP32 al responder
  if (epochMs(ms)) doc["t_esp_ms"] = ms;

  char out[320];                             // antes: 256
  size_t n = serializeJson(doc, out, sizeof(out));
  mqtt.publish(TOPIC_ESTADO, (const uint8_t*)out, n, false);
}

// ---------------------- CALLBACK MQTT (Web -> ESP32) ----------------------
// Comandos aceptados (JSON):
//   {"action":"led","state":"ON"|"OFF","command_id":"abc123"}
//   {"action":"set_interval","interval_ms":100|500|1000,"command_id":"abc123"}
void onMqttMessage(char* topic, byte* payload, unsigned int length) {
  StaticJsonDocument<256> cmd;
  if (deserializeJson(cmd, payload, length)) {
    Serial.println("{\"error\":\"comando JSON invalido\"}");
    return;
  }

  // Se copian los textos ANTES de publicar: PubSubClient reutiliza el mismo
  // buffer para recibir y publicar, y pisaría el command_id.
  char action[24], state[16], commandId[24];
  strlcpy(action,    cmd["action"]     | "", sizeof(action));
  strlcpy(state,     cmd["state"]      | "", sizeof(state));
  strlcpy(commandId, cmd["command_id"] | "", sizeof(commandId));
  long intervalo = cmd["interval_ms"] | 0;

  bool applied = false;

  if (strcmp(action, "led") == 0) {
    if (strcmp(state, "ON") == 0)       { ledOn = true;  digitalWrite(LED_PIN, HIGH); applied = true; }
    else if (strcmp(state, "OFF") == 0) { ledOn = false; digitalWrite(LED_PIN, LOW);  applied = true; }
    publicarEstado("led", ledOn ? "ON" : "OFF", applied, commandId);
  } else if (strcmp(action, "set_interval") == 0) {
    if (intervalo >= 50 && intervalo <= 60000) {
      publishIntervalMs = (unsigned long)intervalo;
      applied = true;
    }
    publicarEstado("set_interval", applied ? "OK" : "RECHAZADO", applied, commandId);
  } else {
    publicarEstado(action, "DESCONOCIDO", false, commandId);
  }

  Serial.printf("[CMD] action=%s state=%s interval=%ld applied=%d id=%s\n",
                action, state, intervalo, applied, commandId);
}

// ---------------------- WIFI / MQTT ----------------------
void connectWiFi() {
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  Serial.print("Conectando a WiFi");
  unsigned long t0 = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - t0 < 15000) {
    delay(250);
    Serial.print(".");
  }
  Serial.println();
  if (WiFi.status() == WL_CONNECTED) {
    Serial.print("IP: ");
    Serial.println(WiFi.localIP());
    // Hora real (UTC) para calcular la latencia end-to-end contra el reloj de la PC
    configTime(0, 0, "pool.ntp.org", "time.google.com");
  }
}

void reconnectMqtt() {
  if (mqtt.connected()) return;
  if (millis() - prevReconnect < RECONNECT_INTERVAL_MS) return;
  prevReconnect = millis();

  if (WiFi.status() != WL_CONNECTED) {
    connectWiFi();
    return;
  }
  Serial.print("Conectando a MQTT... ");
  if (mqtt.connect(NODE_ID, nullptr, nullptr, TOPIC_STATUS, 1, true,
                   "{\"node_id\":\"ESP32_EDGE_01\",\"online\":false}")) {
    Serial.println("OK");
    mqtt.publish(TOPIC_STATUS, "{\"node_id\":\"ESP32_EDGE_01\",\"online\":true}", true);
    mqtt.subscribe(TOPIC_CONTROL, 1);   // escucha comandos del dashboard
  } else {
    Serial.print("fallo, rc=");
    Serial.println(mqtt.state());
  }
}

// ---------------------- SETUP ----------------------
void setup() {
  Serial.begin(115200);
  delay(1000);

  pinMode(LED_PIN, OUTPUT);
  digitalWrite(LED_PIN, LOW);

  dht.begin();
  analogReadResolution(12);
  analogSetAttenuation(ADC_11db);

  connectWiFi();
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setBufferSize(768);
  mqtt.setCallback(onMqttMessage);

  Serial.println("{\"status\":\"Nodo iniciado - Practica 3 (MQTT bidireccional)\"}");
}

// ---------------------- LOOP ----------------------
void loop() {
  reconnectMqtt();
  if (mqtt.connected()) mqtt.loop();

  unsigned long ahora = millis();

  // ---- Lectura del DHT11 (lenta, cada 2 s) ----
  if (ahora - lastDhtRead >= DHT_INTERVAL_MS) {
    lastDhtRead = ahora;
    float h = dht.readHumidity();
    float t = dht.readTemperature();
    if (isnan(h) || isnan(t)) {
      Serial.println("{\"error\":\"lectura DHT11 invalida, se conserva el ultimo valor\"}");
    } else {
      humRaw = h;  tempRaw = t;
      humFilt  = fHum.add(h);
      tempFilt = fTemp.add(t);
      dhtListo = true;
    }
  }

  // ---- Publicación de telemetría (intervalo configurable) ----
  if (dhtListo && mqtt.connected() && ahora - lastPublish >= publishIntervalMs) {
    lastPublish = ahora;

    int gasRaw = analogRead(MQ135_PIN);
    float gasFilt = fGas.add((float)gasRaw);

    const char* estadoTemp = (tempFilt >= UMBRAL_TEMP) ? "ALERTA" : "OK";
    const char* estadoGas  = (gasFilt  >= UMBRAL_GAS)  ? "ALERTA" : "OK";

    // timestamp_ms: tiempo Unix en ms (NTP). uptime_ms: millis() del ESP32.
    // timestamp_ms es un entero de 64 bits; se inserta como número JSON crudo
    // para evitar truncarlo a 32 bits.
    char ts[24];
    int64_t ms;
    if (epochMs(ms)) snprintf(ts, sizeof(ts), "%lld", (long long)ms);
    else             snprintf(ts, sizeof(ts), "0");   // sin NTP: el backend no calcula latencia

    StaticJsonDocument<512> doc;
    doc["node_id"]       = NODE_ID;
    doc["sequence_id"]   = sequenceId++;
    doc["timestamp_ms"]  = serialized(ts);
    doc["uptime_ms"]     = millis();
    doc["sensor_value"]  = gasRaw;                 // valor principal medido (MQ135, ADC 0-4095)
    doc["gas_filtered"]  = r2(gasFilt);
    doc["temp_raw"]      = r2(tempRaw);
    doc["temp_filtered"] = r2(tempFilt);
    doc["hum_raw"]       = r2(humRaw);
    doc["hum_filtered"]  = r2(humFilt);
    doc["estado_temp"]   = estadoTemp;
    doc["estado_gas"]    = estadoGas;
    doc["interval_ms"]   = publishIntervalMs;
    doc["rssi"]          = WiFi.RSSI();
    doc["heap_free"]     = ESP.getFreeHeap();

    char payload[512];
    size_t n = serializeJson(doc, payload, sizeof(payload));
    bool ok = mqtt.publish(TOPIC_TELEM, (const uint8_t*)payload, n, false);

    // A 100 ms se imprime solo 1 de cada 10 para no saturar el puerto serie
    if (publishIntervalMs >= 500 || (sequenceId % 10) == 0) {
      Serial.print(ok ? "[PUB] " : "[FALLO] ");
      Serial.println(payload);
    }
  }
}
