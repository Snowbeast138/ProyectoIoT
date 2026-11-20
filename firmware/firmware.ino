/*
 * Práctica #2 - Middleware IoT: ESP32 -> MQTT (Mosquitto) -> FastAPI -> WebSocket
 * Nodo Sensor ESP32: DHT11 (Temperatura/Humedad) + MQ135 (Calidad de Aire)
 * Sistemas IoT y Procesamiento en el Borde - CETI Plantel Colomos
 *
 * Mantiene la lógica de la Práctica #1 (filtro de promedio móvil por variable,
 * umbrales, estados OK/ALERTA y JSON) y agrega la publicación por MQTT.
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

// ---------------------- RED Y BROKER (CAMBIAR) ----------------------
const char* WIFI_SSID = "INFINITUMC8BF";
const char* WIFI_PASS = "Hz29xZuStT";
const char* MQTT_HOST = "192.168.1.83";   // IP de la PC donde corre Mosquitto
const uint16_t MQTT_PORT = 1883;

const char* NODE_ID      = "ESP32_EDGE_01";
const char* TOPIC_TELEM  = "ceti/iot/esp32_edge_01/telemetria";
const char* TOPIC_STATUS = "ceti/iot/esp32_edge_01/status";

// ---------------------- CONFIGURACIÓN DE PINES ----------------------
#define DHTPIN 4
#define DHTTYPE DHT11
#define MQ135_PIN 34

DHT dht(DHTPIN, DHTTYPE);

// ---------------------- UMBRALES DE ALERTA ----------------------
#define UMBRAL_TEMP   28.5
#define UMBRAL_GAS    2200

// ---------------------- CONFIGURACIÓN DEL FILTRO ----------------------
#define WINDOW_SIZE 10

float tempBuffer[WINDOW_SIZE];
float humBuffer[WINDOW_SIZE];
float gasBuffer[WINDOW_SIZE];

int bufferIndex = 0;
bool bufferLleno = false;

// ---------------------- TEMPORIZACIÓN ----------------------
const unsigned long SAMPLE_INTERVAL_MS = 2000;
const unsigned long RECONNECT_INTERVAL_MS = 5000;
unsigned long lastSampleTime = 0;
unsigned long prevReconnect = 0;
unsigned long seq = 0;

WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

// ---------------------- FILTRO DE PROMEDIO MÓVIL ----------------------
float promedioMovil(float buffer[], float nuevaLectura) {
  buffer[bufferIndex] = nuevaLectura;
  int cantidadValida = bufferLleno ? WINDOW_SIZE : (bufferIndex + 1);
  float suma = 0;
  for (int i = 0; i < cantidadValida; i++) suma += buffer[i];
  return suma / cantidadValida;
}

float r2(float x) { return round(x * 100.0) / 100.0; }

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
  }
}

// Reconexión no bloqueante al broker (con Last Will para detectar desconexión)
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
  } else {
    Serial.print("fallo, rc=");
    Serial.println(mqtt.state());
  }
}

// ---------------------- SETUP ----------------------
void setup() {
  Serial.begin(115200);
  delay(1000);

  dht.begin();
  analogReadResolution(12);
  analogSetAttenuation(ADC_11db);

  for (int i = 0; i < WINDOW_SIZE; i++) {
    tempBuffer[i] = 0;
    humBuffer[i] = 0;
    gasBuffer[i] = 0;
  }

  connectWiFi();
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setBufferSize(512);

  Serial.println("{\"status\":\"Nodo iniciado - DHT11 + MQ135 + MQTT\"}");
}

// ---------------------- LOOP ----------------------
void loop() {
  reconnectMqtt();
  if (mqtt.connected()) mqtt.loop();

  unsigned long ahora = millis();

  if (ahora - lastSampleTime >= SAMPLE_INTERVAL_MS) {
    lastSampleTime = ahora;

    float humedadRaw = dht.readHumidity();
    float tempRaw    = dht.readTemperature();

    // Si el DHT11 falla (NaN) se omite el ciclo para no contaminar el filtro
    if (isnan(humedadRaw) || isnan(tempRaw)) {
      Serial.println("{\"error\":\"lectura DHT11 invalida, se omite el ciclo\"}");
      return;
    }

    int gasRaw = analogRead(MQ135_PIN);

    float tempFiltered = promedioMovil(tempBuffer, tempRaw);
    float humFiltered  = promedioMovil(humBuffer,  humedadRaw);
    float gasFiltered  = promedioMovil(gasBuffer,  (float)gasRaw);

    bufferIndex++;
    if (bufferIndex >= WINDOW_SIZE) { bufferIndex = 0; bufferLleno = true; }

    // ---- Evaluación de alertas ----
    const char* estadoTemp = (tempFiltered >= UMBRAL_TEMP) ? "ALERTA" : "OK";
    const char* estadoGas  = (gasFiltered  >= UMBRAL_GAS)  ? "ALERTA" : "OK";

    // ---- Payload JSON (mismos campos de la Práctica #1 + seq y rssi) ----
    StaticJsonDocument<384> doc;
    doc["node_id"]       = NODE_ID;
    doc["seq"]           = seq++;
    doc["temp_raw"]      = r2(tempRaw);
    doc["temp_filtered"] = r2(tempFiltered);
    doc["estado_temp"]   = estadoTemp;
    doc["hum_raw"]       = r2(humedadRaw);
    doc["hum_filtered"]  = r2(humFiltered);
    doc["gas_raw"]       = gasRaw;
    doc["gas_filtered"]  = r2(gasFiltered);
    doc["estado_gas"]    = estadoGas;
    doc["rssi"]          = WiFi.RSSI();
    doc["heap_free"]     = ESP.getFreeHeap();

    char payload[384];
    size_t n = serializeJson(doc, payload, sizeof(payload));

    if (mqtt.connected()) {
      bool ok = mqtt.publish(TOPIC_TELEM, (const uint8_t*)payload, n, false);
      Serial.print(ok ? "[PUB] " : "[FALLO] ");
    } else {
      Serial.print("[SIN MQTT] ");
    }
    Serial.println(payload);
  }
}
