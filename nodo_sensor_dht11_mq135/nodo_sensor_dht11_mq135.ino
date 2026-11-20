/*
 * Práctica IoT - 2do Parcial
 * Nodo Sensor ESP32: DHT11 (Temperatura/Humedad) + MQ135 (Calidad de Aire)
 * Sistemas IoT y Procesamiento en el Borde - CETI Plantel Colomos
 *
 * Integrantes:
 *  - Guillermo Isaac Vallin Cueva
 *  - Claudio Maximiliano Guzmán Durán
 */

#include <DHT.h>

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

const char* NODE_ID = "ESP32_EDGE_01";
const unsigned long SAMPLE_INTERVAL_MS = 2000;
unsigned long lastSampleTime = 0;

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

  Serial.println("{\"status\":\"Nodo iniciado - DHT11 + MQ135\"}");
}

// ---------------------- FILTRO DE PROMEDIO MÓVIL ----------------------
float promedioMovil(float buffer[], float nuevaLectura) {
  buffer[bufferIndex] = nuevaLectura;
  int cantidadValida = bufferLleno ? WINDOW_SIZE : (bufferIndex + 1);
  float suma = 0;
  for (int i = 0; i < cantidadValida; i++) suma += buffer[i];
  return suma / cantidadValida;
}

// ---------------------- LOOP ----------------------
void loop() {
  unsigned long ahora = millis();

  if (ahora - lastSampleTime >= SAMPLE_INTERVAL_MS) {
    lastSampleTime = ahora;

    float humedadRaw = dht.readHumidity();
    float tempRaw    = dht.readTemperature();

    int gasRaw = analogRead(MQ135_PIN);

    float tempFiltered = promedioMovil(tempBuffer, tempRaw);
    float humFiltered  = promedioMovil(humBuffer,  humedadRaw);
    float gasFiltered  = promedioMovil(gasBuffer,  (float)gasRaw);

    bufferIndex++;
    if (bufferIndex >= WINDOW_SIZE) { bufferIndex = 0; bufferLleno = true; }

    // ---- Evaluación de alertas ----
    const char* estadoTemp = (tempFiltered >= UMBRAL_TEMP) ? "ALERTA" : "OK";
    const char* estadoGas  = (gasFiltered  >= UMBRAL_GAS)  ? "ALERTA" : "OK";

    uint32_t heapFree = ESP.getFreeHeap();

    Serial.print("{");
    Serial.print("\"node_id\":\"");     Serial.print(NODE_ID);        Serial.print("\",");
    Serial.print("\"temp_raw\":");      Serial.print(tempRaw, 2);     Serial.print(",");
    Serial.print("\"temp_filtered\":"); Serial.print(tempFiltered, 2); Serial.print(",");
    Serial.print("\"estado_temp\":\""); Serial.print(estadoTemp);     Serial.print("\",");
    Serial.print("\"hum_raw\":");       Serial.print(humedadRaw, 2);  Serial.print(",");
    Serial.print("\"hum_filtered\":");  Serial.print(humFiltered, 2); Serial.print(",");
    Serial.print("\"gas_raw\":");       Serial.print(gasRaw);         Serial.print(",");
    Serial.print("\"gas_filtered\":");  Serial.print(gasFiltered, 2); Serial.print(",");
    Serial.print("\"estado_gas\":\"");  Serial.print(estadoGas);      Serial.print("\",");
    Serial.print("\"heap_free\":");     Serial.print(heapFree);
    Serial.println("}");
  }
}