/*
 * Práctica IoT - 2do Parcial
 * Nodo Sensor ESP32: DHT11 (Temperatura/Humedad) + MQ135 (Calidad de Aire)
 * Sistemas IoT y Procesamiento en el Borde - CETI Plantel Colomos
 *
 * Integrantes:
 *  - Guillermo Isaac Vallin Cueva
 *  - Claudio Maximiliano Guzmán Durán
 *
 * Requiere librería: "DHT sensor library" de Adafruit (y "Adafruit Unified Sensor")
 * Instalar desde: Arduino IDE -> Herramientas -> Administrar Bibliotecas -> buscar "DHT sensor library"
 */

#include <DHT.h>

// ---------------------- CONFIGURACIÓN DE PINES ----------------------
#define DHTPIN 4          // Pin digital al que está conectado el DHT11
#define DHTTYPE DHT11      // Tipo de sensor DHT
#define MQ135_PIN 34        // Pin ADC (entrada analógica) para el MQ135 (usar pin ADC1: 32-39)

DHT dht(DHTPIN, DHTTYPE);

// ---------------------- CONFIGURACIÓN DEL FILTRO ----------------------
#define WINDOW_SIZE 10      // Tamaño de la ventana del filtro de promedio móvil (igual que en Práctica 1)

float tempBuffer[WINDOW_SIZE];
float humBuffer[WINDOW_SIZE];
float gasBuffer[WINDOW_SIZE];

int bufferIndex = 0;
bool bufferLleno = false;

// Identificador del nodo
const char* NODE_ID = "ESP32_EDGE_01";

// Intervalo de muestreo (el DHT11 solo permite leer ~1 vez por segundo)
const unsigned long SAMPLE_INTERVAL_MS = 2000; // 2 segundos, recomendado para DHT11
unsigned long lastSampleTime = 0;

// ---------------------- SETUP ----------------------
void setup() {
  Serial.begin(115200);
  delay(1000);

  dht.begin();

  // Configuración del ADC para el MQ135
  analogReadResolution(12);      // ESP32: resolución de 12 bits (0-4095)
  analogSetAttenuation(ADC_11db); // Permite leer hasta ~3.3V en el pin

  // Inicializar buffers en cero
  for (int i = 0; i < WINDOW_SIZE; i++) {
    tempBuffer[i] = 0;
    humBuffer[i] = 0;
    gasBuffer[i] = 0;
  }

  Serial.println("{\"status\":\"Nodo iniciado - DHT11 + MQ135\"}");
}

// ---------------------- FUNCIÓN: FILTRO DE PROMEDIO MÓVIL ----------------------
float promedioMovil(float buffer[], float nuevaLectura) {
  buffer[bufferIndex] = nuevaLectura;

  int cantidadValida = bufferLleno ? WINDOW_SIZE : (bufferIndex + 1);
  float suma = 0;
  for (int i = 0; i < cantidadValida; i++) {
    suma += buffer[i];
  }
  return suma / cantidadValida;
}

// ---------------------- LOOP ----------------------
void loop() {
  unsigned long ahora = millis();

  if (ahora - lastSampleTime >= SAMPLE_INTERVAL_MS) {
    lastSampleTime = ahora;

    // ---- Lectura cruda del DHT11 ----
    float humedadRaw = dht.readHumidity();
    float tempRaw = dht.readTemperature(); // Celsius

    // Verificar que la lectura sea válida (el DHT11 puede fallar ocasionalmente)
    if (isnan(humedadRaw) || isnan(tempRaw)) {
      Serial.println("{\"error\":\"Fallo de lectura DHT11\"}");
      return;
    }

    // ---- Lectura cruda del MQ135 (valor ADC 0-4095) ----
    int gasRaw = analogRead(MQ135_PIN);

    // ---- Aplicar filtro de promedio móvil a cada señal ----
    float tempFiltered = promedioMovil(tempBuffer, tempRaw);
    float humFiltered = promedioMovil(humBuffer, humedadRaw);
    float gasFiltered = promedioMovil(gasBuffer, (float)gasRaw);

    // Avanzar el índice circular del buffer (compartido entre las 3 señales)
    bufferIndex++;
    if (bufferIndex >= WINDOW_SIZE) {
      bufferIndex = 0;
      bufferLleno = true;
    }

    // ---- Memoria heap libre (igual que en Práctica 1) ----
    uint32_t heapFree = ESP.getFreeHeap();

    // ---- Construir y enviar el JSON por serial ----
    Serial.print("{");
    Serial.print("\"node_id\":\""); Serial.print(NODE_ID); Serial.print("\",");
    Serial.print("\"temp_raw\":"); Serial.print(tempRaw, 2); Serial.print(",");
    Serial.print("\"temp_filtered\":"); Serial.print(tempFiltered, 2); Serial.print(",");
    Serial.print("\"hum_raw\":"); Serial.print(humedadRaw, 2); Serial.print(",");
    Serial.print("\"hum_filtered\":"); Serial.print(humFiltered, 2); Serial.print(",");
    Serial.print("\"gas_raw\":"); Serial.print(gasRaw); Serial.print(",");
    Serial.print("\"gas_filtered\":"); Serial.print(gasFiltered, 2); Serial.print(",");
    Serial.print("\"heap_free\":"); Serial.print(heapFree);
    Serial.println("}");
  }
}
