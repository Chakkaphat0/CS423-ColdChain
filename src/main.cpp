#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <OneWire.h>
#include <DallasTemperature.h>
#include <ArduinoJson.h>

const char* WIFI_SSID     = "Wokwi-GUEST";
const char* WIFI_PASSWORD = "";
const char* MQTT_BROKER   = "broker.hivemq.com";
const int   MQTT_PORT     = 1883;
const char* MQTT_CLIENT   = "cold_chain_01";
const char* TOPIC_DATA    = "cold_chain/sensor/data";
const char* TOPIC_ALERT   = "cold_chain/sensor/alert";
const char* TOPIC_THRESHOLD = "cold_chain/cmd/threshold";
const int   ONE_WIRE_PIN  = 4;
const float TEMP_THRESHOLD = 8.0;
const unsigned long PUBLISH_INTERVAL_MS = 5000;

OneWire           oneWire(ONE_WIRE_PIN);
DallasTemperature sensors(&oneWire);
WiFiClient        wifiClient;
PubSubClient      mqttClient(wifiClient);

unsigned long lastPublish = 0;
float currentThreshold    = TEMP_THRESHOLD;
bool  alertActive         = false;

void connectWiFi() {
  Serial.print("[WiFi] Connecting...");
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  while (WiFi.status() != WL_CONNECTED) {
    delay(500); Serial.print(".");
  }
  Serial.println("\n[WiFi] Connected ✓");
}

void mqttCallback(char* topic, byte* payload, unsigned int length) {
  String msg;
  for (unsigned int i = 0; i < length; i++) msg += (char)payload[i];
  if (String(topic) == TOPIC_THRESHOLD) {
    float v = msg.toFloat();
    if (v > 0) currentThreshold = v;
  }
}

void connectMQTT() {
  while (!mqttClient.connected()) {
    Serial.print("[MQTT] Connecting...");
    if (mqttClient.connect(MQTT_CLIENT)) {
      Serial.println(" Connected ✓");
      mqttClient.subscribe(TOPIC_THRESHOLD);
    } else {
      delay(3000);
    }
  }
}

void publishTemperature(float tempC) {
  StaticJsonDocument<256> doc;
  doc["device_id"]   = MQTT_CLIENT;
  doc["temperature"] = round(tempC * 100) / 100.0;
  doc["unit"]        = "C";
  doc["threshold"]   = currentThreshold;
  doc["alert"]       = alertActive;
  doc["uptime_s"]    = millis() / 1000;
  char payload[256];
  serializeJson(doc, payload);
  mqttClient.publish(TOPIC_DATA, payload);
  Serial.print("[Temp] ");
  Serial.print(tempC, 2);
  Serial.println(alertActive ? " °C ⚠️ ALERT" : " °C ✓");
  if (alertActive) {
    StaticJsonDocument<128> alert;
    alert["device_id"]   = MQTT_CLIENT;
    alert["temperature"] = tempC;
    alert["threshold"]   = currentThreshold;
    alert["message"]     = "TEMP_EXCEEDED";
    char alertPayload[128];
    serializeJson(alert, alertPayload);
    mqttClient.publish(TOPIC_ALERT, alertPayload);
  }
}

void setup() {
  Serial.begin(115200);
  Serial.println("=== Cold Chain Monitoring ===");
  sensors.begin();
  connectWiFi();
  mqttClient.setServer(MQTT_BROKER, MQTT_PORT);
  mqttClient.setCallback(mqttCallback);
  connectMQTT();
  Serial.println("[System] Ready!");
}

void loop() {
  if (WiFi.status() != WL_CONNECTED) connectWiFi();
  if (!mqttClient.connected()) connectMQTT();
  mqttClient.loop();
  unsigned long now = millis();
  if (now - lastPublish >= PUBLISH_INTERVAL_MS) {
    lastPublish = now;
    sensors.requestTemperatures();
    float tempC = sensors.getTempCByIndex(0);
    if (tempC == DEVICE_DISCONNECTED_C) {
      Serial.println("[DS18B20] ERROR: Disconnected!");
      return;
    }
    alertActive = (tempC > currentThreshold);
    publishTemperature(tempC);
  }
}