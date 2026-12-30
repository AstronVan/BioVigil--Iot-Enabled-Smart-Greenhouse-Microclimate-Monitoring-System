#include <ESP8266WiFi.h>
#include <PubSubClient.h>
#include <DHT.h>

// 1. Wi-Fi Configuration
const char* ssid = "OnePlusNord";
const char* password = "12345678";

// 2. MQTT Broker Configuration
const char* mqtt_server = "10.185.225.183"; 
const int mqtt_port = 1883;
const char* topic = "smartcampus/sensor";

// 3. Sensor & Relay Pin Definitions
#define DHTPIN D4
#define DHTTYPE DHT11
#define LDRPIN A0
#define RELAY_PIN D1

// Relay Module Trigger Logic:
// Most single relay modules trigger on LOW. 
// If your relay turns ON when temperature is low and OFF when high, swap LOW and HIGH below.
#define RELAY_ON  LOW
#define RELAY_OFF HIGH

// 4. Actuator Thresholds (Matching Dashboard)
const float TEMP_HEAT_TRIGGER = 30.0; // Turn fan ON when Temp > 30.0°C[cite: 3]
const float TEMP_COOL_OFF     = 29.9; // Turn fan OFF when Temp <= 29.5°C[cite: 3]

bool fanActive = false;

DHT dht(DHTPIN, DHTTYPE);
WiFiClient espClient;
PubSubClient client(espClient);

void setFan(bool enable) {
  fanActive = enable;
  digitalWrite(RELAY_PIN, enable ? RELAY_ON : RELAY_OFF);
}

void setup_wifi() {
  delay(10);
  Serial.begin(115200);
  Serial.println();
  
  WiFi.disconnect();
  WiFi.mode(WIFI_STA);
  delay(100);

  Serial.print("Connecting to Wi-Fi: ");
  Serial.println(ssid);

  WiFi.begin(ssid, password);
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }

  Serial.println("\nWiFi connected!");
  Serial.print("ESP8266 IP Address: ");
  Serial.println(WiFi.localIP());
}

void reconnect() {
  while (!client.connected()) {
    Serial.print("Connecting to MQTT Broker...");
    String clientId = "ESP8266-DHT11-LDR-" + String(random(0xffff), HEX);
    if (client.connect(clientId.c_str())) {
      Serial.println(" Connected!");
    } else {
      Serial.print(" Failed (rc=");
      Serial.print(client.state());
      Serial.println("), retrying in 5s...");
      delay(5000);
    }
  }
}

void setup() {
  setup_wifi();
  client.setServer(mqtt_server, mqtt_port);
  dht.begin();
  pinMode(LDRPIN, INPUT);

  // Initialize Relay Output
  pinMode(RELAY_PIN, OUTPUT);
  setFan(false); // Make sure relay starts OFF
}

void loop() {
  if (!client.connected()) {
    reconnect();
  }
  client.loop();

  // Read sensors
  float humidity = dht.readHumidity();
  float temperature = dht.readTemperature();
  int lightIntensity = analogRead(LDRPIN);

  if (isnan(humidity) || isnan(temperature)) {
    Serial.println("Failed to read from DHT11 sensor!");
    delay(2000);
    return;
  }

  // --- AUTOMATION THRESHOLD CHECK ---
  if (temperature > TEMP_HEAT_TRIGGER && !fanActive) {
    setFan(true);
    Serial.println("[RELAY TRIGGER] Temp > 30°C -> Relay CLICK ON, Fan running");
  } else if (temperature <= TEMP_COOL_OFF && fanActive) {
    setFan(false);
    Serial.println("[RELAY TRIGGER] Temp <= 29.9°C -> Relay CLICK OFF, Fan stopped");
  }

  // JSON Payload
  char payload[180];
  snprintf(payload, sizeof(payload),
           "{\"temperature\": %.1f, \"humidity\": %.1f, \"light\": %d, \"fan\": %s}",
           temperature, humidity, lightIntensity, fanActive ? "true" : "false");

  Serial.print("Publishing to MQTT: ");
  Serial.println(payload);
  client.publish(topic, payload);

  delay(2000);
}