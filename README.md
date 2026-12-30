# BioVigil--Iot-Enabled-Smart-Greenhouse-Microclimate-Monitoring-System

A real-time, Cyber-Physical System designed for high-precision environmental monitoring and automated actuation. Built around an ESP8266 NodeMCU edge node, this project bridges physical sensor telemetry with a live web dashboard using a low-latency MQTT pub-sub pipeline.

System Architecture

[ Sensors: DHT, LDR ] 
        │
        ▼
[ ESP8266 NodeMCU (Edge Node) ] ──► [ L298N / 5V Relay (Actuators) ]
        │
   (Wi-Fi / JSON over MQTT)
        ▼
[ Local MQTT Broker (Port 1883) ]
        │
        ├──► [ Python Listener (`listener.py`) ]
        └──► [ Web Dashboard (`DB81.html`) ]


Edge Layer: Reads analog and digital sensor metrics, serializes them into JSON payloads, and executes local safety/threshold triggers.

Messaging Layer: Decoupled MQTT broker operating on topic mine/sensors for minimal bandwidth overhead and real-time event streaming.

Application Layer: Python telemetry ingestion script and a live HTML/JS analytics dashboard with dynamic metric cards and historical graphing.

Key Features

Real-Time Telemetry: Continuous streaming of temperature, humidity, and light intensity.

Automated Feedback Loops: Edge-managed threshold evaluation triggers DC fans (via L298N motor driver) or auxiliary loads (via 5V relay module) without manual intervention.

Low-Latency MQTT Pipeline: Replaces heavy HTTP polling with event-driven JSON payloads.

Live Analytics Dashboard: Dynamic UI metric cards (DB81.html) updated instantaneously as new telemetry packets arrive.

Payload Format

Data is published to topic mine/sensors in the following JSON structure:

{
  "temperature": 26.90,
  "humidity": 40.00,
  "light_level": 618,
  "status": "NOMINAL"
}
