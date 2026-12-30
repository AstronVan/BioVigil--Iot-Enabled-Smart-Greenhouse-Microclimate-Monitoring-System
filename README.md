# BioVigil: IoT-Enabled Smart Greenhouse Microclimate Monitoring System

BioVigil is a closed-loop cyber-physical system built for real-time environmental telemetry and automated microclimate control. Using an **ESP8266 NodeMCU**, low-latency **MQTT** communication, a Python analytics backend, and a live web dashboard, it monitors ambient conditions and triggers physical actuators automatically when parameters drift outside safe thresholds.

### Milestones & Showcases
* Developed as a **second-year B.Tech team project** at **Banasthali Vidyapith**.
* Presented at **Engineer's Day** at Banasthali Vidyapith.
* Showcased to visiting international delegates at the **BRICS Women Leaders Summit**.

### System Highlights
* **Edge Sensing:** Real-time acquisition of temperature, humidity, and light intensity using DHT11 and LDR sensors on an ESP8266 NodeMCU.
* **Low-Latency Telemetry:** Structured JSON payloads published over 2.4 GHz Wi-Fi via an MQTT broker (`mine/sensors`) to decouple hardware from the dashboard.
* **Automated Actuation:** Edge-managed control loops driving an L298N motor driver and 5V relay module for fans, pumps, or thermal mitigation without manual intervention.
* **Analytics & Live UI:** Python ingestion backend (`analytics_engine.py`), local logging (`smartcampus.db` / `telemetry_log.csv`), and an interactive web dashboard (`BioVigil_Dashboard.html`) for real-time visualization.
