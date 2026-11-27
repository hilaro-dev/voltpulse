# VoltPulse — Real-Time EV Battery & Charging Intelligence (Configure 2026)

VoltPulse is a real-time Electric Vehicle (EV) BMS telemetry and charging intelligence platform built for **Configure 2026**. It ingests live EV battery telemetry streams from Kafka / Condense (or an internal Bengaluru 5-vehicle simulator), enriches each message with physics-adjusted range and thermal/cell diagnostics, and broadcasts real-time updates over WebSockets to a dark-mode command center.

---

## Quick Start

```bash
npm install
npm start
```

Open `http://localhost:3000` in your browser. By default, `.env` has `MOCK_MODE=true` enabled so the 5 Bengaluru vehicles (`EV_041` to `EV_045`) stream live telemetry every 2 seconds immediately.

---

## Configuration (`.env`)

Copy `.env.example` to `.env`:

```env
PORT=3000
MOCK_MODE=true

# Kafka / Condense Broker Configuration (SASL_PLAINTEXT with scram-sha-512, no SSL/TLS)
KAFKA_BOOTSTRAP_SERVER_URL=localhost:9092
KAFKA_USERNAME=your_kafka_username
KAFKA_PASSWORD=your_kafka_password

# Topic and Group ID (MUST start with hilaro_ prefix)
CONSUME_TOPIC=hilaro_ev_enriched
KAFKA_GROUP_ID=hilaro_voltpulse_group
```

---

## Real-Time Enrichment Pipeline

For every incoming telemetry payload (raw or pre-enriched by a Condense pipeline), VoltPulse computes:

- **Live Power (kW):** `(battery.battery_voltage * battery.battery_current_amp) / 1000`
- **Live Speed (km/h):** Derived from `Δodometer_km / Δtimestamp` per `asset_id`
- **Static Range (km):** `(battery.state_of_charge_pct / 100) * battery.battery_capacity_kwh * 6.5`
- **True Physics-Adjusted Range (km):** Dynamically adjusts static range using live power draw, `state_of_health_pct`, and `battery_temp_avg_c`
- **Cell Voltage Imbalance (mV):** `(battery.cell_voltage_max - battery.cell_voltage_min) * 1000`
- **Thermal Cooling Delta (°C):** `cooling.battery_coolant_outlet_temp_c - cooling.battery_coolant_inlet_temp_c`
- **Alerts & Status Classification:**
  - `CRITICAL`: `state_of_charge_pct <= 15` OR `battery_temp_max_c >= 48` OR `cell_imbalance_mv >= 60`
  - `WARNING`: `state_of_charge_pct <= 25` OR `battery_temp_max_c >= 43`
  - `CHARGING`: `charging.is_charging === true`
  - `HEALTHY`: Nominal operation
- **Nearest Charging Station Routing:** Calculates Haversine distance and estimated arrival SoC % across 5 Bengaluru DC fast-charging hubs (`CHARGER_001` to `CHARGER_005`).
