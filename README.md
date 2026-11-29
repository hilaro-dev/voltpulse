# VoltPulse — Real-Time EV Fleet Telemetry & BMS Intelligence (Configure 2026)

VoltPulse is a real-time Electric Vehicle (EV) fleet telemetry and Battery Management System (BMS) intelligence platform built for **Configure 2026**. It ingests live EV telemetry streams from **Condense / Apache Kafka** (with a built-in Bengaluru 5-vehicle simulator fallback), enriches each message with physics-adjusted range and thermal/cell diagnostics, and broadcasts updates over WebSockets to a multi-view automotive HMI and a Kotlin Android Driver Companion app.

---

## Key Features

- **Multi-View Automotive HMI:**
  - **Live Map:** Real-time Bengaluru fleet tracking (`EV_041`–`EV_045`) with BMS safety health markers, independent SVG battery charge/charging indicators, and a click-to-inspect summary drawer.
  - **Vehicle Diagnostics:** Dual-axis 60-sample Chart.js telemetry graphs (SoC & Power; Cell Imbalance & Max Pack Temp), a live **DEMO / OEM** threshold toggle, and a **Battery Runtime & Depletion Forecast (TTE/TTF)** card.
  - **BMS Safety Incident Log:** Deduplicated alert log with 2-sample persistence filtering, occurrence counters, severity filters, acknowledgement controls, and live **Notify Driver** dispatch.
- **Decoupled Charge vs. Safety Monitoring:** Routine battery charge (`SoC`) is communicated via dedicated battery icons and runtime forecasts, keeping `WARNING` and `CRITICAL` badges strictly reserved for hardware safety faults (high pack temperature and cell voltage imbalance).
- **Android Driver Companion App (`driver-app/`):** A Kotlin Android WebView companion app receiving live SoC, Time-to-Empty/Time-to-Full estimates, plain-language safety guidance, and real-time Fleet Control dispatch alerts over WebSocket.
- **Resilient Kafka Consumer:** Handles graceful disconnects (`SIGINT`/`SIGTERM`) and drops stale offline backlog messages older than 15 seconds on startup so reconnecting only streams real-time telemetry.

---

## Quick Start

### 1. Backend & Fleet Dashboard
```bash
npm install
cp .env.example .env
npm start