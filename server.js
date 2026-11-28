require('dotenv').config();

const http = require('http');
const path = require('path');
const express = require('express');
const { WebSocketServer } = require('ws');
const { Kafka, logLevel } = require('kafkajs');

const PORT = Number(process.env.PORT) || 3000;
let isMockMode = String(process.env.MOCK_MODE || 'true').toLowerCase() !== 'false';

// Enforce hilaro_ prefix for topic and consumer group ID
function ensureHilaroPrefix(value, fallback) {
  const cleaned = (value || fallback).trim();
  return cleaned.startsWith('hilaro_') ? cleaned : `hilaro_${cleaned}`;
}

const CONSUME_TOPIC = ensureHilaroPrefix(process.env.CONSUME_TOPIC, 'hilaro_ev_enriched');
const KAFKA_GROUP_ID = ensureHilaroPrefix(process.env.KAFKA_GROUP_ID, 'hilaro_voltpulse_group');
const KAFKA_BOOTSTRAP_SERVER_URL = (process.env.KAFKA_BOOTSTRAP_SERVER_URL || 'localhost:9092').trim();
const KAFKA_USERNAME = (process.env.KAFKA_USERNAME || '').trim();
const KAFKA_PASSWORD = (process.env.KAFKA_PASSWORD || '').trim();

// ---------------------------------------------------------------------------
// 5 Hardcoded Bengaluru Charging Stations (CHARGER_001 to CHARGER_005)
// ---------------------------------------------------------------------------
const CHARGING_STATIONS = [
  {
    station_id: 'CHARGER_001',
    name: 'Indiranagar HyperCharge Hub',
    area: 'Indiranagar 100ft Rd',
    latitude: 12.9784,
    longitude: 77.6408,
    max_kw: 150,
    connectors: 'CCS2 / Dual DC'
  },
  {
    station_id: 'CHARGER_002',
    name: 'MG Road FastGrid Plaza',
    area: 'Central Business District',
    latitude: 12.9756,
    longitude: 77.6066,
    max_kw: 120,
    connectors: 'CCS2 / Type-2'
  },
  {
    station_id: 'CHARGER_003',
    name: 'Koramangala VoltPort',
    area: 'Koramangala 4th Block',
    latitude: 12.9352,
    longitude: 77.6245,
    max_kw: 180,
    connectors: 'CCS2 Ultra-Fast'
  },
  {
    station_id: 'CHARGER_004',
    name: 'Hebbal North SuperHub',
    area: 'Hebbal Outer Ring Rd',
    latitude: 13.0358,
    longitude: 77.5970,
    max_kw: 240,
    connectors: 'CCS2 High-Power'
  },
  {
    station_id: 'CHARGER_005',
    name: 'Malleshwaram EcoCharge',
    area: 'Malleshwaram 18th Cross',
    latitude: 13.0031,
    longitude: 77.5643,
    max_kw: 60,
    connectors: 'CCS2 / CHAdeMO'
  }
];

// ---------------------------------------------------------------------------
// In-Memory State (Previous readings per vehicle, latest fleet snapshot, alerts)
// ---------------------------------------------------------------------------
const previousVehicleReadings = new Map(); // asset_id -> { odometer_km, timestampMs, lastSpeedKmh }
const latestFleetState = new Map();        // asset_id -> enriched message
const recentAlerts = [];                   // rolling buffer of latest 60 alerts
const MAX_ALERTS = 60;

// ---------------------------------------------------------------------------
// Utility: Haversine Distance (km)
// ---------------------------------------------------------------------------
function haversineDistanceKm(lat1, lon1, lat2, lon2) {
  const toRad = (deg) => (deg * Math.PI) / 180;
  const R = 6371.0; // Earth radius in km
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a =
    Math.sin(dLat / 2) * Math.sin(dLat / 2) +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) *
    Math.sin(dLon / 2) * Math.sin(dLon / 2);
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return R * c;
}

function findNearestChargingStation(lat, lng, socPct, capacityKwh, efficiencyKmPerKwh) {
  let nearest = null;
  let minDistance = Infinity;

  for (const station of CHARGING_STATIONS) {
    const dist = haversineDistanceKm(lat, lng, station.latitude, station.longitude);
    if (dist < minDistance) {
      minDistance = dist;
      nearest = station;
    }
  }

  const distanceKm = Number(minDistance.toFixed(2));
  const eff = efficiencyKmPerKwh > 0 ? efficiencyKmPerKwh : 6.5;
  const cap = capacityKwh > 0 ? capacityKwh : 40.0;
  const energyToReachKwh = distanceKm / eff;
  const socConsumedPct = (energyToReachKwh / cap) * 100;
  const estimatedArrivalSocPct = Number(Math.max(0, socPct - socConsumedPct).toFixed(1));

  return {
    station_id: nearest.station_id,
    name: nearest.name,
    area: nearest.area,
    latitude: nearest.latitude,
    longitude: nearest.longitude,
    max_kw: nearest.max_kw,
    connectors: nearest.connectors,
    distance_km: distanceKm,
    estimated_arrival_soc_pct: estimatedArrivalSocPct
  };
}

// ---------------------------------------------------------------------------
// Real-Time Intelligence & Enrichment Pipeline
// Supports raw telemetry OR pre-enriched messages from Condense pipeline
// ---------------------------------------------------------------------------
function enrichTelemetry(incoming) {
  const msg = structuredClone ? structuredClone(incoming) : JSON.parse(JSON.stringify(incoming));
  const pre = msg.intelligence || {};

  const battery = msg.battery || {};
  const charging = msg.charging || {};
  const cooling = msg.cooling || {};
  const energy = msg.energy || {};
  const location = msg.location || { latitude: 12.9716, longitude: 77.5946 };

  const voltage = Number(battery.battery_voltage ?? 360);
  const currentAmp = Number(battery.battery_current_amp ?? 0);
  const capacityKwh = Number(battery.battery_capacity_kwh ?? 40.5);
  const socPct = Number(battery.state_of_charge_pct ?? 50);
  const sohPct = Number(battery.state_of_health_pct ?? 95);
  const tempAvgC = Number(battery.battery_temp_avg_c ?? 32);
  const tempMaxC = Number(battery.battery_temp_max_c ?? 35);
  const cellMinV = Number(battery.cell_voltage_min ?? 3.5);
  const cellMaxV = Number(battery.cell_voltage_max ?? 3.52);
  const coolantInC = Number(cooling.battery_coolant_inlet_temp_c ?? 26);
  const coolantOutC = Number(cooling.battery_coolant_outlet_temp_c ?? 29);

  // 1. Live Power (kW): (battery.battery_voltage * battery.battery_current_amp) / 1000
  const computedLivePowerKw = Number(((voltage * currentAmp) / 1000).toFixed(2));
  const livePowerKw = Number(
    msg.live_power_kw ?? pre.live_power_kw ?? computedLivePowerKw
  );

  // 2. Live Speed (km/h): Derived from delta odometer_km / delta timestamp
  const nowMs = Date.parse(msg.timestamp) || Date.now();
  const odometerKm = Number(msg.odometer_km ?? 0);
  const prev = previousVehicleReadings.get(msg.asset_id);

  let computedSpeedKmh = 0;
  if (charging.is_charging) {
    computedSpeedKmh = 0;
  } else if (prev && nowMs > prev.timestampMs) {
    const deltaOdoKm = Math.max(0, odometerKm - prev.odometer_km);
    const deltaHours = (nowMs - prev.timestampMs) / (1000 * 3600);
    if (deltaHours > 0) {
      const rawSpeed = deltaOdoKm / deltaHours;
      // Clamp to realistic EV speed range (0 - 160 km/h)
      computedSpeedKmh = Number(Math.min(160, Math.max(0, rawSpeed)).toFixed(1));
    }
  } else if (prev) {
    computedSpeedKmh = prev.lastSpeedKmh || 0;
  }

  previousVehicleReadings.set(msg.asset_id, {
    odometer_km: odometerKm,
    timestampMs: nowMs,
    lastSpeedKmh: computedSpeedKmh
  });

  const liveSpeedKmh = Number(
    msg.live_speed_kmh ?? pre.live_speed_kmh ?? computedSpeedKmh
  );

  // 3. Static Range (km): (battery.state_of_charge_pct / 100) * battery.battery_capacity_kwh * 6.5
  const computedStaticRangeKm = Number(((socPct / 100) * capacityKwh * 6.5).toFixed(1));
  const staticRangeKm = Number(
    msg.static_range_km ?? pre.static_range_km ?? computedStaticRangeKm
  );

  // 4. True Physics-Adjusted Range (km):
  // Adjust static range dynamically based on live power draw, state_of_health_pct, and battery_temp_avg_c
  const sohFactor = Math.min(1.0, Math.max(0.65, sohPct / 100));
  const absPowerKw = Math.abs(livePowerKw);
  // Nominal cruising power ~12 kW; higher draw reduces effective range efficiency
  const powerFactor = charging.is_charging
    ? 1.0
    : absPowerKw > 12
      ? Math.max(0.68, 1 - (absPowerKw - 12) * 0.0085)
      : Math.min(1.03, 1 + (12 - absPowerKw) * 0.002);
  // Optimal EV battery temperature window is 22°C - 34°C
  let tempFactor = 1.0;
  if (tempAvgC > 34) {
    tempFactor = Math.max(0.75, 1 - (tempAvgC - 34) * 0.014);
  } else if (tempAvgC < 20) {
    tempFactor = Math.max(0.82, 1 - (20 - tempAvgC) * 0.01);
  }

  const combinedPhysicsFactor = sohFactor * powerFactor * tempFactor;
  const computedTrueRangeKm = Number((staticRangeKm * combinedPhysicsFactor).toFixed(1));
  const trueRangeKm = Number(
    msg.true_range_km ?? pre.true_range_km ?? computedTrueRangeKm
  );

  // Effective km/kWh based on physics factor
  const effectiveKmPerKwh = Number((6.5 * combinedPhysicsFactor).toFixed(2));

  // 5. Cell Voltage Imbalance (mV): (battery.cell_voltage_max - battery.cell_voltage_min) * 1000
  const computedCellImbalanceMv = Number(((cellMaxV - cellMinV) * 1000).toFixed(1));
  const cellImbalanceMv = Number(
    msg.cell_imbalance_mv ?? pre.cell_imbalance_mv ?? computedCellImbalanceMv
  );

  // 6. Thermal Cooling Delta (°C): cooling.battery_coolant_outlet_temp_c - cooling.battery_coolant_inlet_temp_c
  const computedCoolingDeltaC = Number((coolantOutC - coolantInC).toFixed(2));
  const coolingDeltaC = Number(
    msg.cooling_delta_c ?? pre.cooling_delta_c ?? computedCoolingDeltaC
  );

  // 7. Alerts & Status evaluation
  // CRITICAL if state_of_charge_pct <= 15 or battery_temp_max_c >= 48 or cell imbalance >= 60 mV
  // WARNING if state_of_charge_pct <= 25 or battery_temp_max_c >= 43
  // Otherwise CHARGING if charging.is_charging is true, or HEALTHY
  const alertReasons = [];
  let computedStatus = 'HEALTHY';

  const isCriticalSoc = socPct <= 15;
  const isCriticalTemp = tempMaxC >= 48;
  const isCriticalImbalance = cellImbalanceMv >= 60;

  const isWarningSoc = !isCriticalSoc && socPct <= 25;
  const isWarningTemp = !isCriticalTemp && tempMaxC >= 43;

  if (isCriticalSoc) {
    alertReasons.push({
      level: 'CRITICAL',
      code: 'LOW_SOC_CRITICAL',
      message: `Critical SoC (${socPct.toFixed(1)}% <= 15%)`
    });
  }
  if (isCriticalTemp) {
    alertReasons.push({
      level: 'CRITICAL',
      code: 'THERMAL_RUNAWAY_RISK',
      message: `Critical Pack Temp (${tempMaxC.toFixed(1)}°C >= 48°C)`
    });
  }
  if (isCriticalImbalance) {
    alertReasons.push({
      level: 'CRITICAL',
      code: 'CELL_IMBALANCE_CRITICAL',
      message: `High Cell Imbalance (${cellImbalanceMv.toFixed(0)} mV >= 60 mV)`
    });
  }
  if (isWarningSoc) {
    alertReasons.push({
      level: 'WARNING',
      code: 'LOW_SOC_WARNING',
      message: `Low SoC Warning (${socPct.toFixed(1)}% <= 25%)`
    });
  }
  if (isWarningTemp) {
    alertReasons.push({
      level: 'WARNING',
      code: 'HIGH_TEMP_WARNING',
      message: `Elevated Pack Temp (${tempMaxC.toFixed(1)}°C >= 43°C)`
    });
  }

  if (isCriticalSoc || isCriticalTemp || isCriticalImbalance) {
    computedStatus = 'CRITICAL';
  } else if (isWarningSoc || isWarningTemp) {
    computedStatus = 'WARNING';
  } else if (Boolean(charging.is_charging)) {
    computedStatus = 'CHARGING';
  } else {
    computedStatus = 'HEALTHY';
  }

  const finalStatus = (msg.status || msg.alert_level || pre.status || pre.alert_level || computedStatus).toUpperCase();

  // 8. Nearest Charging Station via Haversine distance
  const computedNearestCharger = findNearestChargingStation(
    Number(location.latitude),
    Number(location.longitude),
    socPct,
    capacityKwh,
    effectiveKmPerKwh
  );
  const nearestCharger = msg.nearest_charger || pre.nearest_charger || computedNearestCharger;

  // Attach enriched fields both at top level and under `intelligence`
  const intelligence = {
    live_power_kw: livePowerKw,
    live_speed_kmh: liveSpeedKmh,
    static_range_km: staticRangeKm,
    true_range_km: trueRangeKm,
    range_delta_km: Number((trueRangeKm - staticRangeKm).toFixed(1)),
    efficiency_km_per_kwh: effectiveKmPerKwh,
    physics_factors: {
      soh_factor: Number(sohFactor.toFixed(3)),
      power_factor: Number(powerFactor.toFixed(3)),
      thermal_factor: Number(tempFactor.toFixed(3)),
      combined_factor: Number(combinedPhysicsFactor.toFixed(3))
    },
    cell_imbalance_mv: cellImbalanceMv,
    cooling_delta_c: coolingDeltaC,
    status: finalStatus,
    alert_level: finalStatus,
    alerts: alertReasons,
    nearest_charger: nearestCharger
  };

  msg.live_power_kw = livePowerKw;
  msg.live_speed_kmh = liveSpeedKmh;
  msg.static_range_km = staticRangeKm;
  msg.true_range_km = trueRangeKm;
  msg.cell_imbalance_mv = cellImbalanceMv;
  msg.cooling_delta_c = coolingDeltaC;
  msg.status = finalStatus;
  msg.alert_level = finalStatus;
  msg.alerts = alertReasons;
  msg.nearest_charger = nearestCharger;
  msg.intelligence = intelligence;

  return msg;
}

// ---------------------------------------------------------------------------
// Record Alerts & Broadcast Telemetry over WebSocket
// ---------------------------------------------------------------------------
function processAndBroadcastTelemetry(rawTelemetry) {
  const enriched = enrichTelemetry(rawTelemetry);
  latestFleetState.set(enriched.asset_id, enriched);

  if (enriched.alerts && enriched.alerts.length > 0) {
    for (const alertItem of enriched.alerts) {
      // Avoid spamming identical alert code for same asset within 8 seconds
      const now = Date.now();
      const duplicate = recentAlerts.find(
        (a) =>
          a.asset_id === enriched.asset_id &&
          a.code === alertItem.code &&
          now - a.created_at_ms < 8000
      );
      if (!duplicate) {
        recentAlerts.unshift({
          id: `${enriched.asset_id}_${alertItem.code}_${now}`,
          asset_id: enriched.asset_id,
          make_model: enriched.make_model,
          level: alertItem.level,
          code: alertItem.code,
          message: alertItem.message,
          timestamp: enriched.timestamp,
          created_at_ms: now
        });
      }
    }
    if (recentAlerts.length > MAX_ALERTS) {
      recentAlerts.length = MAX_ALERTS;
    }
  }

  broadcastToClients({
    type: 'telemetry',
    mode: isMockMode ? 'LOCAL SIMULATOR' : 'KAFKA LIVE',
    kafka_connected: kafkaConnected,
    data: enriched
  });
}

// ---------------------------------------------------------------------------
// Mock EV Telemetry Generator (5 Vehicles around Bengaluru: EV_041 - EV_045)
// ---------------------------------------------------------------------------
const simVehicles = [
  {
    asset_id: 'EV_041',
    device_id: 'BMS_041',
    make_model: 'Tata Nexon EV',
    odometer_km: 32450.2,
    capacity_kwh: 40.5,
    soc_pct: 82.0,
    soh_pct: 96.0,
    voltage: 363.3,
    current_amp: 28.5,
    temp_min_c: 33.5,
    temp_max_c: 38.8,
    temp_avg_c: 36.2,
    cell_v_min: 3.45,
    cell_v_max: 3.474, // 24 mV imbalance (Healthy)
    cycle_count: 486,
    energy_charged_kwh: 1250.5,
    energy_discharged_kwh: 1182.3,
    regen_energy_kwh: 2.4,
    coolant_in_c: 28.5,
    coolant_out_c: 32.8,
    is_charging: false,
    charging_station_id: null,
    target_speed_kmh: 46,
    // Route loop around Cubbon Park / MG Road / Indiranagar
    lat: 12.9716,
    lng: 77.5946,
    heading_rad: 0.45
  },
  {
    asset_id: 'EV_042',
    device_id: 'BMS_042',
    make_model: 'MG ZS EV',
    odometer_km: 18920.7,
    capacity_kwh: 50.3,
    soc_pct: 48.5,
    soh_pct: 97.5,
    voltage: 388.0,
    current_amp: -115.0, // Charging current
    temp_min_c: 31.0,
    temp_max_c: 36.4,
    temp_avg_c: 33.8,
    cell_v_min: 3.58,
    cell_v_max: 3.602, // 22 mV imbalance (Charging at CHARGER_001)
    cycle_count: 274,
    energy_charged_kwh: 890.2,
    energy_discharged_kwh: 845.0,
    regen_energy_kwh: 3.1,
    coolant_in_c: 26.0,
    coolant_out_c: 30.1,
    is_charging: true,
    charging_station_id: 'CHARGER_001',
    target_speed_kmh: 0,
    lat: 12.9784,
    lng: 77.6408,
    heading_rad: 0
  },
  {
    asset_id: 'EV_043',
    device_id: 'BMS_043',
    make_model: 'Mahindra XUV400',
    odometer_km: 41810.4,
    capacity_kwh: 39.4,
    soc_pct: 21.8, // WARNING SoC (<= 25%)
    soh_pct: 92.4,
    voltage: 338.2,
    current_amp: 52.0,
    temp_min_c: 38.2,
    temp_max_c: 44.2, // WARNING Temp (>= 43°C)
    temp_avg_c: 41.4,
    cell_v_min: 3.31,
    cell_v_max: 3.352, // 42 mV imbalance
    cycle_count: 615,
    energy_charged_kwh: 1640.8,
    energy_discharged_kwh: 1590.1,
    regen_energy_kwh: 1.85,
    coolant_in_c: 30.2,
    coolant_out_c: 36.1,
    is_charging: false,
    charging_station_id: null,
    target_speed_kmh: 54,
    // Koramangala / Jayanagar area
    lat: 12.9385,
    lng: 77.6190,
    heading_rad: 2.1
  },
  {
    asset_id: 'EV_044',
    device_id: 'BMS_044',
    make_model: 'BYD Atto 3',
    odometer_km: 54390.9,
    capacity_kwh: 60.5,
    soc_pct: 13.4, // CRITICAL SoC (<= 15%)
    soh_pct: 89.5,
    voltage: 326.5,
    current_amp: 74.0,
    temp_min_c: 42.0,
    temp_max_c: 49.1, // CRITICAL Temp (>= 48°C)
    temp_avg_c: 45.8,
    cell_v_min: 3.18,
    cell_v_max: 3.252, // 72 mV imbalance (CRITICAL >= 60 mV)
    cycle_count: 792,
    energy_charged_kwh: 2310.0,
    energy_discharged_kwh: 2248.4,
    regen_energy_kwh: 1.2,
    coolant_in_c: 32.5,
    coolant_out_c: 40.4,
    is_charging: false,
    charging_station_id: null,
    target_speed_kmh: 62,
    // Hebbal / North Bengaluru corridor
    lat: 13.0285,
    lng: 77.5890,
    heading_rad: -0.8
  },
  {
    asset_id: 'EV_045',
    device_id: 'BMS_045',
    make_model: 'Hyundai IONIQ 5',
    odometer_km: 12640.0,
    capacity_kwh: 72.6,
    soc_pct: 71.5,
    soh_pct: 98.8,
    voltage: 652.4,
    current_amp: 24.0,
    temp_min_c: 30.2,
    temp_max_c: 34.8,
    temp_avg_c: 32.5,
    cell_v_min: 3.64,
    cell_v_max: 3.658, // 18 mV imbalance (Healthy)
    cycle_count: 164,
    energy_charged_kwh: 620.4,
    energy_discharged_kwh: 585.9,
    regen_energy_kwh: 4.35,
    coolant_in_c: 25.8,
    coolant_out_c: 29.2,
    is_charging: false,
    charging_station_id: null,
    target_speed_kmh: 50,
    // Malleshwaram / Rajajinagar / Sankey Tank
    lat: 13.0012,
    lng: 77.5685,
    heading_rad: 1.25
  }
];

function clamp(val, min, max) {
  return Math.min(max, Math.max(min, val));
}

function stepVehicleSimulation(v) {
  const dtSeconds = 2.0;
  const dtHours = dtSeconds / 3600;

  if (v.is_charging) {
    // Charging dynamics
    v.soc_pct = clamp(Number((v.soc_pct + 0.18).toFixed(2)), 10, 99.5);
    if (v.soc_pct >= 98) {
      v.soc_pct = 42.0; // Loop charging demo cleanly
    }
    const jitterAmp = (Math.random() - 0.5) * 4;
    v.current_amp = Number((-112 + jitterAmp).toFixed(1));
    v.voltage = Number((382 + (v.soc_pct / 100) * 18 + (Math.random() - 0.5) * 0.8).toFixed(1));
    const chargeKw = Number((Math.abs(v.voltage * v.current_amp) / 1000).toFixed(2));
    v.energy_charged_kwh = Number((v.energy_charged_kwh + chargeKw * dtHours).toFixed(2));
    v.temp_max_c = Number(clamp(v.temp_max_c + (Math.random() - 0.5) * 0.2, 34.5, 38.2).toFixed(1));
    v.temp_avg_c = Number((v.temp_max_c - 2.3).toFixed(1));
    v.temp_min_c = Number((v.temp_avg_c - 2.2).toFixed(1));
  } else {
    // Driving dynamics inside Bengaluru bounding box (lat 12.93..13.04, lng 77.55..77.64)
    const speedJitter = (Math.random() - 0.5) * 8;
    const currentSpeedKmh = clamp(v.target_speed_kmh + speedJitter, 24, 78);
    const distanceDeltaKm = currentSpeedKmh * dtHours;
    v.odometer_km = Number((v.odometer_km + distanceDeltaKm).toFixed(4));

    // Convert distance into lat/lng degrees (~111 km per degree)
    const stepDeg = (distanceDeltaKm / 111) * 18; // slightly amplified visual motion on map
    v.heading_rad += (Math.random() - 0.5) * 0.35;
    let nextLat = v.lat + Math.sin(v.heading_rad) * stepDeg;
    let nextLng = v.lng + Math.cos(v.heading_rad) * stepDeg;

    // Bounce gently off Bengaluru bounding box walls
    if (nextLat < 12.932 || nextLat > 13.038) {
      v.heading_rad = -v.heading_rad;
      nextLat = clamp(nextLat, 12.932, 13.038);
    }
    if (nextLng < 77.552 || nextLng > 77.638) {
      v.heading_rad = Math.PI - v.heading_rad;
      nextLng = clamp(nextLng, 77.552, 77.638);
    }
    v.lat = Number(nextLat.toFixed(6));
    v.lng = Number(nextLng.toFixed(6));

    // Electrical draw & occasional regenerative braking
    const isRegenMoment = Math.random() < 0.16;
    if (isRegenMoment) {
      v.current_amp = Number((-14 - Math.random() * 12).toFixed(1));
      const regenKw = Math.abs(v.voltage * v.current_amp) / 1000;
      v.regen_energy_kwh = Number((v.regen_energy_kwh + regenKw * dtHours * 18).toFixed(2));
    } else {
      const baseAmp = v.asset_id === 'EV_044' ? 72 : v.asset_id === 'EV_043' ? 50 : 28;
      v.current_amp = Number((baseAmp + (Math.random() - 0.45) * 14).toFixed(1));
      const dischargeKw = Math.abs(v.voltage * v.current_amp) / 1000;
      v.energy_discharged_kwh = Number((v.energy_discharged_kwh + dischargeKw * dtHours).toFixed(2));
    }

    // Keep each vehicle in its designated health band so demo always has Healthy, Warning, and Critical examples
    if (v.asset_id === 'EV_044') {
      // Critical vehicle
      v.soc_pct = Number(clamp(v.soc_pct - 0.04, 10.8, 14.6).toFixed(1));
      if (v.soc_pct <= 11.0) v.soc_pct = 14.4;
      v.temp_max_c = Number(clamp(v.temp_max_c + (Math.random() - 0.48) * 0.35, 48.2, 51.4).toFixed(1));
      v.temp_avg_c = Number((v.temp_max_c - 3.2).toFixed(1));
      v.temp_min_c = Number((v.temp_avg_c - 3.4).toFixed(1));
      v.cell_v_min = 3.18;
      v.cell_v_max = Number((3.246 + Math.random() * 0.012).toFixed(3)); // ~66-78 mV
    } else if (v.asset_id === 'EV_043') {
      // Warning vehicle
      v.soc_pct = Number(clamp(v.soc_pct - 0.03, 18.5, 24.2).toFixed(1));
      if (v.soc_pct <= 18.7) v.soc_pct = 23.8;
      v.temp_max_c = Number(clamp(v.temp_max_c + (Math.random() - 0.48) * 0.3, 43.4, 46.2).toFixed(1));
      v.temp_avg_c = Number((v.temp_max_c - 2.6).toFixed(1));
      v.temp_min_c = Number((v.temp_avg_c - 2.8).toFixed(1));
      v.cell_v_min = 3.31;
      v.cell_v_max = Number((3.348 + Math.random() * 0.008).toFixed(3)); // ~38-46 mV
    } else {
      // Healthy vehicles (EV_041, EV_045)
      v.soc_pct = Number(clamp(v.soc_pct - 0.02, 55.0, 88.0).toFixed(1));
      if (v.soc_pct <= 56.0) v.soc_pct = 82.0;
      v.temp_max_c = Number(clamp(v.temp_max_c + (Math.random() - 0.5) * 0.25, 33.5, 40.5).toFixed(1));
      v.temp_avg_c = Number((v.temp_max_c - 2.4).toFixed(1));
      v.temp_min_c = Number((v.temp_avg_c - 2.3).toFixed(1));
      v.cell_v_max = Number((v.cell_v_min + 0.018 + Math.random() * 0.009).toFixed(3)); // ~18-27 mV
    }
  }

  v.coolant_out_c = Number((v.coolant_in_c + (v.temp_avg_c - v.coolant_in_c) * 0.52).toFixed(1));
  const chargingPowerKw = v.is_charging
    ? Number((Math.abs(v.voltage * v.current_amp) / 1000).toFixed(2))
    : 0;

  // Build exact JSON schema requested in prompt
  return {
    schema_version: '1.0',
    event_type: 'ev_battery_telemetry',
    asset_id: v.asset_id,
    asset_type: 'electric_car',
    device_id: v.device_id,
    timestamp: new Date().toISOString(),
    make_model: v.make_model,
    odometer_km: Number(v.odometer_km.toFixed(2)),
    battery: {
      battery_voltage: v.voltage,
      battery_current_amp: v.current_amp,
      battery_capacity_kwh: v.capacity_kwh,
      state_of_charge_pct: v.soc_pct,
      state_of_health_pct: v.soh_pct,
      battery_temp_min_c: v.temp_min_c,
      battery_temp_max_c: v.temp_max_c,
      battery_temp_avg_c: v.temp_avg_c,
      cell_voltage_min: v.cell_v_min,
      cell_voltage_max: v.cell_v_max,
      cell_temp_min_c: v.temp_min_c,
      cell_temp_max_c: v.temp_max_c,
      battery_cycle_count: v.cycle_count,
      energy_charged_kwh: v.energy_charged_kwh,
      energy_discharged_kwh: v.energy_discharged_kwh
    },
    charging: {
      is_charging: v.is_charging,
      charging_station_id: v.charging_station_id,
      charging_power_kw: chargingPowerKw,
      charging_voltage: v.is_charging ? v.voltage : 0,
      charging_current_amp: v.is_charging ? Math.abs(v.current_amp) : 0,
      charging_connector_status: v.is_charging ? 'connected_charging' : 'disconnected'
    },
    energy: {
      regen_energy_kwh: v.regen_energy_kwh
    },
    cooling: {
      battery_coolant_inlet_temp_c: v.coolant_in_c,
      battery_coolant_outlet_temp_c: v.coolant_out_c
    },
    location: {
      latitude: v.lat,
      longitude: v.lng
    }
  };
}

let mockIntervalHandle = null;

function startMockGenerator() {
  if (mockIntervalHandle) return;
  console.log('[SIMULATOR] Starting Bengaluru EV telemetry generator (5 vehicles, 2000ms interval)');
  // Seed initial state immediately
  for (const v of simVehicles) {
    processAndBroadcastTelemetry(stepVehicleSimulation(v));
  }
  mockIntervalHandle = setInterval(() => {
    if (!isMockMode) return;
    for (const v of simVehicles) {
      const payload = stepVehicleSimulation(v);
      processAndBroadcastTelemetry(payload);
    }
  }, 2000);
}

function stopMockGenerator() {
  if (mockIntervalHandle) {
    clearInterval(mockIntervalHandle);
    mockIntervalHandle = null;
    console.log('[SIMULATOR] Stopped mock generator.');
  }
}

// ---------------------------------------------------------------------------
// Kafka Consumer with SASL_PLAINTEXT + scram-sha-512 & Auto-Reconnect
// ---------------------------------------------------------------------------
let kafkaConsumer = null;
let kafkaConnected = false;
let kafkaReconnectTimer = null;
let kafkaRetryAttempt = 0;

async function startKafkaConsumer() {
  if (isMockMode) {
    return;
  }

  const brokers = KAFKA_BOOTSTRAP_SERVER_URL.split(',')
    .map((b) => b.trim())
    .filter(Boolean);

  console.log(
    `[KAFKA] Initializing consumer | Brokers: ${brokers.join(', ')} | Topic: ${CONSUME_TOPIC} | Group: ${KAFKA_GROUP_ID}`
  );

  // IMPORTANT: SASL_PLAINTEXT with scram-sha-512 (do NOT enable SSL/TLS)
  const kafkaConfig = {
    clientId: `hilaro_voltpulse_${process.pid}`,
    brokers,
    ssl: false,
    connectionTimeout: 10000,
    authenticationTimeout: 10000,
    retry: {
      initialRetryTime: 500,
      retries: 10,
      maxRetryTime: 30000,
      factor: 1.8
    },
    logLevel: logLevel.WARN
  };

  if (KAFKA_USERNAME && KAFKA_PASSWORD) {
    kafkaConfig.sasl = {
      mechanism: 'scram-sha-512',
      username: KAFKA_USERNAME,
      password: KAFKA_PASSWORD
    };
  }

  const kafka = new Kafka(kafkaConfig);
  kafkaConsumer = kafka.consumer({
    groupId: KAFKA_GROUP_ID,
    sessionTimeout: 10000,
    heartbeatInterval: 3000,
    retry: {
      initialRetryTime: 500,
      retries: 12
    }
  });

  kafkaConsumer.on(kafkaConsumer.events.CONNECT, () => {
    kafkaConnected = true;
    kafkaRetryAttempt = 0;
    console.log('[KAFKA] Consumer connected to broker.');
    broadcastModeStatus();
  });

  kafkaConsumer.on(kafkaConsumer.events.DISCONNECT, () => {
    kafkaConnected = false;
    console.warn('[KAFKA] Consumer disconnected from broker.');
    broadcastModeStatus();
  });

  kafkaConsumer.on(kafkaConsumer.events.CRASH, (event) => {
    kafkaConnected = false;
    const errMsg = event?.payload?.error?.message || 'Unknown consumer crash';
    console.error(`[KAFKA] Consumer crash detected: ${errMsg}. Scheduling reconnect...`);
    broadcastModeStatus();
    scheduleKafkaReconnect();
  });

  try {
    await kafkaConsumer.connect();
    await kafkaConsumer.subscribe({ topic: CONSUME_TOPIC, fromBeginning: false });

    await kafkaConsumer.run({
      autoCommit: true,
      eachMessage: async ({ topic, partition, message }) => {
        if (!message || !message.value) return;
        try {
          const rawStr = message.value.toString('utf8');
          const parsed = JSON.parse(rawStr);
          if (!parsed || !parsed.asset_id) return;

          // Drop stale backlog messages older than 15 seconds on startup
          const kafkaTs = Number(message.timestamp);
          const payloadTs = parsed.timestamp ? Date.parse(parsed.timestamp) : NaN;
          const msgTime =
            Number.isFinite(kafkaTs) && kafkaTs > 0
              ? kafkaTs
              : Number.isFinite(payloadTs) && payloadTs > 0
                ? payloadTs
                : Date.now();

          if (Date.now() - msgTime > 15000 || (Number.isFinite(payloadTs) && Date.now() - payloadTs > 15000)) {
            return;
          }

          processAndBroadcastTelemetry(parsed);
        } catch (parseErr) {
          console.error(`[KAFKA] Malformed message on ${topic}[${partition}]:`, parseErr.message);
        }
      }
    });
  } catch (err) {
    kafkaConnected = false;
    console.error(`[KAFKA] Connection error: ${err.message}`);
    broadcastModeStatus();
    scheduleKafkaReconnect();
  }
}

function scheduleKafkaReconnect() {
  if (isMockMode || kafkaReconnectTimer) return;
  kafkaRetryAttempt += 1;
  const delayMs = Math.min(30000, 2000 * Math.pow(1.5, Math.min(kafkaRetryAttempt, 8)));
  console.log(`[KAFKA] Reconnecting in ${Math.round(delayMs / 1000)}s (attempt #${kafkaRetryAttempt})...`);

  kafkaReconnectTimer = setTimeout(async () => {
    kafkaReconnectTimer = null;
    if (isMockMode) return;
    try {
      if (kafkaConsumer) {
        await kafkaConsumer.disconnect().catch(() => {});
      }
    } finally {
      startKafkaConsumer();
    }
  }, delayMs);
}

async function stopKafkaConsumer() {
  if (kafkaReconnectTimer) {
    clearTimeout(kafkaReconnectTimer);
    kafkaReconnectTimer = null;
  }
  if (kafkaConsumer) {
    try {
      await kafkaConsumer.disconnect();
    } catch (_) {
      // ignore disconnect errors
    }
    kafkaConsumer = null;
  }
  kafkaConnected = false;
}

// ---------------------------------------------------------------------------
// Express App & HTTP/WebSocket Server
// ---------------------------------------------------------------------------
const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

app.get('/api/status', (_req, res) => {
  res.json({
    app: 'VoltPulse',
    mode: isMockMode ? 'LOCAL SIMULATOR' : 'KAFKA LIVE',
    mock_mode: isMockMode,
    kafka_connected: kafkaConnected,
    consume_topic: CONSUME_TOPIC,
    kafka_group_id: KAFKA_GROUP_ID,
    vehicle_count: latestFleetState.size,
    charging_stations: CHARGING_STATIONS
  });
});

app.get('/api/fleet', (_req, res) => {
  res.json({
    mode: isMockMode ? 'LOCAL SIMULATOR' : 'KAFKA LIVE',
    vehicles: Array.from(latestFleetState.values()),
    alerts: recentAlerts,
    charging_stations: CHARGING_STATIONS
  });
});

// Allow toggling between LOCAL SIMULATOR and KAFKA LIVE from the UI for testing
app.post('/api/mode', async (req, res) => {
  const requestedMock = Boolean(req.body?.mock_mode);
  if (requestedMock === isMockMode) {
    return res.json({
      mode: isMockMode ? 'LOCAL SIMULATOR' : 'KAFKA LIVE',
      mock_mode: isMockMode,
      kafka_connected: kafkaConnected
    });
  }

  isMockMode = requestedMock;
  if (isMockMode) {
    await stopKafkaConsumer();
    startMockGenerator();
  } else {
    stopMockGenerator();
    startKafkaConsumer();
  }

  broadcastModeStatus();
  return res.json({
    mode: isMockMode ? 'LOCAL SIMULATOR' : 'KAFKA LIVE',
    mock_mode: isMockMode,
    kafka_connected: kafkaConnected
  });
});

// Serve Driver Mobile App route (/driver/:asset_id and /driver)
app.get(['/driver', '/driver/:asset_id'], (_req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

function broadcastToClients(payload) {
  const serialized = JSON.stringify(payload);
  for (const client of wss.clients) {
    if (client.readyState === 1) {
      client.send(serialized);
    }
  }
}

function broadcastModeStatus() {
  broadcastToClients({
    type: 'mode_status',
    mode: isMockMode ? 'LOCAL SIMULATOR' : 'KAFKA LIVE',
    mock_mode: isMockMode,
    kafka_connected: kafkaConnected,
    consume_topic: CONSUME_TOPIC,
    kafka_group_id: KAFKA_GROUP_ID
  });
}

wss.on('connection', (ws) => {
  ws.send(
    JSON.stringify({
      type: 'init',
      mode: isMockMode ? 'LOCAL SIMULATOR' : 'KAFKA LIVE',
      mock_mode: isMockMode,
      kafka_connected: kafkaConnected,
      consume_topic: CONSUME_TOPIC,
      kafka_group_id: KAFKA_GROUP_ID,
      charging_stations: CHARGING_STATIONS,
      vehicles: Array.from(latestFleetState.values()),
      alerts: recentAlerts
    })
  );

  // Relay DRIVER_ALERT messages from Fleet Manager to all connected Driver App clients
  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString('utf8'));
      if (msg && msg.type === 'DRIVER_ALERT' && msg.asset_id) {
        const relayPayload = {
          type: 'DRIVER_ALERT',
          asset_id: String(msg.asset_id),
          severity: String(msg.severity || 'WARNING').toUpperCase(),
          title: String(msg.title || 'Fleet Control Safety Advisory'),
          message: String(msg.message || ''),
          timestamp: msg.timestamp || new Date().toISOString()
        };
        console.log(`[DRIVER_ALERT] Relaying dispatch to ${relayPayload.asset_id}: ${relayPayload.title}`);
        broadcastToClients(relayPayload);
      }
    } catch (err) {
      console.error('[WS] Failed to parse incoming client message:', err.message);
    }
  });
});

// ---------------------------------------------------------------------------
// Start Server
// ---------------------------------------------------------------------------
server.listen(PORT, () => {
  console.log(`=============================================================`);
  console.log(` VoltPulse EV Intelligence Platform running on port ${PORT}`);
  console.log(` URL: http://localhost:${PORT}`);
  console.log(` Mode: ${isMockMode ? 'LOCAL SIMULATOR (MOCK_MODE=true)' : 'KAFKA LIVE (MOCK_MODE=false)'}`);
  console.log(` Topic: ${CONSUME_TOPIC} | Group: ${KAFKA_GROUP_ID}`);
  console.log(`=============================================================`);

  if (isMockMode) {
    startMockGenerator();
  } else {
    // Seed initial snapshot so map is populated even before first Kafka message arrives,
    // or wait for live stream
    startMockGenerator();
    stopMockGenerator();
    startKafkaConsumer();
  }
});

// ---------------------------------------------------------------------------
// Graceful Shutdown (Eliminates 30s Kafka Consumer Group Rebalance Freeze)
// ---------------------------------------------------------------------------
let isShuttingDown = false;
async function gracefulShutdown(signal) {
  if (isShuttingDown) return;
  isShuttingDown = true;
  console.log(`\n[SHUTDOWN] Received ${signal}. Disconnecting Kafka consumer cleanly...`);
  stopMockGenerator();
  await stopKafkaConsumer();
  server.close(() => {
    process.exit(0);
  });
  setTimeout(() => process.exit(0), 1500).unref();
}

process.on('SIGINT', () => gracefulShutdown('SIGINT'));
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
