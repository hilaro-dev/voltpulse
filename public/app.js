(() => {
  'use strict';

  // -------------------------------------------------------------------------
  // State Store (Persistent across all view switches)
  // -------------------------------------------------------------------------
  const vehicles = new Map();        // asset_id -> latest enriched telemetry
  const vehicleHistory = new Map();  // asset_id -> Array<{ timeLabel, soc, powerKw, imbalanceMv, tempMaxC }> (max 60)
  const vehicleMarkers = new Map();  // asset_id -> Leaflet marker
  const bmsPersistence = new Map();  // asset_id -> { temp: MetricPersistenceState, imbalance: MetricPersistenceState }
  const activeDischargeBuffers = new Map(); // asset_id -> Array<number> (rolling 30-sample active discharge kW > 0.5)
  const activeChargeBuffers = new Map();    // asset_id -> Array<number> (rolling 30-sample active charge kW > 0.5)

  let alertFeedItems = [];
  let currentView = 'map';           // 'map' | 'diagnostics' | 'alerts'
  let selectedAssetId = 'EV_041';
  let isDriverAppMode = false;
  let driverAssetId = 'EV_041';
  let activeWs = null;
  let quickDrawerOpen = false;
  let activeFilter = 'ALL';
  let activeAlertSeverityFilter = 'ALL';
  let currentMockMode = true;
  let telemetryChart = null;
  let bmsSafetyChart = null;

  const MAX_HISTORY_POINTS = 30;
  const MAX_BMS_HISTORY_POINTS = 60;
  const PERSISTENCE_TICKS = 2;

  const THRESHOLD_PROFILES = {
    DEMO: {
      tempWarnC: 42,
      tempCritC: 45,
      imbWarnMv: 58,
      imbCritMv: 65,
      yImbMax: 80,
      yTempMax: 50
    },
    OEM: {
      tempWarnC: 48,
      tempCritC: 55,
      imbWarnMv: 80,
      imbCritMv: 100,
      yImbMax: 120,
      yTempMax: 60
    }
  };

  let activeThresholdProfile = 'DEMO';
  let TEMP_WARN_C = THRESHOLD_PROFILES.DEMO.tempWarnC;
  let TEMP_CRIT_C = THRESHOLD_PROFILES.DEMO.tempCritC;
  let IMB_WARN_MV = THRESHOLD_PROFILES.DEMO.imbWarnMv;
  let IMB_CRIT_MV = THRESHOLD_PROFILES.DEMO.imbCritMv;

  const BENGALURU_CENTER = [12.9820, 77.6020];
  const DEFAULT_ZOOM = 12;

  const STATUS_COLORS = {
    HEALTHY: '#10b981',
    WARNING: '#f59e0b',
    CRITICAL: '#ef4444'
  };

  // -------------------------------------------------------------------------
  // Frontend Display Logic: Separate BMS Health (Safety) from Battery SoC
  // With 2-Consecutive-Message Persistence per Vehicle per Metric
  // -------------------------------------------------------------------------
  function createMetricPersistenceState() {
    return {
      critStreak: 0,
      warnOrCritStreak: 0,
      warnOnlyStreak: 0,
      healthyStreak: 0,
      confirmedLevel: 'HEALTHY'
    };
  }

  function stepMetricPersistence(mState, rawVal, warnThreshold, critThreshold) {
    if (rawVal >= critThreshold) {
      mState.critStreak += 1;
      mState.warnOrCritStreak += 1;
      mState.warnOnlyStreak = 0;
      mState.healthyStreak = 0;
    } else if (rawVal >= warnThreshold) {
      mState.critStreak = 0;
      mState.warnOrCritStreak += 1;
      mState.warnOnlyStreak += 1;
      mState.healthyStreak = 0;
    } else {
      mState.critStreak = 0;
      mState.warnOrCritStreak = 0;
      mState.warnOnlyStreak = 0;
      mState.healthyStreak += 1;
    }

    if (mState.critStreak >= PERSISTENCE_TICKS) {
      mState.confirmedLevel = 'CRITICAL';
    } else if (mState.warnOrCritStreak >= PERSISTENCE_TICKS) {
      if (mState.confirmedLevel === 'CRITICAL') {
        if (mState.warnOnlyStreak >= PERSISTENCE_TICKS) {
          mState.confirmedLevel = 'WARNING';
        }
      } else {
        mState.confirmedLevel = 'WARNING';
      }
    } else if (mState.healthyStreak >= PERSISTENCE_TICKS) {
      mState.confirmedLevel = 'HEALTHY';
    }

    return mState.confirmedLevel;
  }

  function getVehicleMetrics(v) {
    const bat = v?.battery || {};
    const tempMax = Number(bat.battery_temp_max_c ?? 0);
    const fallbackImb =
      (Number(bat.cell_voltage_max ?? 0) - Number(bat.cell_voltage_min ?? 0)) * 1000;
    const imbalanceMv = Number(
      v?.cell_imbalance_mv ?? v?.intelligence?.cell_imbalance_mv ?? fallbackImb
    );
    return { tempMax, imbalanceMv };
  }

  function evaluateBmsHealth(v) {
    const { tempMax, imbalanceMv } = getVehicleMetrics(v);
    const pState = v?.asset_id ? bmsPersistence.get(v.asset_id) : null;

    const tempLevel = pState ? pState.temp.confirmedLevel : 'HEALTHY';
    const imbLevel = pState ? pState.imbalance.confirmedLevel : 'HEALTHY';

    let status = 'HEALTHY';
    if (tempLevel === 'CRITICAL' || imbLevel === 'CRITICAL') {
      status = 'CRITICAL';
    } else if (tempLevel === 'WARNING' || imbLevel === 'WARNING') {
      status = 'WARNING';
    }

    const hasTempIssue = tempLevel !== 'HEALTHY';
    const hasImbIssue = imbLevel !== 'HEALTHY';
    let cause = '';
    if (hasTempIssue && hasImbIssue) {
      cause = 'Temp + Imbalance';
    } else if (hasTempIssue) {
      cause = 'High Temp';
    } else if (hasImbIssue) {
      cause = 'Cell Imbalance';
    }

    return {
      status,
      cause,
      color: STATUS_COLORS[status] || STATUS_COLORS.HEALTHY,
      tempLevel,
      imbLevel,
      tempMax,
      imbalanceMv
    };
  }

  function recordIncomingVehicle(v) {
    if (!v || !v.asset_id) return;
    const prevVehicle = vehicles.get(v.asset_id);
    const prevSoc = prevVehicle
      ? Number(prevVehicle.battery?.state_of_charge_pct)
      : undefined;
    v._prevSoc = Number.isFinite(prevSoc) ? prevSoc : undefined;

    if (!bmsPersistence.has(v.asset_id)) {
      bmsPersistence.set(v.asset_id, {
        temp: createMetricPersistenceState(),
        imbalance: createMetricPersistenceState()
      });
    }
    const pState = bmsPersistence.get(v.asset_id);
    const { tempMax, imbalanceMv } = getVehicleMetrics(v);
    stepMetricPersistence(pState.temp, tempMax, TEMP_WARN_C, TEMP_CRIT_C);
    stepMetricPersistence(pState.imbalance, imbalanceMv, IMB_WARN_MV, IMB_CRIT_MV);

    vehicles.set(v.asset_id, v);

    // Update rolling 30-sample (60-second) active discharge / charge power buffers
    const charge = evaluateBatteryCharge(v);
    const rawPowerKw = Number(
      v?.live_power_kw ?? v?.intelligence?.live_power_kw ?? 0
    );

    if (charge.isCharging) {
      const chgPowerKw =
        Math.abs(rawPowerKw) > 0.5
          ? Math.abs(rawPowerKw)
          : Number(v?.charging?.charging_power_kw ?? 0);
      if (chgPowerKw > 0.5) {
        if (!activeChargeBuffers.has(v.asset_id)) {
          activeChargeBuffers.set(v.asset_id, []);
        }
        const chgBuf = activeChargeBuffers.get(v.asset_id);
        chgBuf.push(chgPowerKw);
        if (chgBuf.length > MAX_HISTORY_POINTS) {
          chgBuf.shift();
        }
      }
    } else if (rawPowerKw > 0.5) {
      if (!activeDischargeBuffers.has(v.asset_id)) {
        activeDischargeBuffers.set(v.asset_id, []);
      }
      const disBuf = activeDischargeBuffers.get(v.asset_id);
      disBuf.push(rawPowerKw);
      if (disBuf.length > MAX_HISTORY_POINTS) {
        disBuf.shift();
      }
    }
  }

  // -------------------------------------------------------------------------
  // Physics-Based Time-to-Empty (TTE) & Time-to-Full (TTF) Prediction Engine
  // -------------------------------------------------------------------------
  function formatDurationMinutes(totalMinutes) {
    const mins = Math.max(1, Math.round(totalMinutes));
    const h = Math.floor(mins / 60);
    const m = mins % 60;
    return h > 0 ? `${h}h ${m}m` : `${m}m`;
  }

  function formatProjectedClockTime(minutesFromNow, refTimestamp) {
    const baseMs = refTimestamp ? Date.parse(refTimestamp) || Date.now() : Date.now();
    const projectedDate = new Date(baseMs + Math.max(1, minutesFromNow) * 60 * 1000);
    const hh = String(projectedDate.getHours()).padStart(2, '0');
    const mm = String(projectedDate.getMinutes()).padStart(2, '0');
    return `~${hh}:${mm}`;
  }

  function evaluateRuntimeForecast(v) {
    const bat = v?.battery || {};
    const socPct = Math.max(0, Math.min(100, Number(bat.state_of_charge_pct ?? 0)));
    const rawSoh = Number(bat.state_of_health_pct);
    const sohPct = Number.isFinite(rawSoh) && rawSoh > 0 ? rawSoh : 96;
    const tempMaxC = Number(bat.battery_temp_max_c ?? 35);

    // Usable remaining energy: (state_of_charge_pct / 100) * (40.5 * (soh_pct / 100))
    const usablePackCapacityKwh = 40.5 * (sohPct / 100);
    const remainingKwh = (socPct / 100) * usablePackCapacityKwh;

    // Realistic thermal efficiency factor: 0.92 if battery_temp_max_c > 42 or < 10, else 1.0
    const thermalFactor = tempMaxC > 42 || tempMaxC < 10 ? 0.92 : 1.0;
    const effectiveRemainingKwh = remainingKwh * thermalFactor;

    const charge = evaluateBatteryCharge(v);
    const rawPowerKw = Number(
      v?.live_power_kw ?? v?.intelligence?.live_power_kw ?? 0
    );

    if (charge.isCharging) {
      // Time-to-Full (Time to 80%, or Time to 100% if already >= 80%)
      const targetSocPct = socPct < 80 ? 80 : 100;
      const chgBuf = activeChargeBuffers.get(v?.asset_id) || [];
      let avgChargeKw = 22.0;
      if (chgBuf.length >= 1) {
        avgChargeKw = chgBuf.reduce((acc, val) => acc + val, 0) / chgBuf.length;
      } else if (Math.abs(rawPowerKw) > 0.5) {
        avgChargeKw = Math.abs(rawPowerKw);
      } else if (Number(v?.charging?.charging_power_kw) > 0.5) {
        avgChargeKw = Number(v.charging.charging_power_kw);
      }

      const deltaSocPct = Math.max(0.2, targetSocPct - socPct);
      const energyToTargetKwh = (deltaSocPct / 100) * usablePackCapacityKwh;
      const ttfMinutes = Math.max(
        1,
        Math.round((energyToTargetKwh / (avgChargeKw * thermalFactor)) * 60)
      );
      const formattedDuration = formatDurationMinutes(ttfMinutes);
      const compactLabel = `${targetSocPct}% in ${formattedDuration}`;
      const projectedClock = formatProjectedClockTime(ttfMinutes, v?.timestamp);

      return {
        isCharging: true,
        targetSocPct,
        minutes: ttfMinutes,
        formattedDuration,
        compactLabel,
        remainingKwh,
        effectiveRemainingKwh,
        energyToTargetKwh,
        avgPowerKw: avgChargeKw,
        sampleCount: chgBuf.length,
        usedBaselineFallback: false,
        thermalFactor,
        projectedClock
      };
    }

    // Time-to-Empty (TTE) using rolling 30-sample (60-second) active discharge buffer (> 0.5 kW)
    const disBuf = activeDischargeBuffers.get(v?.asset_id) || [];
    const usedBaselineFallback = disBuf.length < 3;
    const avgDischargeKw = usedBaselineFallback
      ? 8.5
      : disBuf.reduce((acc, val) => acc + val, 0) / disBuf.length;

    const tteMinutes = Math.max(
      1,
      Math.round(((remainingKwh * thermalFactor) / avgDischargeKw) * 60)
    );
    const formattedDuration = formatDurationMinutes(tteMinutes);
    const compactLabel = `Est. ${formattedDuration} left`;
    const projectedClock = formatProjectedClockTime(tteMinutes, v?.timestamp);

    return {
      isCharging: false,
      targetSocPct: 0,
      minutes: tteMinutes,
      formattedDuration,
      compactLabel,
      remainingKwh,
      effectiveRemainingKwh,
      avgPowerKw: avgDischargeKw,
      sampleCount: disBuf.length,
      usedBaselineFallback,
      thermalFactor,
      projectedClock
    };
  }

  function evaluateBatteryCharge(v) {
    const soc = Number(v?.battery?.state_of_charge_pct ?? 0);
    const rawIsCharging = v?.charging?.is_charging === true;
    const liveSpeedKmh = Number(
      v?.live_speed_kmh ?? v?.intelligence?.live_speed_kmh ?? 0
    );
    const isStationary = liveSpeedKmh <= 2;
    const socNotDecreased =
      v?._prevSoc === undefined || soc >= v._prevSoc;
    const isCharging = rawIsCharging && isStationary && socNotDecreased;

    let color = '#10b981'; // Green when SoC > 25%
    if (soc <= 15) {
      color = '#ef4444'; // Red near-empty when SoC <= 15%
    } else if (soc <= 25) {
      color = '#f59e0b'; // Yellow/amber half-low when SoC is 16%–25%
    }

    return {
      soc,
      isCharging,
      color
    };
  }

  function buildBatterySvg(socPct, isCharging, compact = false) {
    let color = '#10b981';
    let fillWidth = Math.max(4.2, Math.min(14.6, (Math.min(100, Math.max(0, socPct)) / 100) * 14.6));

    if (socPct <= 15) {
      color = '#ef4444';
      fillWidth = 2.6;
    } else if (socPct <= 25) {
      color = '#f59e0b';
      fillWidth = 6.8;
    }

    const widthPx = compact ? 16 : 22;
    const heightPx = compact ? 10 : 13;

    const boltOverlay = isCharging
      ? `<polygon points="11.7,0.5 6.5,7.4 10.3,7.4 9.1,13.5 14.5,6.6 10.7,6.6" fill="#ffffff" stroke="#0c0d0f" stroke-width="1.35" stroke-linejoin="round" />`
      : '';

    return `
      <svg class="battery-svg-icon" width="${widthPx}" height="${heightPx}" viewBox="0 0 24 14" fill="none" xmlns="http://www.w3.org/2000/svg" aria-hidden="true">
        <rect x="1.2" y="2" width="18.6" height="10" rx="2" fill="#0c0d0f" stroke="${color}" stroke-width="1.5" />
        <path d="M20.6 4.7h1.4a0.9 0.9 0 0 1 0.9 0.9v2.8a0.9 0.9 0 0 1-0.9 0.9h-1.4V4.7z" fill="${color}" />
        <rect x="3.2" y="4" width="${fillWidth.toFixed(1)}" height="6" rx="1" fill="${color}" />
        ${boltOverlay}
      </svg>
    `;
  }

  // -------------------------------------------------------------------------
  // DOM References
  // -------------------------------------------------------------------------
  const elKpiFleetOnline = document.getElementById('kpi-fleet-online');
  const elKpiAvgSoc = document.getElementById('kpi-avg-soc');
  const elKpiActiveAlerts = document.getElementById('kpi-active-alerts');
  const elKpiCriticalSub = document.getElementById('kpi-critical-sub');
  const elKpiTotalRegen = document.getElementById('kpi-total-regen');

  const elConnectionBadge = document.getElementById('connection-badge');
  const elConnectionText = document.getElementById('connection-text');
  const elModeSwitchBtn = document.getElementById('mode-switch-btn');

  const elNavRailBtns = document.querySelectorAll('.nav-rail-btn');
  const elNavAlertBadge = document.getElementById('nav-alert-badge');
  const elViewMap = document.getElementById('view-map');
  const elViewDiagnostics = document.getElementById('view-diagnostics');
  const elViewAlerts = document.getElementById('view-alerts');

  const elFleetCountPill = document.getElementById('fleet-count-pill');
  const elFleetList = document.getElementById('fleet-list');
  const elFleetFilters = document.getElementById('fleet-filters');
  const elResetMapBtn = document.getElementById('reset-map-btn');

  const elQuickDrawer = document.getElementById('map-quick-drawer');
  const elCloseQuickDrawerBtn = document.getElementById('close-quick-drawer-btn');
  const elOpenFullDiagBtn = document.getElementById('open-full-diag-btn');

  const elDiagVehiclePills = document.getElementById('diag-vehicle-pills');

  const elAlertFeedCount = document.getElementById('alert-feed-count');
  const elAlertFeed = document.getElementById('alert-feed');
  const elAlertSeverityFilters = document.getElementById('alert-severity-filters');
  const elAckAllAlertsBtn = document.getElementById('ack-all-alerts-btn');
  const elClearAlertsBtn = document.getElementById('clear-alerts-btn');

  // -------------------------------------------------------------------------
  // Multi-View Navigation Controller
  // -------------------------------------------------------------------------
  function switchView(viewName, targetAssetId) {
    if (targetAssetId && vehicles.has(targetAssetId)) {
      selectedAssetId = targetAssetId;
    } else if (!selectedAssetId || !vehicles.has(selectedAssetId)) {
      const firstId = Array.from(vehicles.keys()).sort()[0];
      if (firstId) selectedAssetId = firstId;
    }

    currentView = viewName;

    for (const btn of elNavRailBtns) {
      btn.classList.toggle('active', btn.dataset.view === viewName);
    }

    elViewMap.classList.toggle('active', viewName === 'map');
    elViewDiagnostics.classList.toggle('active', viewName === 'diagnostics');
    elViewAlerts.classList.toggle('active', viewName === 'alerts');

    if (viewName === 'map') {
      requestAnimationFrame(() => {
        map.invalidateSize();
        for (const v of vehicles.values()) {
          updateVehicleMarker(v);
        }
        renderFleetList();
        if (quickDrawerOpen) {
          updateQuickDrawer();
        }
      });
    } else if (viewName === 'diagnostics') {
      renderDiagnosticsVehiclePills();
      updateDiagnosticsView();
      requestAnimationFrame(() => {
        if (telemetryChart) telemetryChart.resize();
        if (bmsSafetyChart) bmsSafetyChart.resize();
        updateDiagnosticsView();
      });
    } else if (viewName === 'alerts') {
      renderAlertFeed();
    }
  }

  for (const btn of elNavRailBtns) {
    btn.addEventListener('click', () => {
      switchView(btn.dataset.view || 'map');
    });
  }

  // -------------------------------------------------------------------------
  // Initialize Full-Screen Dark Leaflet Map Centered on Bengaluru
  // -------------------------------------------------------------------------
  const map = L.map('map', {
    center: BENGALURU_CENTER,
    zoom: DEFAULT_ZOOM,
    zoomControl: false
  });

  L.control.zoom({ position: 'bottomright' }).addTo(map);

  L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
    attribution: '© OpenStreetMap contributors',
    maxZoom: 19
  }).addTo(map);

  elResetMapBtn.addEventListener('click', () => {
    map.flyTo(BENGALURU_CENTER, DEFAULT_ZOOM, { duration: 0.7 });
  });

  // -------------------------------------------------------------------------
  // Initialize Both Chart.js Graphs in Diagnostics View
  // -------------------------------------------------------------------------
  function initCharts() {
    const ctx = document.getElementById('telemetry-chart').getContext('2d');
    telemetryChart = new Chart(ctx, {
      type: 'line',
      data: {
        labels: [],
        datasets: [
          {
            label: 'SoC (%)',
            data: [],
            borderColor: '#10b981',
            backgroundColor: 'transparent',
            borderWidth: 1.75,
            pointRadius: 0,
            tension: 0.3,
            fill: false,
            yAxisID: 'ySoc'
          },
          {
            label: 'Power (kW)',
            data: [],
            borderColor: '#3b82f6',
            backgroundColor: 'transparent',
            borderWidth: 1.75,
            pointRadius: 0,
            tension: 0.3,
            fill: false,
            yAxisID: 'yPower'
          }
        ]
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        interaction: {
          mode: 'index',
          intersect: false
        },
        plugins: {
          legend: {
            display: true,
            position: 'top',
            align: 'end',
            labels: {
              color: '#a1a1aa',
              boxWidth: 10,
              boxHeight: 2,
              font: {
                family: "'Inter', sans-serif",
                size: 10
              }
            }
          },
          tooltip: {
            backgroundColor: '#141518',
            borderColor: '#26282e',
            borderWidth: 1,
            titleFont: { family: "'JetBrains Mono', monospace", size: 10 },
            bodyFont: { family: "'JetBrains Mono', monospace", size: 11 }
          }
        },
        scales: {
          x: {
            display: true,
            grid: { color: '#22242a' },
            ticks: {
              color: '#71717a',
              maxTicksLimit: 6,
              font: { family: "'JetBrains Mono', monospace", size: 9 }
            }
          },
          ySoc: {
            type: 'linear',
            position: 'left',
            min: 0,
            max: 100,
            grid: { color: '#22242a' },
            ticks: {
              color: '#71717a',
              stepSize: 25,
              font: { family: "'JetBrains Mono', monospace", size: 9 },
              callback: (v) => `${v}%`
            }
          },
          yPower: {
            type: 'linear',
            position: 'right',
            grid: { drawOnChartArea: false },
            ticks: {
              color: '#71717a',
              maxTicksLimit: 5,
              font: { family: "'JetBrains Mono', monospace", size: 9 },
              callback: (v) => `${v}kW`
            }
          }
        }
      }
    });

    // Second Chart: BMS Safety Telemetry (Cell Imbalance mV & Max Temp °C over last 60 samples)
    const bmsCanvas = document.getElementById('bms-safety-chart');
    if (bmsCanvas) {
      const bmsCtx = bmsCanvas.getContext('2d');

      const bmsThresholdLinesPlugin = {
        id: 'bmsThresholdLines',
        beforeDatasetsDraw(chart) {
          const { ctx: c, chartArea, scales } = chart;
          if (!chartArea || !scales.yTemp) return;

          const yTempCritPx = scales.yTemp.getPixelForValue(TEMP_CRIT_C);
          const yTempWarnPx = scales.yTemp.getPixelForValue(TEMP_WARN_C);
          const bandTop = Math.max(chartArea.top, Math.min(yTempCritPx, yTempWarnPx));
          const bandBottom = Math.min(chartArea.bottom, Math.max(yTempCritPx, yTempWarnPx));

          if (bandBottom > bandTop) {
            c.save();
            c.fillStyle = 'rgba(244, 63, 94, 0.08)';
            c.fillRect(
              chartArea.left,
              bandTop,
              chartArea.right - chartArea.left,
              bandBottom - bandTop
            );
            c.restore();
          }
        },
        afterDatasetsDraw(chart) {
          const { ctx: c, chartArea, scales } = chart;
          if (!chartArea || !scales.yImbalance || !scales.yTemp) return;

          c.save();

          // 1. Critical Cell Imbalance cutoff (left Y-axis, amber)
          const yImbPx = scales.yImbalance.getPixelForValue(IMB_CRIT_MV);
          if (yImbPx >= chartArea.top && yImbPx <= chartArea.bottom) {
            c.beginPath();
            c.setLineDash([4, 4]);
            c.strokeStyle = 'rgba(245, 158, 11, 0.55)';
            c.lineWidth = 1.2;
            c.moveTo(chartArea.left, yImbPx);
            c.lineTo(chartArea.right, yImbPx);
            c.stroke();

            c.font = "9px 'JetBrains Mono', monospace";
            c.fillStyle = 'rgba(245, 158, 11, 0.85)';
            c.textAlign = 'left';
            c.fillText(`${IMB_CRIT_MV}mV CRIT`, chartArea.left + 4, yImbPx - 3);
          }

          // 2. Critical Max Pack Temp cutoff (right Y-axis, coral/red)
          const yTempCritPx = scales.yTemp.getPixelForValue(TEMP_CRIT_C);
          if (yTempCritPx >= chartArea.top && yTempCritPx <= chartArea.bottom) {
            c.beginPath();
            c.setLineDash([4, 4]);
            c.strokeStyle = 'rgba(244, 63, 94, 0.65)';
            c.lineWidth = 1.2;
            c.moveTo(chartArea.left, yTempCritPx);
            c.lineTo(chartArea.right, yTempCritPx);
            c.stroke();

            c.font = "9px 'JetBrains Mono', monospace";
            c.fillStyle = 'rgba(244, 63, 94, 0.90)';
            c.textAlign = 'right';
            c.fillText(`${TEMP_CRIT_C}°C CRIT`, chartArea.right - 4, yTempCritPx - 3);
          }

          // 3. Warning Max Pack Temp cutoff (dotted reference line on right Y-axis, soft red/coral)
          const yTempWarnPx = scales.yTemp.getPixelForValue(TEMP_WARN_C);
          if (yTempWarnPx >= chartArea.top && yTempWarnPx <= chartArea.bottom) {
            c.beginPath();
            c.setLineDash([2, 3]);
            c.strokeStyle = 'rgba(244, 63, 94, 0.60)';
            c.lineWidth = 1.1;
            c.moveTo(chartArea.left, yTempWarnPx);
            c.lineTo(chartArea.right, yTempWarnPx);
            c.stroke();

            c.font = "9px 'JetBrains Mono', monospace";
            c.fillStyle = 'rgba(244, 63, 94, 0.85)';
            c.textAlign = 'right';
            c.fillText(`${TEMP_WARN_C}°C WARN`, chartArea.right - 4, yTempWarnPx + 10);
          }

          c.restore();
        }
      };

      bmsSafetyChart = new Chart(bmsCtx, {
        type: 'line',
        plugins: [bmsThresholdLinesPlugin],
        data: {
          labels: [],
          datasets: [
            {
              label: 'Imbalance (mV)',
              data: [],
              borderColor: '#f59e0b',
              backgroundColor: 'transparent',
              borderWidth: 1.75,
              pointRadius: 0,
              tension: 0.3,
              fill: false,
              yAxisID: 'yImbalance'
            },
            {
              label: 'Max Temp (°C)',
              data: [],
              borderColor: '#f43f5e',
              backgroundColor: 'transparent',
              borderWidth: 1.75,
              pointRadius: 0,
              tension: 0.3,
              fill: false,
              yAxisID: 'yTemp'
            }
          ]
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          animation: false,
          interaction: {
            mode: 'index',
            intersect: false
          },
          plugins: {
            legend: {
              display: true,
              position: 'top',
              align: 'end',
              labels: {
                color: '#a1a1aa',
                boxWidth: 10,
                boxHeight: 2,
                font: {
                  family: "'Inter', sans-serif",
                  size: 10
                }
              }
            },
            tooltip: {
              backgroundColor: '#141518',
              borderColor: '#26282e',
              borderWidth: 1,
              titleFont: { family: "'JetBrains Mono', monospace", size: 10 },
              bodyFont: { family: "'JetBrains Mono', monospace", size: 11 }
            }
          },
          scales: {
            x: {
              display: true,
              grid: { color: '#22242a' },
              ticks: {
                color: '#71717a',
                maxTicksLimit: 6,
                font: { family: "'JetBrains Mono', monospace", size: 9 }
              }
            },
            yImbalance: {
              type: 'linear',
              position: 'left',
              min: 0,
              max: 80,
              grid: { color: '#22242a' },
              ticks: {
                color: '#71717a',
                stepSize: 20,
                font: { family: "'JetBrains Mono', monospace", size: 9 },
                callback: (v) => `${v}mV`
              }
            },
            yTemp: {
              type: 'linear',
              position: 'right',
              min: 30,
              max: 50,
              grid: { drawOnChartArea: false },
              ticks: {
                color: '#71717a',
                stepSize: 5,
                font: { family: "'JetBrains Mono', monospace", size: 9 },
                callback: (v) => `${v}°C`
              }
            }
          }
        }
      });
    }
  }

  initCharts();

  // -------------------------------------------------------------------------
  // Threshold Profile Toggle (DEMO vs. OEM)
  // -------------------------------------------------------------------------
  const elThresholdProfileToggle = document.getElementById('threshold-profile-toggle');
  const elBmsChartTag = document.getElementById('insp-bms-chart-tag');

  function applyThresholdProfile(profileKey) {
    const profile = THRESHOLD_PROFILES[profileKey];
    if (!profile) return;

    activeThresholdProfile = profileKey;
    TEMP_WARN_C = profile.tempWarnC;
    TEMP_CRIT_C = profile.tempCritC;
    IMB_WARN_MV = profile.imbWarnMv;
    IMB_CRIT_MV = profile.imbCritMv;

    if (elBmsChartTag) {
      elBmsChartTag.innerHTML = `WARN ${TEMP_WARN_C}°C / CRIT ${TEMP_CRIT_C}°C &middot; ${IMB_CRIT_MV}mV`;
    }

    if (elThresholdProfileToggle) {
      for (const btn of elThresholdProfileToggle.querySelectorAll('.profile-opt')) {
        btn.classList.toggle('active', btn.dataset.profile === profileKey);
      }
    }

    const prevAckMap = new Map(alertFeedItems.map((item) => [item.key, Boolean(item.acknowledged)]));
    bmsPersistence.clear();
    alertFeedItems = [];

    for (const [assetId, v] of vehicles.entries()) {
      const pState = {
        temp: createMetricPersistenceState(),
        imbalance: createMetricPersistenceState()
      };
      const hist = vehicleHistory.get(assetId) || [];
      if (hist.length > 0) {
        for (const sample of hist) {
          stepMetricPersistence(pState.temp, sample.tempMaxC, TEMP_WARN_C, TEMP_CRIT_C);
          stepMetricPersistence(pState.imbalance, sample.imbalanceMv, IMB_WARN_MV, IMB_CRIT_MV);
        }
      } else {
        const { tempMax, imbalanceMv } = getVehicleMetrics(v);
        stepMetricPersistence(pState.temp, tempMax, TEMP_WARN_C, TEMP_CRIT_C);
        stepMetricPersistence(pState.imbalance, imbalanceMv, IMB_WARN_MV, IMB_CRIT_MV);
      }
      bmsPersistence.set(assetId, pState);
      updateVehicleMarker(v);
      ingestAlertsFromTelemetry(v);
    }

    for (const item of alertFeedItems) {
      if (prevAckMap.get(item.key)) {
        item.acknowledged = true;
      }
    }

    if (bmsSafetyChart) {
      bmsSafetyChart.options.scales.yImbalance.max = profile.yImbMax;
      bmsSafetyChart.options.scales.yTemp.max = profile.yTempMax;
      bmsSafetyChart.update('none');
    }

    updateTopKpis();
    renderFleetList();
    renderDiagnosticsVehiclePills();
    renderAlertFeed();
    if (quickDrawerOpen) updateQuickDrawer();
    updateDiagnosticsView();
  }

  if (elThresholdProfileToggle) {
    elThresholdProfileToggle.addEventListener('click', (e) => {
      const btn = e.target.closest('.profile-opt');
      if (!btn || !btn.dataset.profile) return;
      if (btn.dataset.profile !== activeThresholdProfile) {
        applyThresholdProfile(btn.dataset.profile);
      }
    });
  }

  // -------------------------------------------------------------------------
  // Vehicle Map Marker Creation & Smooth Updates
  // -------------------------------------------------------------------------
  function buildVehicleMarkerIcon(v, isSelected) {
    const bms = evaluateBmsHealth(v);
    const charge = evaluateBatteryCharge(v);
    const color = bms.color;
    const shortNum = (v.asset_id || 'EV').replace('EV_', '');
    const socRounded = charge.soc.toFixed(0);
    const compactBatterySvg = buildBatterySvg(charge.soc, charge.isCharging, true);

    const html = `
      <div class="ev-marker-wrapper ${isSelected ? 'selected' : ''}" style="color: ${color}">
        <div class="ev-marker-ring" style="background: ${color}"></div>
        <div class="ev-marker-core" style="border-color: ${color}">
          ${shortNum}
        </div>
        <div class="ev-marker-battery-pin" title="SoC: ${charge.soc.toFixed(1)}%${charge.isCharging ? ' (Charging)' : ''}">
          ${compactBatterySvg}
        </div>
        <div class="ev-marker-label">${v.asset_id} &middot; ${socRounded}%</div>
      </div>
    `;

    return L.divIcon({
      className: 'custom-ev-icon',
      html,
      iconSize: [40, 40],
      iconAnchor: [20, 20]
    });
  }

  function updateVehicleMarker(v) {
    const lat = Number(v.location?.latitude);
    const lng = Number(v.location?.longitude);
    if (!Number.isFinite(lat) || !Number.isFinite(lng)) return;

    const isSelected = v.asset_id === selectedAssetId && quickDrawerOpen;
    const icon = buildVehicleMarkerIcon(v, isSelected);

    if (vehicleMarkers.has(v.asset_id)) {
      const marker = vehicleMarkers.get(v.asset_id);
      marker.setLatLng([lat, lng]);
      marker.setIcon(icon);
    } else {
      const marker = L.marker([lat, lng], { icon, zIndexOffset: 500 }).addTo(map);
      marker.on('click', () => {
        openQuickDrawerForVehicle(v.asset_id);
      });
      vehicleMarkers.set(v.asset_id, marker);
    }
  }

  // -------------------------------------------------------------------------
  // Record Vehicle History (Last 60 Samples for BMS Safety & 30 for SoC/Power)
  // -------------------------------------------------------------------------
  function pushVehicleHistorySample(v) {
    const id = v.asset_id;
    if (!vehicleHistory.has(id)) {
      vehicleHistory.set(id, []);
    }
    const hist = vehicleHistory.get(id);
    const dateObj = v.timestamp ? new Date(v.timestamp) : new Date();
    const timeLabel = dateObj.toTimeString().slice(0, 8);
    const soc = Number(v.battery?.state_of_charge_pct ?? 0);
    const powerKw = Number(v.live_power_kw ?? v.intelligence?.live_power_kw ?? 0);
    const { tempMax, imbalanceMv } = getVehicleMetrics(v);

    hist.push({
      timeLabel,
      soc,
      powerKw,
      imbalanceMv,
      tempMaxC: tempMax
    });
    if (hist.length > MAX_BMS_HISTORY_POINTS) {
      hist.shift();
    }
  }

  // -------------------------------------------------------------------------
  // Top KPI Bar Update
  // -------------------------------------------------------------------------
  function updateTopKpis() {
    const list = Array.from(vehicles.values());
    const count = list.length;
    elKpiFleetOnline.textContent = String(count);

    if (count === 0) {
      elKpiAvgSoc.textContent = '0.0%';
      elKpiActiveAlerts.textContent = '0';
      elKpiCriticalSub.textContent = '0 crit';
      elKpiTotalRegen.textContent = '0.00';
      return;
    }

    let totalSoc = 0;
    let alertVehicles = 0;
    let criticalVehicles = 0;
    let totalRegen = 0;

    for (const v of list) {
      totalSoc += Number(v.battery?.state_of_charge_pct ?? 0);
      totalRegen += Number(v.energy?.regen_energy_kwh ?? 0);
      const bms = evaluateBmsHealth(v);
      if (bms.status === 'CRITICAL') {
        alertVehicles += 1;
        criticalVehicles += 1;
      } else if (bms.status === 'WARNING') {
        alertVehicles += 1;
      }
    }

    const avgSoc = totalSoc / count;
    elKpiAvgSoc.textContent = `${avgSoc.toFixed(1)}%`;
    elKpiActiveAlerts.textContent = String(alertVehicles);
    elKpiActiveAlerts.style.color =
      criticalVehicles > 0 ? '#ef4444' : alertVehicles > 0 ? '#f59e0b' : '#f4f4f5';
    elKpiCriticalSub.textContent = `${criticalVehicles} crit`;
    elKpiTotalRegen.textContent = totalRegen.toFixed(2);
  }

  // -------------------------------------------------------------------------
  // Connection Badge Update (KAFKA LIVE vs LOCAL SIMULATOR)
  // -------------------------------------------------------------------------
  function updateConnectionBadge(mode, mockMode, kafkaConnected) {
    currentMockMode = Boolean(mockMode);
    elConnectionBadge.classList.remove('simulator', 'kafka-live', 'kafka-connecting');

    if (currentMockMode || mode === 'LOCAL SIMULATOR') {
      elConnectionBadge.classList.add('simulator');
      elConnectionText.textContent = 'LOCAL SIMULATOR';
      elModeSwitchBtn.textContent = 'Use Kafka Live';
    } else {
      if (kafkaConnected) {
        elConnectionBadge.classList.add('kafka-live');
        elConnectionText.textContent = 'KAFKA LIVE';
      } else {
        elConnectionBadge.classList.add('kafka-connecting');
        elConnectionText.textContent = 'KAFKA RECONNECTING';
      }
      elModeSwitchBtn.textContent = 'Use Simulator';
    }
  }

  async function toggleStreamMode() {
    try {
      const res = await fetch('/api/mode', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ mock_mode: !currentMockMode })
      });
      const data = await res.json();
      updateConnectionBadge(data.mode, data.mock_mode, data.kafka_connected);
    } catch (err) {
      console.error('Failed to switch mode:', err);
    }
  }

  elModeSwitchBtn.addEventListener('click', toggleStreamMode);
  elConnectionBadge.addEventListener('click', toggleStreamMode);

  // -------------------------------------------------------------------------
  // View 1: Map Left Fleet List Overlay & Right Quick-Summary Drawer
  // -------------------------------------------------------------------------
  function renderFleetList() {
    const sorted = Array.from(vehicles.values()).sort((a, b) =>
      String(a.asset_id).localeCompare(String(b.asset_id))
    );

    elFleetCountPill.textContent = String(sorted.length);

    const filtered = sorted.filter((v) => {
      const bms = evaluateBmsHealth(v);
      const charge = evaluateBatteryCharge(v);
      if (activeFilter === 'ALL') return true;
      if (activeFilter === 'HEALTHY') return bms.status === 'HEALTHY';
      if (activeFilter === 'CHARGING') return charge.isCharging;
      if (activeFilter === 'ALERT') return bms.status === 'WARNING' || bms.status === 'CRITICAL';
      return true;
    });

    elFleetList.innerHTML = '';

    for (const v of filtered) {
      const bms = evaluateBmsHealth(v);
      const charge = evaluateBatteryCharge(v);
      const status = bms.status;
      const statusClass = `status-${status.toLowerCase()}`;
      const soc = charge.soc;
      const socColor = charge.color;
      const batteryIconSvg = buildBatterySvg(soc, charge.isCharging, false);

      const trueRange = Number(v.true_range_km ?? v.intelligence?.true_range_km ?? 0);
      const runtime = evaluateRuntimeForecast(v);

      const isSelected = v.asset_id === selectedAssetId && quickDrawerOpen;
      const card = document.createElement('div');
      card.className = `vehicle-card border-${status} ${isSelected ? 'selected' : ''}`;

      const causeSubHtml =
        status !== 'HEALTHY' && bms.cause
          ? `<span class="bms-cause-sub">${bms.cause}</span>`
          : '';

      card.innerHTML = `
        <div class="vc-top">
          <div class="vc-id-group">
            <span class="vc-id mono">${v.asset_id}</span>
            <span class="vc-model">${v.make_model || 'Electric Vehicle'}</span>
          </div>
          <div class="bms-badge-stack">
            <span class="status-badge ${statusClass} mono">${status}</span>
            ${causeSubHtml}
          </div>
        </div>

        <div class="vc-soc-row">
          <div class="soc-bar-track">
            <div class="soc-bar-fill" style="width: ${Math.min(100, Math.max(0, soc))}%; background: ${socColor}"></div>
          </div>
          <div class="vc-soc-readout">
            <span class="battery-svg-wrap">${batteryIconSvg}</span>
            <span class="vc-soc-text mono" style="color: ${socColor}">${soc.toFixed(1)}%</span>
          </div>
        </div>

        <div class="vc-bottom">
          <span class="vc-metric-pair">Range <strong class="mono">${trueRange.toFixed(1)} km</strong></span>
          <span class="vc-metric-pair mono"><strong>${runtime.compactLabel}</strong></span>
        </div>
      `;

      card.addEventListener('click', () => {
        openQuickDrawerForVehicle(v.asset_id);
      });

      elFleetList.appendChild(card);
    }
  }

  elFleetFilters.addEventListener('click', (e) => {
    const btn = e.target.closest('.filter-pill');
    if (!btn) return;
    activeFilter = btn.dataset.filter || 'ALL';
    for (const pill of elFleetFilters.querySelectorAll('.filter-pill')) {
      pill.classList.toggle('active', pill === btn);
    }
    renderFleetList();
  });

  function openQuickDrawerForVehicle(assetId) {
    selectedAssetId = assetId;
    quickDrawerOpen = true;
    elQuickDrawer.classList.add('open');
    elQuickDrawer.setAttribute('aria-hidden', 'false');

    for (const v of vehicles.values()) {
      updateVehicleMarker(v);
    }
    renderFleetList();
    updateQuickDrawer();

    const v = vehicles.get(assetId);
    if (v && v.location) {
      map.panTo([Number(v.location.latitude), Number(v.location.longitude)], {
        animate: true,
        duration: 0.35
      });
    }
  }

  function closeQuickDrawer() {
    quickDrawerOpen = false;
    elQuickDrawer.classList.remove('open');
    elQuickDrawer.setAttribute('aria-hidden', 'true');
    for (const v of vehicles.values()) {
      updateVehicleMarker(v);
    }
    renderFleetList();
  }

  elCloseQuickDrawerBtn.addEventListener('click', closeQuickDrawer);

  elOpenFullDiagBtn.addEventListener('click', () => {
    switchView('diagnostics', selectedAssetId);
  });

  function updateQuickDrawer() {
    if (!quickDrawerOpen || !selectedAssetId || !vehicles.has(selectedAssetId)) return;

    const v = vehicles.get(selectedAssetId);
    const bat = v.battery || {};
    const intel = v.intelligence || {};
    const bms = evaluateBmsHealth(v);
    const charge = evaluateBatteryCharge(v);

    const status = bms.status;
    const statusClass = `status-${status.toLowerCase()}`;

    document.getElementById('qd-asset-id').textContent = v.asset_id;
    const badgeEl = document.getElementById('qd-status-badge');
    badgeEl.textContent = status;
    badgeEl.className = `status-badge ${statusClass} mono`;

    const causeEl = document.getElementById('qd-status-cause');
    if (status !== 'HEALTHY' && bms.cause) {
      causeEl.textContent = bms.cause;
      causeEl.classList.remove('hidden');
    } else {
      causeEl.textContent = '';
      causeEl.classList.add('hidden');
    }

    document.getElementById('qd-make-model').textContent = v.make_model || 'Electric Vehicle';
    document.getElementById('qd-device-id').textContent = v.device_id || 'BMS_UNIT';

    document.getElementById('qd-battery-icon').innerHTML = buildBatterySvg(
      charge.soc,
      charge.isCharging,
      false
    );
    const socValEl = document.getElementById('qd-soc-val');
    socValEl.textContent = `${charge.soc.toFixed(1)}%`;
    socValEl.style.color = charge.color;

    const socBarEl = document.getElementById('qd-soc-bar');
    socBarEl.style.width = `${Math.min(100, Math.max(0, charge.soc))}%`;
    socBarEl.style.background = charge.color;

    const trueRange = Number(v.true_range_km ?? intel.true_range_km ?? 0);
    document.getElementById('qd-true-range').textContent = `${trueRange.toFixed(1)} km`;

    const runtime = evaluateRuntimeForecast(v);
    document.getElementById('qd-runtime-label').textContent = runtime.isCharging
      ? 'Charge Forecast'
      : 'Runtime Forecast';
    document.getElementById('qd-runtime-est').textContent = runtime.compactLabel;

    const liveSpeed = Number(v.live_speed_kmh ?? intel.live_speed_kmh ?? 0);
    const livePower = Number(v.live_power_kw ?? intel.live_power_kw ?? 0);
    document.getElementById('qd-speed').textContent = charge.isCharging
      ? 'Stationary'
      : `${liveSpeed.toFixed(1)} km/h`;
    document.getElementById('qd-power').textContent = charge.isCharging
      ? `Charging ${Math.abs(livePower).toFixed(1)} kW`
      : `Draw ${livePower.toFixed(1)} kW`;

    const tempAvg = Number(bat.battery_temp_avg_c ?? 0);
    const elTempMax = document.getElementById('qd-temp-max');
    elTempMax.textContent = `${bms.tempMax.toFixed(1)}°C`;
    elTempMax.style.color =
      bms.tempMax >= TEMP_CRIT_C ? '#ef4444' : bms.tempMax >= TEMP_WARN_C ? '#f59e0b' : '#f4f4f5';
    document.getElementById('qd-temp-avg').textContent = `Avg: ${tempAvg.toFixed(1)}°C`;

    const elImb = document.getElementById('qd-imbalance');
    elImb.textContent = `${bms.imbalanceMv.toFixed(1)} mV`;
    elImb.style.color =
      bms.imbalanceMv >= IMB_CRIT_MV
        ? '#ef4444'
        : bms.imbalanceMv >= IMB_WARN_MV
          ? '#f59e0b'
          : '#f4f4f5';
    document.getElementById('qd-soh').textContent = `SoH: ${Number(
      bat.state_of_health_pct ?? 0
    ).toFixed(1)}%`;

    document.getElementById('qd-odometer').textContent = `${Number(
      v.odometer_km ?? 0
    ).toLocaleString('en-IN', { maximumFractionDigits: 0 })} km`;
    document.getElementById('qd-cycles').textContent = `${bat.battery_cycle_count ?? 0} cycles`;
  }

  // -------------------------------------------------------------------------
  // View 2: Diagnostics View (Dedicated Vehicle Deep-Dive)
  // -------------------------------------------------------------------------
  function renderDiagnosticsVehiclePills() {
    if (!elDiagVehiclePills) return;
    const sorted = Array.from(vehicles.values()).sort((a, b) =>
      String(a.asset_id).localeCompare(String(b.asset_id))
    );

    elDiagVehiclePills.innerHTML = '';
    for (const v of sorted) {
      const bms = evaluateBmsHealth(v);
      const charge = evaluateBatteryCharge(v);
      const isSelected = v.asset_id === selectedAssetId;

      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = `vehicle-pill ${isSelected ? 'active' : ''}`;
      btn.innerHTML = `
        <span class="vp-dot" style="background: ${bms.color}"></span>
        <span>${v.asset_id}</span>
        <span class="vp-soc">${charge.soc.toFixed(0)}%</span>
      `;
      btn.addEventListener('click', () => {
        selectedAssetId = v.asset_id;
        renderDiagnosticsVehiclePills();
        updateDiagnosticsView();
      });
      elDiagVehiclePills.appendChild(btn);
    }
  }

  function updateDiagnosticsView() {
    if (!selectedAssetId || !vehicles.has(selectedAssetId)) return;

    const v = vehicles.get(selectedAssetId);
    const bat = v.battery || {};
    const cool = v.cooling || {};
    const eng = v.energy || {};
    const intel = v.intelligence || {};

    const bms = evaluateBmsHealth(v);
    const charge = evaluateBatteryCharge(v);
    const status = bms.status;
    const statusClass = `status-${status.toLowerCase()}`;

    // Header Identity Strip
    document.getElementById('insp-asset-id').textContent = v.asset_id;
    const badgeEl = document.getElementById('insp-status-badge');
    badgeEl.textContent = status;
    badgeEl.className = `status-badge ${statusClass} mono`;

    const causeEl = document.getElementById('insp-status-cause');
    if (status !== 'HEALTHY' && bms.cause) {
      causeEl.textContent = bms.cause;
      causeEl.classList.remove('hidden');
    } else {
      causeEl.textContent = '';
      causeEl.classList.add('hidden');
    }

    const diagNotifyBtn = document.getElementById('diag-notify-driver-btn');
    if (diagNotifyBtn) {
      if (status === 'WARNING' || status === 'CRITICAL') {
        diagNotifyBtn.classList.remove('hidden');
      } else {
        diagNotifyBtn.classList.add('hidden');
      }
    }

    const inspBatteryIconEl = document.getElementById('insp-battery-icon');
    const inspSocValEl = document.getElementById('insp-soc-val');
    inspBatteryIconEl.innerHTML = buildBatterySvg(charge.soc, charge.isCharging, false);
    inspSocValEl.textContent = `${charge.soc.toFixed(1)}%`;
    inspSocValEl.style.color = charge.color;

    document.getElementById('insp-make-model').textContent = v.make_model || 'Electric Car';
    document.getElementById('insp-device-id').textContent = v.device_id || 'BMS_UNIT';
    document.getElementById('insp-odometer').textContent = `${Number(v.odometer_km ?? 0).toLocaleString('en-IN', {
      minimumFractionDigits: 1,
      maximumFractionDigits: 1
    })} km`;

    // Active BMS safety alerts banner
    const alertsBox = document.getElementById('insp-alerts-box');
    const alerts = extractBmsSafetyAlerts(v);
    if (alerts.length > 0) {
      alertsBox.classList.remove('hidden');
      alertsBox.innerHTML = alerts
        .map((a) => `<div class="mono"><strong>[${a.level}]</strong> ${a.message}</div>`)
        .join('');
    } else {
      alertsBox.classList.add('hidden');
      alertsBox.innerHTML = '';
    }

    // 1. Static Range vs True Physics Range
    const staticRange = Number(v.static_range_km ?? intel.static_range_km ?? 0);
    const trueRange = Number(v.true_range_km ?? intel.true_range_km ?? 0);
    const rangeDelta = Number((trueRange - staticRange).toFixed(1));
    const maxScaleKm = Math.max(350, staticRange * 1.15);

    document.getElementById('insp-static-range').textContent = staticRange.toFixed(1);
    document.getElementById('insp-true-range').textContent = trueRange.toFixed(1);

    const deltaEl = document.getElementById('insp-range-delta');
    deltaEl.textContent = `${rangeDelta >= 0 ? '+' : ''}${rangeDelta.toFixed(1)} km`;
    deltaEl.style.color = rangeDelta < -15 ? '#f59e0b' : '#a1a1aa';

    document.getElementById('insp-static-bar').style.width = `${Math.min(
      100,
      (staticRange / maxScaleKm) * 100
    )}%`;
    document.getElementById('insp-true-bar').style.width = `${Math.min(
      100,
      (trueRange / maxScaleKm) * 100
    )}%`;

    const factors = intel.physics_factors || {
      soh_factor: (Number(bat.state_of_health_pct ?? 95) / 100).toFixed(2),
      power_factor: 1.0,
      thermal_factor: 1.0
    };
    document.getElementById('insp-factor-soh').textContent = `${Number(factors.soh_factor).toFixed(2)}x`;
    document.getElementById('insp-factor-power').textContent = `${Number(factors.power_factor).toFixed(2)}x`;
    document.getElementById('insp-factor-temp').textContent = `${Number(factors.thermal_factor).toFixed(2)}x`;
    document.getElementById('insp-efficiency').textContent = `${Number(
      intel.efficiency_km_per_kwh ?? 6.2
    ).toFixed(2)} km/kWh`;

    // 2. Side-by-Side Chart.js Updates (Retaining full 60-sample rolling history)
    const liveSpeed = Number(v.live_speed_kmh ?? intel.live_speed_kmh ?? 0);
    const livePower = Number(v.live_power_kw ?? intel.live_power_kw ?? 0);
    document.getElementById('insp-live-speed').textContent = `${liveSpeed.toFixed(1)} km/h`;
    document.getElementById('insp-pack-power').textContent = `${livePower >= 0 ? '+' : ''}${livePower.toFixed(2)} kW`;

    const hist = vehicleHistory.get(v.asset_id) || [];
    if (telemetryChart) {
      const socHist = hist.slice(-MAX_HISTORY_POINTS);
      telemetryChart.data.labels = socHist.map((h) => h.timeLabel);
      telemetryChart.data.datasets[0].data = socHist.map((h) => h.soc);
      telemetryChart.data.datasets[1].data = socHist.map((h) => h.powerKw);
      telemetryChart.update('none');
    }
    if (bmsSafetyChart) {
      bmsSafetyChart.data.labels = hist.map((h) => h.timeLabel);
      bmsSafetyChart.data.datasets[0].data = hist.map((h) => h.imbalanceMv);
      bmsSafetyChart.data.datasets[1].data = hist.map((h) => h.tempMaxC);
      bmsSafetyChart.update('none');
    }

    // 2B. Battery Runtime & Depletion Forecast Card
    const runtime = evaluateRuntimeForecast(v);
    document.getElementById('insp-runtime-mode-tag').textContent = runtime.isCharging
      ? `CHARGE TO ${runtime.targetSocPct}% FORECAST`
      : 'DISCHARGE FORECAST';
    document.getElementById('insp-runtime-primary-label').textContent = runtime.isCharging
      ? `Estimated Time to ${runtime.targetSocPct}%`
      : 'Estimated Time Remaining';
    document.getElementById('insp-runtime-primary').textContent = runtime.formattedDuration;
    document.getElementById('insp-runtime-compact-sub').textContent = runtime.compactLabel;

    document.getElementById('insp-runtime-kwh').textContent = `${runtime.remainingKwh.toFixed(2)} kWh`;
    document.getElementById('insp-runtime-kwh-sub').textContent = runtime.isCharging
      ? `Need +${runtime.energyToTargetKwh.toFixed(2)} kWh to ${runtime.targetSocPct}%`
      : `Effective: ${runtime.effectiveRemainingKwh.toFixed(2)} kWh`;

    document.getElementById('insp-runtime-draw-label').textContent = runtime.isCharging
      ? 'Rolling 60s Avg Charge'
      : 'Rolling 60s Avg Draw';
    document.getElementById('insp-runtime-draw').textContent = `${runtime.avgPowerKw.toFixed(2)} kW`;
    document.getElementById('insp-runtime-draw-sub').textContent = runtime.usedBaselineFallback
      ? 'Baseline urban fallback (8.5 kW)'
      : `${runtime.sampleCount}-sample rolling window`;

    const thermalPct = Math.round(runtime.thermalFactor * 100);
    const elRuntimeThermal = document.getElementById('insp-runtime-thermal');
    elRuntimeThermal.textContent = `${thermalPct}%`;
    elRuntimeThermal.style.color = runtime.thermalFactor < 1.0 ? '#f59e0b' : '#10b981';
    document.getElementById('insp-runtime-thermal-sub').textContent =
      runtime.thermalFactor < 1.0 ? '0.92x thermal penalty (>42°C / <10°C)' : '1.00x optimal window';

    document.getElementById('insp-runtime-clock-label').textContent = runtime.isCharging
      ? `Projected ${runtime.targetSocPct}% Clock Time`
      : 'Projected Depletion Clock Time';
    document.getElementById('insp-runtime-clock').textContent = runtime.projectedClock;
    document.getElementById('insp-runtime-clock-sub').textContent = runtime.isCharging
      ? 'Estimated charge completion'
      : 'At current rolling draw';

    // 3. 6 BMS Health & Pack Diagnostics Cards Underneath
    const soh = Number(bat.state_of_health_pct ?? 0);
    const cap = Number(bat.battery_capacity_kwh ?? 0);
    const tempAvg = Number(bat.battery_temp_avg_c ?? 0);
    const tempMax = Number(bat.battery_temp_max_c ?? 0);
    const tempMin = Number(bat.battery_temp_min_c ?? 0);
    const imbalanceMv = Number(v.cell_imbalance_mv ?? intel.cell_imbalance_mv ?? 0);
    const cellMin = Number(bat.cell_voltage_min ?? 0);
    const cellMax = Number(bat.cell_voltage_max ?? 0);
    const coolingDelta = Number(v.cooling_delta_c ?? intel.cooling_delta_c ?? 0);
    const coolantIn = Number(cool.battery_coolant_inlet_temp_c ?? 0);
    const coolantOut = Number(cool.battery_coolant_outlet_temp_c ?? 0);

    document.getElementById('insp-soh').textContent = `${soh.toFixed(1)}%`;
    document.getElementById('insp-capacity').textContent = `Cap: ${cap.toFixed(1)} kWh`;

    const elTemp = document.getElementById('insp-temp');
    elTemp.textContent = `${tempAvg.toFixed(1)}°C / ${tempMax.toFixed(1)}°C`;
    elTemp.style.color = tempMax >= TEMP_CRIT_C ? '#ef4444' : tempMax >= TEMP_WARN_C ? '#f59e0b' : '#f4f4f5';
    document.getElementById('insp-temp-min').textContent = `Min: ${tempMin.toFixed(1)}°C`;

    const elImbalance = document.getElementById('insp-imbalance');
    elImbalance.textContent = `${imbalanceMv.toFixed(1)} mV`;
    elImbalance.style.color = imbalanceMv >= IMB_CRIT_MV ? '#ef4444' : imbalanceMv >= IMB_WARN_MV ? '#f59e0b' : '#f4f4f5';
    document.getElementById('insp-cell-voltages').textContent = `${cellMin.toFixed(3)}V – ${cellMax.toFixed(3)}V`;

    document.getElementById('insp-cooling-delta').textContent = `${coolingDelta >= 0 ? '+' : ''}${coolingDelta.toFixed(2)}°C`;
    document.getElementById('insp-coolant-in-out').textContent = `In ${coolantIn.toFixed(1)}°C / Out ${coolantOut.toFixed(1)}°C`;

    document.getElementById('insp-cycles').textContent = String(bat.battery_cycle_count ?? 0);
    document.getElementById('insp-lifetime-energy').textContent = `${Number(
      bat.energy_charged_kwh ?? 0
    ).toFixed(1)} kWh Chg`;

    document.getElementById('insp-regen').textContent = `${Number(eng.regen_energy_kwh ?? 0).toFixed(2)} kWh`;
    document.getElementById('insp-voltage-current').textContent = `${Number(
      bat.battery_voltage ?? 0
    ).toFixed(1)}V @ ${Number(bat.battery_current_amp ?? 0).toFixed(1)}A`;
  }

  // -------------------------------------------------------------------------
  // View 3: Alerts View (Dedicated Incident Log & Management)
  // -------------------------------------------------------------------------
  function extractBmsSafetyAlerts(v) {
    const bms = evaluateBmsHealth(v);
    const persistedAlerts = [];

    if (bms.tempLevel === 'CRITICAL') {
      persistedAlerts.push({
        metric: 'TEMP',
        level: 'CRITICAL',
        code: 'THERMAL_RUNAWAY_RISK',
        message: `Critical Pack Temp (${bms.tempMax.toFixed(1)}°C >= ${TEMP_CRIT_C}°C)`
      });
    } else if (bms.tempLevel === 'WARNING') {
      persistedAlerts.push({
        metric: 'TEMP',
        level: 'WARNING',
        code: 'HIGH_TEMP_WARNING',
        message: `Elevated Pack Temp (${bms.tempMax.toFixed(1)}°C >= ${TEMP_WARN_C}°C)`
      });
    }

    if (bms.imbLevel === 'CRITICAL') {
      persistedAlerts.push({
        metric: 'CELL_IMBALANCE',
        level: 'CRITICAL',
        code: 'CELL_IMBALANCE_CRITICAL',
        message: `High Cell Imbalance (${bms.imbalanceMv.toFixed(0)} mV >= ${IMB_CRIT_MV} mV)`
      });
    } else if (bms.imbLevel === 'WARNING') {
      persistedAlerts.push({
        metric: 'CELL_IMBALANCE',
        level: 'WARNING',
        code: 'CELL_IMBALANCE_WARNING',
        message: `Elevated Cell Imbalance (${bms.imbalanceMv.toFixed(0)} mV >= ${IMB_WARN_MV} mV)`
      });
    }

    return persistedAlerts;
  }

  function upsertAlertFeedEntry({ asset_id, metric, make_model, level, code, message, timestamp }) {
    if (!asset_id || !metric) return false;

    const key = `${asset_id}_${metric}`;
    const existingIdx = alertFeedItems.findIndex((item) => item.key === key);
    let repeatCount = 1;
    let wasAcknowledged = false;

    if (existingIdx !== -1) {
      const prevItem = alertFeedItems[existingIdx];
      repeatCount = (prevItem.count || 1) + 1;
      // Preserve acknowledgment unless severity escalated from WARNING to CRITICAL
      wasAcknowledged =
        Boolean(prevItem.acknowledged) &&
        !(prevItem.level === 'WARNING' && level === 'CRITICAL');
      alertFeedItems.splice(existingIdx, 1);
    }

    alertFeedItems.unshift({
      key,
      asset_id,
      metric,
      make_model: make_model || '',
      level,
      code,
      message,
      timestamp: timestamp || new Date().toISOString(),
      count: repeatCount,
      acknowledged: wasAcknowledged
    });

    if (alertFeedItems.length > 50) {
      alertFeedItems.length = 50;
    }
    return true;
  }

  function updateNavAlertBadge() {
    if (!elNavAlertBadge) return;
    const unackCount = alertFeedItems.filter((a) => !a.acknowledged).length;
    if (unackCount > 0) {
      elNavAlertBadge.textContent = String(unackCount);
      elNavAlertBadge.classList.remove('hidden');
    } else {
      elNavAlertBadge.classList.add('hidden');
    }
  }

  function ingestAlertsFromTelemetry(v) {
    const safetyAlerts = extractBmsSafetyAlerts(v);
    if (!safetyAlerts.length) return;

    let changed = false;
    for (const item of safetyAlerts) {
      const updated = upsertAlertFeedEntry({
        asset_id: v.asset_id,
        metric: item.metric,
        make_model: v.make_model,
        level: item.level,
        code: item.code,
        message: item.message,
        timestamp: v.timestamp
      });
      if (updated) changed = true;
    }

    if (changed) {
      updateNavAlertBadge();
      renderAlertFeed();
    }
  }

  function renderAlertFeed() {
    elAlertFeedCount.textContent = String(alertFeedItems.length);
    updateNavAlertBadge();

    const filtered = alertFeedItems.filter((item) => {
      if (activeAlertSeverityFilter === 'ALL') return true;
      return item.level === activeAlertSeverityFilter;
    });

    if (filtered.length === 0) {
      elAlertFeed.innerHTML = `<div class="empty-state">No BMS safety alerts matching the current filter.</div>`;
      return;
    }

    elAlertFeed.innerHTML = '';
    for (const item of filtered) {
      const timeStr = item.timestamp
        ? new Date(item.timestamp).toTimeString().slice(0, 8)
        : '';
      const countVal = item.count || 1;
      const statusClass = `status-${item.level.toLowerCase()}`;

      const row = document.createElement('div');
      row.className = `alert-row ${item.acknowledged ? 'acknowledged' : ''}`;
      row.innerHTML = `
        <div>
          <span class="status-badge ${statusClass} mono">${item.level}</span>
        </div>
        <div class="alert-vehicle-cell">
          <span class="alert-asset mono">${item.asset_id}</span>
          <span class="alert-model-sub">${item.make_model || 'Electric Vehicle'}</span>
        </div>
        <div class="alert-fault-cell">
          <span class="alert-msg">${item.message}</span>
          <span class="alert-key-sub mono">${item.key} &middot; ${item.code}</span>
        </div>
        <div>
          <span class="alert-repeat-badge mono">x${countVal}</span>
        </div>
        <div class="alert-time mono">${timeStr}</div>
        <div class="alert-actions-cell">
          <button type="button" class="alert-action-btn notify-action" data-action="notify">
            Notify Driver
          </button>
          <button type="button" class="alert-action-btn ${item.acknowledged ? 'ack-active' : ''}" data-action="ack">
            ${item.acknowledged ? 'Acknowledged' : 'Acknowledge'}
          </button>
          <button type="button" class="alert-action-btn primary-action" data-action="view">
            View Vehicle
          </button>
        </div>
      `;

      const notifyBtn = row.querySelector('[data-action="notify"]');
      notifyBtn.addEventListener('click', (e) => {
        e.stopPropagation();
        dispatchDriverAlertForFault(item.asset_id, item.metric, item.level, notifyBtn);
      });

      const ackBtn = row.querySelector('[data-action="ack"]');
      ackBtn.addEventListener('click', (e) => {
        e.stopPropagation();
        item.acknowledged = !item.acknowledged;
        renderAlertFeed();
      });

      const viewBtn = row.querySelector('[data-action="view"]');
      viewBtn.addEventListener('click', (e) => {
        e.stopPropagation();
        switchView('diagnostics', item.asset_id);
      });

      elAlertFeed.appendChild(row);
    }
  }

  if (elAlertSeverityFilters) {
    elAlertSeverityFilters.addEventListener('click', (e) => {
      const btn = e.target.closest('.filter-pill');
      if (!btn) return;
      activeAlertSeverityFilter = btn.dataset.severity || 'ALL';
      for (const pill of elAlertSeverityFilters.querySelectorAll('.filter-pill')) {
        pill.classList.toggle('active', pill === btn);
      }
      renderAlertFeed();
    });
  }

  if (elAckAllAlertsBtn) {
    elAckAllAlertsBtn.addEventListener('click', () => {
      for (const item of alertFeedItems) {
        item.acknowledged = true;
      }
      renderAlertFeed();
    });
  }

  elClearAlertsBtn.addEventListener('click', () => {
    alertFeedItems = [];
    renderAlertFeed();
  });

  // -------------------------------------------------------------------------
  // Fleet-to-Driver Notification Bridge & Mobile Driver App View
  // -------------------------------------------------------------------------
  function buildDriverGuidanceForVehicle(v, preferredMetric) {
    const bms = evaluateBmsHealth(v);
    const hasTemp =
      preferredMetric === 'TEMP' ||
      (!preferredMetric && bms.tempLevel !== 'HEALTHY');
    const hasImb =
      preferredMetric === 'CELL_IMBALANCE' ||
      (!preferredMetric && bms.imbLevel !== 'HEALTHY');

    if (hasTemp && hasImb) {
      return {
        severity: bms.status === 'HEALTHY' ? 'WARNING' : bms.status,
        title: 'High Pack Temp & Cell Imbalance Advisory',
        message: `Pack temperature is ${bms.tempMax.toFixed(1)}°C with ${bms.imbalanceMv.toFixed(0)} mV cell imbalance. Reduce highway speed to allow cooling, avoid DC fast charging, and schedule a service check.`
      };
    }
    if (hasTemp) {
      const isCrit = bms.tempLevel === 'CRITICAL' || bms.tempMax >= TEMP_CRIT_C;
      return {
        severity: isCrit ? 'CRITICAL' : 'WARNING',
        title: isCrit
          ? 'Critical Battery Temperature — Reduce Speed'
          : 'High Battery Temperature Advisory',
        message: `Battery pack temperature has reached ${bms.tempMax.toFixed(1)}°C. Reduce highway speed and aggressive acceleration to allow thermal cooling to stabilize the pack.`
      };
    }
    if (hasImb) {
      const isCrit = bms.imbLevel === 'CRITICAL' || bms.imbalanceMv >= IMB_CRIT_MV;
      return {
        severity: isCrit ? 'CRITICAL' : 'WARNING',
        title: 'Battery Pack Imbalance Detected',
        message: `Cell voltage imbalance is ${bms.imbalanceMv.toFixed(0)} mV. Avoid DC fast charging on your next stop and schedule a balanced AC charge and service check.`
      };
    }
    return {
      severity: 'WARNING',
      title: 'Fleet Control Safety Advisory',
      message: 'Please monitor vehicle speed and battery state of charge and follow standard operating limits.'
    };
  }

  function dispatchDriverAlertForFault(assetId, metric, fallbackSeverity, buttonEl) {
    const v = vehicles.get(assetId);
    const advisory = buildDriverGuidanceForVehicle(v, metric);
    const payload = {
      type: 'DRIVER_ALERT',
      asset_id: assetId,
      severity: fallbackSeverity || advisory.severity,
      title: advisory.title,
      message: advisory.message,
      timestamp: new Date().toISOString()
    };

    if (activeWs && activeWs.readyState === WebSocket.OPEN) {
      activeWs.send(JSON.stringify(payload));
    }

    if (buttonEl) {
      const originalText = buttonEl.dataset.origLabel || buttonEl.textContent.trim();
      buttonEl.dataset.origLabel = originalText;
      buttonEl.textContent = 'Sent \u2713';
      buttonEl.classList.add('notify-sent', 'sent');
      setTimeout(() => {
        buttonEl.textContent = originalText;
        buttonEl.classList.remove('notify-sent', 'sent');
      }, 2000);
    }
  }

  const elQdOpenDriverBtn = document.getElementById('qd-open-driver-btn');
  const elDiagOpenDriverBtn = document.getElementById('diag-open-driver-btn');
  const elDiagNotifyDriverBtn = document.getElementById('diag-notify-driver-btn');

  function openDriverAppTab(assetId) {
    const targetId = assetId || selectedAssetId || 'EV_041';
    window.open(`/driver/${encodeURIComponent(targetId)}`, '_blank');
  }

  if (elQdOpenDriverBtn) {
    elQdOpenDriverBtn.addEventListener('click', () => {
      openDriverAppTab(selectedAssetId);
    });
  }

  if (elDiagOpenDriverBtn) {
    elDiagOpenDriverBtn.addEventListener('click', () => {
      openDriverAppTab(selectedAssetId);
    });
  }

  if (elDiagNotifyDriverBtn) {
    elDiagNotifyDriverBtn.addEventListener('click', () => {
      dispatchDriverAlertForFault(selectedAssetId, null, null, elDiagNotifyDriverBtn);
    });
  }

  // Driver Mobile App Routing & View Controller
  const elAppShell = document.querySelector('.app-shell');
  const elDriverAppShell = document.getElementById('driver-app-shell');
  const elDriverVehicleSelect = document.getElementById('driver-vehicle-select');
  const elDriverDispatchBanner = document.getElementById('driver-dispatch-banner');
  const elDriverDispatchAckBtn = document.getElementById('driver-dispatch-ack-btn');

  function checkAndActivateDriverRoute() {
    const pathMatch = window.location.pathname.match(/^\/driver(?:\/([A-Za-z0-9_]+))?/i);
    const hashMatch = window.location.hash.match(/^#\/driver\/([A-Za-z0-9_]+)/i);

    if (pathMatch || hashMatch) {
      isDriverAppMode = true;
      const requestedId = (hashMatch && hashMatch[1]) || (pathMatch && pathMatch[1]) || 'EV_041';
      driverAssetId = requestedId.toUpperCase();
      document.body.classList.add('driver-mode');
      if (elAppShell) elAppShell.classList.add('hidden');
      if (elDriverAppShell) elDriverAppShell.classList.remove('hidden');
      if (elDriverVehicleSelect) {
        elDriverVehicleSelect.value = driverAssetId;
      }
      updateDriverAppView();
    } else if (isDriverAppMode) {
      isDriverAppMode = false;
      document.body.classList.remove('driver-mode');
      if (elDriverAppShell) elDriverAppShell.classList.add('hidden');
      if (elAppShell) elAppShell.classList.remove('hidden');
    }
  }

  if (elDriverVehicleSelect) {
    elDriverVehicleSelect.addEventListener('change', () => {
      driverAssetId = elDriverVehicleSelect.value;
      if (elDriverDispatchBanner) {
        elDriverDispatchBanner.classList.add('hidden');
      }
      if (window.location.pathname.startsWith('/driver')) {
        window.history.replaceState(null, '', `/driver/${driverAssetId}`);
      } else if (window.location.hash.startsWith('#/driver/')) {
        window.location.hash = `#/driver/${driverAssetId}`;
      }
      updateDriverAppView();
    });
  }

  if (elDriverDispatchAckBtn && elDriverDispatchBanner) {
    elDriverDispatchAckBtn.addEventListener('click', () => {
      elDriverDispatchBanner.classList.add('hidden');
    });
  }

  window.addEventListener('hashchange', checkAndActivateDriverRoute);
  checkAndActivateDriverRoute();

  function showDriverDispatchBanner(alertMsg) {
    if (!isDriverAppMode || !elDriverDispatchBanner) return;
    if (String(alertMsg.asset_id).toUpperCase() !== driverAssetId) return;

    const sev = String(alertMsg.severity || 'WARNING').toUpperCase();
    elDriverDispatchBanner.classList.remove('hidden', 'dispatch-WARNING', 'dispatch-CRITICAL');
    elDriverDispatchBanner.classList.add(`dispatch-${sev}`);

    const timeStr = alertMsg.timestamp
      ? new Date(alertMsg.timestamp).toTimeString().slice(0, 8)
      : 'JUST NOW';
    document.getElementById('driver-dispatch-time').textContent = timeStr;
    document.getElementById('driver-dispatch-title').textContent =
      alertMsg.title || 'Fleet Control Safety Advisory';
    document.getElementById('driver-dispatch-msg').textContent =
      alertMsg.message || '';
  }

  function updateDriverAppView() {
    if (!isDriverAppMode) return;
    const v = vehicles.get(driverAssetId);
    if (!v) return;

    const bms = evaluateBmsHealth(v);
    const charge = evaluateBatteryCharge(v);
    const runtime = evaluateRuntimeForecast(v);
    const intel = v.intelligence || {};

    // Header
    document.getElementById('driver-vehicle-title').textContent = `${v.asset_id} \u00B7 ${
      v.make_model || 'Electric Vehicle'
    }`;
    if (elDriverVehicleSelect && elDriverVehicleSelect.value !== v.asset_id) {
      elDriverVehicleSelect.value = v.asset_id;
    }

    // Hero Card: Battery SVG, SoC %, Runtime Forecast, True Range
    document.getElementById('driver-charge-state-label').textContent = charge.isCharging
      ? 'Actively Charging'
      : 'Battery Charge';

    const socEl = document.getElementById('driver-hero-soc');
    socEl.textContent = `${charge.soc.toFixed(0)}%`;
    socEl.style.color = charge.color;

    document.getElementById('driver-hero-battery').innerHTML = buildBatterySvg(
      charge.soc,
      charge.isCharging,
      false
    );

    const barEl = document.getElementById('driver-hero-bar');
    barEl.style.width = `${Math.min(100, Math.max(0, charge.soc))}%`;
    barEl.style.background = charge.color;

    const trueRange = Number(v.true_range_km ?? intel.true_range_km ?? 0);
    document.getElementById('driver-hero-range').innerHTML = `${trueRange.toFixed(1)} <span class="driver-unit">km</span>`;

    document.getElementById('driver-runtime-label').textContent = runtime.isCharging
      ? `Estimated Time to ${runtime.targetSocPct}%`
      : 'Estimated Time Remaining';
    document.getElementById('driver-hero-runtime').textContent = runtime.isCharging
      ? `${runtime.targetSocPct}% in ${runtime.formattedDuration}`
      : `${runtime.formattedDuration} left`;

    // Safety Status Banner (Plain Driver Guidance)
    const safetyCardEl = document.getElementById('driver-safety-card');
    const safetyTitleEl = document.getElementById('driver-safety-title');
    const safetyGuidanceEl = document.getElementById('driver-safety-guidance');

    safetyCardEl.classList.remove('safety-healthy', 'safety-warning', 'safety-critical');
    if (bms.status === 'HEALTHY') {
      safetyCardEl.classList.add('safety-healthy');
      safetyTitleEl.textContent = 'All Systems Normal';
      safetyGuidanceEl.textContent =
        'Battery temperature and cell balance are within optimal operating limits.';
    } else {
      safetyCardEl.classList.add(
        bms.status === 'CRITICAL' ? 'safety-critical' : 'safety-warning'
      );
      if (bms.cause === 'Temp + Imbalance') {
        safetyTitleEl.textContent = 'High Battery Temp & Pack Imbalance';
        safetyGuidanceEl.textContent =
          'High pack temperature and cell voltage drift detected — Reduce highway speed to allow cooling, avoid DC fast charging, and schedule a service check.';
      } else if (bms.cause === 'High Temp') {
        safetyTitleEl.textContent = 'High Battery Temperature';
        safetyGuidanceEl.textContent =
          'High battery temperature detected — Reduce highway speed and allow cooling.';
      } else {
        safetyTitleEl.textContent = 'Battery Pack Imbalance Detected';
        safetyGuidanceEl.textContent =
          'Battery pack imbalance detected — Avoid DC fast charging and schedule a service check.';
      }
    }

    // Compact Bottom Row: Live Speed & Current Draw/Regen
    const liveSpeed = Number(v.live_speed_kmh ?? intel.live_speed_kmh ?? 0);
    const livePower = Number(v.live_power_kw ?? intel.live_power_kw ?? 0);

    document.getElementById('driver-bottom-speed').innerHTML = charge.isCharging
      ? `0 <span class="driver-unit">km/h</span>`
      : `${liveSpeed.toFixed(0)} <span class="driver-unit">km/h</span>`;
    document.getElementById('driver-bottom-speed-sub').textContent = charge.isCharging
      ? 'Stationary at Charger'
      : liveSpeed > 2
        ? 'In Motion'
        : 'Stationary';

    const powerLabelEl = document.getElementById('driver-power-label');
    const powerValEl = document.getElementById('driver-bottom-power');
    const powerSubEl = document.getElementById('driver-bottom-power-sub');

    if (charge.isCharging) {
      powerLabelEl.textContent = 'Charging Power';
      powerValEl.innerHTML = `${Math.abs(livePower).toFixed(1)} <span class="driver-unit">kW</span>`;
      powerValEl.style.color = '#3b82f6';
      powerSubEl.textContent = 'DC Fast Charge Active';
    } else if (livePower < 0) {
      powerLabelEl.textContent = 'Regen Braking';
      powerValEl.innerHTML = `${livePower.toFixed(1)} <span class="driver-unit">kW</span>`;
      powerValEl.style.color = '#10b981';
      powerSubEl.textContent = 'Recovering Energy';
    } else {
      powerLabelEl.textContent = 'Current Draw';
      powerValEl.innerHTML = `+${livePower.toFixed(1)} <span class="driver-unit">kW</span>`;
      powerValEl.style.color = '#f4f4f5';
      powerSubEl.textContent = 'Active Discharge';
    }
  }

  // -------------------------------------------------------------------------
  // Persistent WebSocket Client with Automatic Reconnect
  // -------------------------------------------------------------------------
  function connectWebSocket() {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${protocol}//${window.location.host}`;
    const ws = new WebSocket(wsUrl);
    activeWs = ws;

    ws.addEventListener('message', (event) => {
      try {
        const msg = JSON.parse(event.data);

        if (msg.type === 'init') {
          updateConnectionBadge(msg.mode, msg.mock_mode, msg.kafka_connected);

          alertFeedItems = [];
          bmsPersistence.clear();

          if (Array.isArray(msg.vehicles)) {
            for (const v of msg.vehicles) {
              recordIncomingVehicle(v);
              pushVehicleHistorySample(v);
              updateVehicleMarker(v);
              ingestAlertsFromTelemetry(v);
            }
            if (!vehicles.has(selectedAssetId)) {
              const firstId = Array.from(vehicles.keys()).sort()[0];
              if (firstId) selectedAssetId = firstId;
            }
            updateTopKpis();
            renderFleetList();
            renderDiagnosticsVehiclePills();
            updateDiagnosticsView();
            updateDriverAppView();
          }
          renderAlertFeed();
        } else if (msg.type === 'telemetry' && msg.data) {
          const v = msg.data;
          recordIncomingVehicle(v);
          pushVehicleHistorySample(v);
          updateVehicleMarker(v);
          ingestAlertsFromTelemetry(v);
          updateTopKpis();
          renderFleetList();
          renderDiagnosticsVehiclePills();

          if (selectedAssetId === v.asset_id) {
            if (quickDrawerOpen) updateQuickDrawer();
            if (currentView === 'diagnostics') updateDiagnosticsView();
          }
          if (isDriverAppMode && driverAssetId === v.asset_id) {
            updateDriverAppView();
          }
        } else if (msg.type === 'DRIVER_ALERT') {
          showDriverDispatchBanner(msg);
        } else if (msg.type === 'mode_status') {
          updateConnectionBadge(msg.mode, msg.mock_mode, msg.kafka_connected);
        }
      } catch (err) {
        console.error('WebSocket message parse error:', err);
      }
    });

    ws.addEventListener('close', () => {
      setTimeout(connectWebSocket, 2000);
    });
  }

  connectWebSocket();
})();
