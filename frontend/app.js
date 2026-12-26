const $ = (s) => document.querySelector(s);
const $$ = (s) => [...document.querySelectorAll(s)];

/* ========== STATE ========== */
const state = {
  tab: 'flow',
  source: 'mock', // mock | connected | disconnected | reconnecting
  theme: 'light',
  filter: 'all',
  inspectIdx: 0,
  flowIdx: 0,
  flowTimer: null,
  mockTimer: null,
  mockOffset: 142,
  sse: null,
  reconnectTimer: null,
  events: [],
  lastEvent: null,
  kpi: {
    eventsPerHour: null,
    anomalyRate: null,
    avgConfidence: null,
    thresholdMm: null,
    latencyMs: null,
  },
};

const API_BASE = 'http://localhost:8765';
const THRESHOLD_MM_FALLBACK = 1.5;
const MOCK_TICK_MS = 4500;

/* ========== HELPERS ========== */
function roundProb(v) {
  if (typeof v !== 'number' || Number.isNaN(v)) return null;
  return Number(Math.min(1, Math.max(0, v)).toFixed(4));
}

function roundNum(v, decimals = 1) {
  if (typeof v !== 'number' || Number.isNaN(v)) return null;
  return Number(v.toFixed(decimals));
}

/* ========== TOAST ========== */
let toastTimer;
function toast(msg) {
  const t = $('#toast');
  if (!t) return;
  t.textContent = msg;
  t.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => (t.hidden = true), 2200);
}

/* ========== THEME ========== */
$('#themeBtn')?.addEventListener('click', () => {
  state.theme = state.theme === 'light' ? 'dark' : 'light';
  document.body.dataset.theme = state.theme;
});

/* ========== TABS ========== */
function setTab(tab) {
  state.tab = tab;
  $$('.tab').forEach((t) => {
    const active = t.dataset.tab === tab;
    t.classList.toggle('active', active);
    t.setAttribute('aria-selected', String(active));
  });
  $$('.stage').forEach((s) => (s.hidden = s.dataset.stage !== tab));
  if (tab === 'flow') requestAnimationFrame(drawConnectors);
  if (tab === 'inspect') {
    renderInspect();
    renderChart();
  }
}
$$('.tab').forEach((t) => t.addEventListener('click', () => setTab(t.dataset.tab)));

/* ========== MOCK GENERATOR ========== */
function makeMockEvent(hoursAgo, offset, forceAnomaly = false) {
  const ts = new Date(Date.now() - hoursAgo * 3600 * 1000).toISOString();
  const isAnom = forceAnomaly || hoursAgo === 3 || hoursAgo === 14;
  const mm = isAnom
    ? roundNum(2.4 + Math.random() * 5.2, 1)
    : roundNum(Math.random() * 1.1, 1);
  const pAnom = isAnom
    ? roundProb(Math.min(0.994, 0.76 + (mm - THRESHOLD_MM_FALLBACK) * 0.04))
    : roundProb(Math.max(0.012, (mm / THRESHOLD_MM_FALLBACK) * 0.22));
  const pNormal = roundProb(1 - pAnom);
  const pred = mm >= THRESHOLD_MM_FALLBACK ? 1 : 0;

  return normalizeEvent({
    event_id: ts,
    timestamp: ts,
    city: 'Jakarta',
    partition: 0,
    offset,
    precipitation_mm: mm,
    temperature_c: roundNum(26.5 + Math.random() * 4.5, 1),
    humidity_pct: roundNum(isAnom ? 86 + Math.random() * 10 : 68 + Math.random() * 16, 1),
    wind_kmh: roundNum(isAnom ? 18 + Math.random() * 14 : 6 + Math.random() * 10, 1),
    prediction: pred,
    probability: { values: [pNormal, pAnom] },
    source: 'mock-generator',
  });
}

function seedMockData(announce = false) {
  state.mockOffset = 142;
  const list = [];
  for (let i = 0; i < 24; i++) {
    list.push(makeMockEvent(i, state.mockOffset - i));
  }
  state.events = list;
  state.lastEvent = list[0] || null;
  state.inspectIdx = 0;
  state.kpi.thresholdMm = THRESHOLD_MM_FALLBACK;
  state.kpi.latencyMs = 14;
  computeKpiFromEvents();
  renderFlowFromLatest();
  if (state.tab === 'inspect') renderInspect();
  renderChart();
  if (announce) toast('Mock mode — data contoh lokal Jakarta dimuat');
}

function startMockStream() {
  stopMockStream();
  state.mockTimer = setInterval(() => {
    if (state.source !== 'mock') return;
    state.mockOffset += 1;
    state.kpi.latencyMs = Math.round(11 + Math.random() * 9);
    pushEvent(makeMockEvent(0, state.mockOffset, Math.random() < 0.14));
  }, MOCK_TICK_MS);
}

function stopMockStream() {
  if (state.mockTimer) {
    clearInterval(state.mockTimer);
    state.mockTimer = null;
  }
}

/* ========== CONNECTION STATUS ========== */
function setConnectionStatus(status, detail = '') {
  state.source = status;
  const badge = $('#liveBadge');
  if (!badge) return;
  badge.classList.remove('live', 'sim');
  const labels = {
    connected: 'LIVE',
    disconnected: 'OFFLINE',
    reconnecting: 'RECONNECTING',
    mock: 'MOCK',
  };
  badge.innerHTML = `<i></i> ${labels[status] || 'OFFLINE'}`;
  if (status === 'connected') badge.classList.add('live');
  if (status === 'mock') badge.classList.add('sim');
  if (detail) toast(detail);
}

function syncSourceButtons(src) {
  $$('.src').forEach((s) => s.classList.toggle('active', s.dataset.src === src));
}

function setSource(src) {
  syncSourceButtons(src);
  if (src === 'live') {
    stopMockStream();
    connectSSE();
  } else {
    disconnectSSE();
    setConnectionStatus('mock');
    seedMockData(true);
    startMockStream();
  }
}
$$('.src').forEach((s) => s.addEventListener('click', () => setSource(s.dataset.src)));

/* ========== SSE CONNECTION ========== */
function connectSSE() {
  disconnectSSE();
  setConnectionStatus('reconnecting');
  let opened = false;

  try {
    const es = new EventSource(`${API_BASE}/events`);
    state.sse = es;

    es.onopen = () => {
      opened = true;
      setConnectionStatus('connected', 'SSE tersambung — live feed aktif');
      fetchInitialState();
    };

    es.onerror = () => {
      disconnectSSE();
      if (opened) {
        setConnectionStatus('reconnecting', 'Koneksi SSE terputus — mencoba lagi');
      }
      scheduleReconnect();
    };

    es.onmessage = (e) => {
      try {
        const payload = JSON.parse(e.data);
        const normalized = normalizeEvent(payload);
        if (normalized) {
          pushEvent(normalized);
        }
      } catch (err) {
        console.warn('SSE parse error', err);
      }
    };
  } catch {
    scheduleReconnect();
  }
}

function disconnectSSE() {
  if (state.sse) {
    state.sse.close();
    state.sse = null;
  }
  if (state.reconnectTimer) {
    clearTimeout(state.reconnectTimer);
    state.reconnectTimer = null;
  }
}

function scheduleReconnect() {
  if (state.source === 'mock') return;
  setConnectionStatus('disconnected', 'Backend SSE tidak tersedia di :8765 — pakai Mock atau tunggu retry');
  if (state.reconnectTimer) clearTimeout(state.reconnectTimer);
  state.reconnectTimer = setTimeout(() => {
    if (state.source !== 'mock') connectSSE();
  }, 5000);
}

/* ========== NORMALIZE EVENT ========== */
function normalizeEvent(d) {
  if (!d) return null;
  const pVals = d.probability?.values || [];
  const pNormal = typeof pVals[0] === 'number' ? roundProb(pVals[0]) : null;
  const pAnom = typeof pVals[1] === 'number' ? roundProb(pVals[1]) : null;

  const raw = { ...d };
  if (raw.probability && Array.isArray(raw.probability.values)) {
    raw.probability = {
      ...raw.probability,
      values: raw.probability.values.map((v) => (typeof v === 'number' ? roundProb(v) : v)),
    };
  }

  return {
    time: d.timestamp || d.event_id || new Date().toISOString(),
    mm: typeof d.precipitation_mm === 'number' ? roundNum(d.precipitation_mm, 1) : null,
    temp: typeof d.temperature_c === 'number' ? roundNum(d.temperature_c, 1) : null,
    hum: typeof d.humidity_pct === 'number' ? roundNum(d.humidity_pct, 1) : null,
    wind: typeof d.wind_kmh === 'number' ? roundNum(d.wind_kmh, 1) : null,
    pred: typeof d.prediction === 'number' ? d.prediction : null,
    pNormal,
    pAnom,
    raw,
  };
}

/* ========== INITIAL STATE FROM API ========== */
async function fetchInitialState() {
  try {
    const res = await fetch(`${API_BASE}/state`);
    if (!res.ok) throw new Error('state endpoint not ok');
    const data = await res.json();

    if (Array.isArray(data.events) && data.events.length) {
      state.events = data.events.map(normalizeEvent).filter(Boolean).reverse();
      state.lastEvent = state.events[0] || null;
    }
    if (data.kpi) {
      state.kpi = { ...state.kpi, ...data.kpi };
    }
    if (typeof data.threshold_mm === 'number') {
      state.kpi.thresholdMm = data.threshold_mm;
    }

    updateKpiFromState();
    if (state.tab === 'inspect') renderInspect();
    renderChart();
    renderFlowFromLatest();
  } catch (err) {
    console.warn('Initial state fetch failed:', err);
  }
}

/* ========== PUSH EVENT ========== */
function pushEvent(e) {
  state.events.unshift(e);
  if (state.events.length > 50) state.events.pop();
  state.lastEvent = e;
  computeKpiFromEvents();
  if (state.tab === 'inspect') renderInspect();
  renderChart();
  renderFlowFromLatest();
}

/* ========== KPI ========== */
function computeKpiFromEvents() {
  const ev = state.events;
  if (!ev.length) return;
  const cutoff = Date.now() - 60 * 60 * 1000;
  const lastHour = ev.filter((e) => new Date(e.time).getTime() >= cutoff);
  state.kpi.eventsPerHour = lastHour.length > 0 ? lastHour.length : ev.length;

  const withPred = ev.filter((e) => e.pred !== null && e.pred !== undefined);
  if (withPred.length) {
    const anom = withPred.filter((e) => e.pred === 1).length;
    state.kpi.anomalyRate = (anom / withPred.length) * 100;
  }

  const withProb = ev.filter((e) => e.pNormal !== null && e.pAnom !== null);
  if (withProb.length) {
    const avg = (withProb.reduce((s, e) => s + Math.max(e.pNormal, e.pAnom), 0) / withProb.length) * 100;
    state.kpi.avgConfidence = avg;
  }
  updateKpiFromState();
}

function updateKpiFromState() {
  const setK = (k, v, unit = '') => {
    const el = document.querySelector(`[data-kpi="${k}"]`);
    if (!el) return;
    if (v === null || v === undefined) {
      el.innerHTML = unit ? `—<small>${unit}</small>` : '—';
      return;
    }
    const unitHtml = unit ? `<small>${unit}</small>` : '';
    el.innerHTML = `${v}${unitHtml}`;
  };

  setK('events', state.kpi.eventsPerHour);
  setK('anomaly', state.kpi.anomalyRate !== null ? state.kpi.anomalyRate.toFixed(1) : null, '%');
  setK('conf', state.kpi.avgConfidence !== null ? state.kpi.avgConfidence.toFixed(1) : null, '%');
  setK('thr', state.kpi.thresholdMm ?? THRESHOLD_MM_FALLBACK, 'mm');
  setK('lat', state.kpi.latencyMs, 'ms');
}

/* ========== FLOW FROM LATEST ========== */
function buildFlowDataFromEvent(e) {
  if (!e) {
    return {
      source: { title: 'Producer payload', topic: 'rainfall.raw', payload: { status: 'no data yet' }, diff: [] },
      transport: { title: 'Kafka message', topic: 'rainfall.raw', payload: { status: 'no data yet' }, diff: [] },
      compute: { title: 'Spark inference output', topic: 'rainfall.predictions', payload: { status: 'no data yet' }, diff: [] },
      sink: { title: 'Final prediction', topic: 'rainfall.predictions', payload: { status: 'no data yet' }, diff: [] },
    };
  }
  const raw = e.raw || {};
  const base = {
    event_id: e.time,
    city: raw.city || 'Jakarta',
    precipitation_mm: e.mm,
    temperature_c: e.temp,
    humidity_pct: e.hum,
    wind_kmh: e.wind,
  };
  return {
    source: {
      title: 'Producer payload',
      topic: 'rainfall.raw',
      payload: base,
      diff: [
        { type: 'added', field: 'precipitation_mm' },
        { type: 'added', field: 'temperature_c' },
        { type: 'added', field: 'humidity_pct' },
      ],
    },
    transport: {
      title: 'Kafka message',
      topic: 'rainfall.raw',
      payload: {
        topic: 'rainfall.raw',
        partition: raw.partition ?? 0,
        offset: raw.offset ?? null,
        key: raw.city || 'Jakarta',
        value: base,
      },
      diff: [
        { type: 'changed', field: 'wrapped in Kafka envelope' },
        { type: 'added', field: 'partition / offset' },
      ],
    },
    compute: {
      title: 'Spark inference output',
      topic: 'rainfall.predictions',
      payload: {
        event_id: e.time,
        precipitation_mm: e.mm,
        prediction: e.pred,
        probability: { values: [e.pNormal, e.pAnom] },
      },
      diff: [
        { type: 'added', field: 'prediction' },
        { type: 'added', field: 'probability' },
        { type: 'changed', field: `verdict → ${e.pred === 1 ? 'ANOMALY' : e.pred === 0 ? 'NORMAL' : 'PENDING'}` },
      ],
    },
    sink: {
      title: 'Final prediction',
      topic: 'rainfall.predictions',
      payload: {
        event_id: e.time,
        verdict: e.pred === 1 ? 'ANOMALY' : e.pred === 0 ? 'NORMAL' : 'PENDING',
        prediction: e.pred,
        probability: { normal: e.pNormal, anomaly: e.pAnom },
      },
      diff: [
        { type: 'added', field: 'verdict' },
        { type: 'added', field: 'probability breakdown' },
      ],
    },
  };
}

let flowData = buildFlowDataFromEvent(null);
const flowOrder = ['source', 'transport', 'compute', 'sink'];

function renderFlowFromLatest() {
  flowData = buildFlowDataFromEvent(state.lastEvent || state.events[0]);
  renderFlowNode(flowOrder[state.flowIdx]);
}

function renderFlowNode(key) {
  const idx = flowOrder.indexOf(key);
  state.flowIdx = idx >= 0 ? idx : 0;
  const activeKey = flowOrder[state.flowIdx];
  const d = flowData[activeKey];

  $$('.node').forEach((n) => n.classList.toggle('active', n.dataset.node === activeKey));
  $$('.node-pulse').forEach((p) => p.classList.remove('on'));
  const activeNode = document.querySelector(`[data-node="${activeKey}"] .node-pulse`);
  if (activeNode) activeNode.classList.add('on');
  $$('#flowPaths path').forEach((p, i) => p.classList.toggle('active', i < state.flowIdx));

  $('#payloadTitle').textContent = d.title;
  $('#payloadTopic').textContent = d.topic;
  $('#payloadJson').textContent = JSON.stringify(d.payload, null, 2);
  $('#diffList').innerHTML = d.diff
    .map((f) => `<span class="diff-item ${f.type}">${f.field}</span>`)
    .join('');
  moveTravelerTo(activeKey);
}

$$('.node').forEach((n) => {
  n.addEventListener('click', () => {
    if (n.dataset.dragged === '1') {
      delete n.dataset.dragged;
      return;
    }
    renderFlowNode(n.dataset.node);
  });
});

/* ========== DRAG NODES ========== */
let dragState = null;
$$('.node').forEach((n) => {
  n.addEventListener('pointerdown', (e) => {
    if (e.button !== 0) return;
    const rect = n.getBoundingClientRect();
    dragState = {
      el: n,
      startX: e.clientX,
      startY: e.clientY,
      offsetX: e.clientX - rect.left,
      offsetY: e.clientY - rect.top,
      moved: false,
    };
    n.setPointerCapture(e.pointerId);
  });
  n.addEventListener('pointermove', (e) => {
    if (!dragState || dragState.el !== n) return;
    const dx = Math.abs(e.clientX - dragState.startX);
    const dy = Math.abs(e.clientY - dragState.startY);
    if (!dragState.moved && dx + dy < 5) return;
    dragState.moved = true;
    const shellRect = $('#flowShell').getBoundingClientRect();
    n.classList.add('dragging');
    n.style.position = 'absolute';
    n.style.left = e.clientX - shellRect.left - dragState.offsetX + 'px';
    n.style.top = e.clientY - shellRect.top - dragState.offsetY + 'px';
    n.style.width = n.getBoundingClientRect().width + 'px';
    drawConnectors();
    moveTravelerTo(n.dataset.node);
  });
  n.addEventListener('pointerup', (e) => {
    if (!dragState || dragState.el !== n) return;
    if (dragState.moved) n.dataset.dragged = '1';
    n.classList.remove('dragging');
    n.releasePointerCapture(e.pointerId);
    dragState = null;
    drawConnectors();
    moveTravelerTo(n.dataset.node);
  });
});

/* ========== CONNECTORS ========== */
function drawConnectors() {
  const shell = $('#flowShell');
  const svg = $('#flowPaths');
  if (!shell || !svg || shell.offsetParent === null) return;
  const cRect = shell.getBoundingClientRect();
  svg.setAttribute('viewBox', `0 0 ${cRect.width} ${cRect.height}`);
  const nodes = $$('.node').map((n) => {
    const r = n.getBoundingClientRect();
    return {
      left: r.left - cRect.left,
      right: r.right - cRect.left,
      top: r.top - cRect.top,
      bottom: r.bottom - cRect.top,
      cx: r.left - cRect.left + r.width / 2,
      cy: r.top - cRect.top + r.height / 2,
    };
  });
  let html = '';
  for (let i = 0; i < nodes.length - 1; i++) {
    const a = nodes[i];
    const b = nodes[i + 1];
    const cls = i < state.flowIdx ? ' class="active"' : '';
    const sameRow = Math.abs(a.cy - b.cy) < 40;
    if (sameRow) {
      html += `<path${cls} d="M ${a.right} ${a.cy} L ${b.left} ${b.cy}" data-conn="${i}"/>`;
    } else {
      const midY = (a.bottom + b.top) / 2;
      html += `<path${cls} d="M ${a.cx} ${a.bottom} L ${a.cx} ${midY} L ${b.cx} ${midY} L ${b.cx} ${b.top}" data-conn="${i}"/>`;
    }
  }
  svg.innerHTML = html;
}

const ro = new ResizeObserver(() => {
  drawConnectors();
  moveTravelerTo(flowOrder[state.flowIdx]);
});
ro.observe($('#flowShell'));
window.addEventListener('resize', drawConnectors);

/* ========== TRAVELER ========== */
function moveTravelerTo(key) {
  const el = document.querySelector(`[data-node="${key}"]`);
  const traveler = $('#flowTraveler');
  if (!el || !traveler) return;
  const shell = $('#flowShell');
  const er = el.getBoundingClientRect();
  const sr = shell.getBoundingClientRect();
  traveler.style.left = er.left - sr.left + er.width - 6 + 'px';
  traveler.style.top = er.top - sr.top + er.height / 2 - 6 + 'px';
  traveler.classList.add('on');
}

/* ========== FLOW PLAYBACK ========== */
function playFlow() {
  if (state.flowTimer) {
    clearInterval(state.flowTimer);
    state.flowTimer = null;
    $('#playBtn').innerHTML = '<span>▶</span> Play';
    return;
  }
  $('#playBtn').innerHTML = '<span>■</span> Pause';
  state.flowTimer = setInterval(() => {
    renderFlowNode(flowOrder[(state.flowIdx + 1) % flowOrder.length]);
  }, 1400);
}
$('#playBtn')?.addEventListener('click', playFlow);
$('#stepBtn')?.addEventListener('click', () => {
  if (state.flowTimer) {
    clearInterval(state.flowTimer);
    state.flowTimer = null;
    $('#playBtn').innerHTML = '<span>▶</span> Play';
  }
  renderFlowNode(flowOrder[(state.flowIdx + 1) % flowOrder.length]);
});
$('#resetBtn')?.addEventListener('click', () => {
  if (state.flowTimer) {
    clearInterval(state.flowTimer);
    state.flowTimer = null;
    $('#playBtn').innerHTML = '<span>▶</span> Play';
  }
  renderFlowNode(flowOrder[0]);
});

/* ========== INJECT ANOMALY ========== */
$('#injectBtn')?.addEventListener('click', async () => {
  if (state.source === 'connected') {
    try {
      const res = await fetch(`${API_BASE}/inject-anomaly`, { method: 'POST' });
      if (!res.ok) throw new Error('inject endpoint failed');
      toast('Backend menerima permintaan inject anomaly');
      return;
    } catch {
      toast('Inject API gagal — fallback ke simulasi lokal');
    }
  }
  state.mockOffset += 1;
  pushEvent(makeMockEvent(0, state.mockOffset, true));
  toast('Mock anomaly di-inject ke pipeline');
});

/* ========== COPY ========== */
$('#copyPayload')?.addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText($('#payloadJson').textContent);
    toast('Payload copied');
  } catch {
    toast('Copy failed');
  }
});

/* ========== INSPECT ========== */
function filteredEvents() {
  const ev = state.events;
  if (state.filter === 'anomaly') return ev.filter((e) => e.pred === 1);
  if (state.filter === 'normal') return ev.filter((e) => e.pred === 0);
  return ev;
}

function renderEventList() {
  const list = filteredEvents();
  if (!list.length) {
    $('#eventList').innerHTML = `<div style="padding:20px;text-align:center;color:var(--muted);font-size:12px;">Belum ada event.</div>`;
    return;
  }
  $('#eventList').innerHTML = list
    .map(
      (e, i) => `
      <div class="event-item ${i === state.inspectIdx ? 'active' : ''}" data-i="${i}">
        <span class="event-time">${(e.time || '').slice(11, 16)}</span>
        <span class="event-mm">${e.mm !== null ? e.mm.toFixed(1) + ' mm' : '—'}</span>
        <span class="event-badge ${e.pred === 1 ? 'anomaly' : 'normal'}">${e.pred === 1 ? 'ANOMALY' : e.pred === 0 ? 'NORMAL' : 'PENDING'}</span>
      </div>`
    )
    .join('');
  $$('#eventList .event-item').forEach((el) =>
    el.addEventListener('click', () => {
      state.inspectIdx = Number(el.dataset.i);
      renderInspect();
    })
  );
}

function renderTimeline() {
  const ev = state.events;
  if (!ev.length) {
    $('#timelineMini').innerHTML = '';
    return;
  }
  const max = Math.max(...ev.map((e) => e.mm ?? 0), 3);
  $('#timelineMini').innerHTML = ev
    .map((e, i) => {
      const h = Math.max(4, ((e.mm ?? 0) / max) * 32);
      return `<div class="tl-bar ${e.pred === 1 ? 'anomaly' : ''} ${i === state.inspectIdx ? 'active' : ''}" style="height:${h}px" data-i="${i}" title="${e.time} · ${(e.mm ?? 0).toFixed(1)}mm"></div>`;
    })
    .join('');
  $$('.tl-bar').forEach((b) =>
    b.addEventListener('click', () => {
      state.inspectIdx = Number(b.dataset.i);
      state.filter = 'all';
      $$('.pill').forEach((p) => p.classList.toggle('active', p.dataset.filter === 'all'));
      renderInspect();
    })
  );
}

function renderInspect() {
  const list = filteredEvents();
  state.inspectIdx = Math.min(state.inspectIdx, Math.max(0, list.length - 1));
  const e = list[state.inspectIdx];
  if (!e) {
    $('#eventDetail').innerHTML = `<div style="padding:40px;text-align:center;color:var(--muted);">Belum ada event. Aktifkan Live atau pilih Mock.</div>`;
    renderEventList();
    renderTimeline();
    return;
  }
  const isAnom = e.pred === 1;
  const pNormalPct = e.pNormal !== null ? (e.pNormal * 100).toFixed(1) : '—';
  const pAnomPct = e.pAnom !== null ? (e.pAnom * 100).toFixed(1) : '—';
  $('#eventDetail').innerHTML = `
    <div class="detail-head">
      <div>
        <h2>${(e.time || '').replace('T', ' · ')}</h2>
        <p>Jakarta · hourly observation</p>
      </div>
      <span class="verdict-badge ${isAnom ? 'anomaly' : 'normal'}">${isAnom ? '◆ ANOMALY' : e.pred === 0 ? '○ NORMAL' : '… PENDING'}</span>
    </div>
    <div class="detail-grid">
      <div class="detail-stat"><span>Precipitation</span><b>${e.mm !== null ? e.mm.toFixed(1) + ' mm' : '—'}</b></div>
      <div class="detail-stat"><span>Temperature</span><b>${e.temp !== null ? e.temp.toFixed(1) + '°C' : '—'}</b></div>
      <div class="detail-stat"><span>Humidity</span><b>${e.hum !== null ? e.hum.toFixed(0) + '%' : '—'}</b></div>
      <div class="detail-stat"><span>Wind</span><b>${e.wind !== null ? e.wind.toFixed(1) + ' km/h' : '—'}</b></div>
    </div>
    <div>
      <span style="font:600 9.5px var(--mono);letter-spacing:.1em;color:var(--dim);text-transform:uppercase">Model probability</span>
      <div class="prob-bar">
        <i class="normal" style="width:${pNormalPct !== '—' ? pNormalPct : 50}%"></i>
        <i class="anomaly" style="width:${pAnomPct !== '—' ? pAnomPct : 50}%"></i>
      </div>
      <div class="prob-legend">
        <span>Normal ${pNormalPct}%</span>
        <span>Anomaly ${pAnomPct}%</span>
      </div>
    </div>
    <details class="raw-collapse">
      <summary style="cursor:pointer;font:600 9.5px var(--mono);letter-spacing:.1em;color:var(--dim);text-transform:uppercase">Raw event</summary>
      <pre class="payload-json" style="margin-top:8px;border-radius:10px;border:1px solid var(--line)">${JSON.stringify(e.raw || e, null, 2)}</pre>
    </details>
  `;
  renderEventList();
  renderTimeline();
  if (e.mm !== null && $('#whatifSlider')) {
    $('#whatifSlider').value = String(Math.min(10, Math.max(0, e.mm)));
  }
  updateWhatIf(e);
}

$$('.pill').forEach((p) =>
  p.addEventListener('click', () => {
    $$('.pill').forEach((x) => x.classList.remove('active'));
    p.classList.add('active');
    state.filter = p.dataset.filter;
    state.inspectIdx = 0;
    renderInspect();
  })
);

/* ========== CHART ========== */
function renderChart() {
  const svg = $('#inspectChart');
  if (!svg || svg.offsetParent === null) return;
  const ev = state.events;
  if (!ev.length) {
    svg.innerHTML = `<text x="500" y="130" text-anchor="middle" font-family="JetBrains Mono" font-size="11" fill="var(--dim)">no events yet — enable Live feed or run pipeline</text>`;
    return;
  }
  const list = [...ev].reverse();
  const n = list.length;
  const W = 1000, H = 260;
  const padL = 40, padR = 20, padT = 20, padB = 36;
  const innerW = W - padL - padR;
  const innerH = H - padT - padB;
  const maxMm = Math.max(6, ...list.map((e) => e.mm ?? 0));

  const xAt = (i) => padL + (i / Math.max(1, n - 1)) * innerW;
  const yMm = (mm) => padT + innerH - (mm / maxMm) * innerH;
  const yProb = (p) => padT + innerH - p * innerH;

  let html = '';
  for (let k = 0; k <= 4; k++) {
    const y = padT + (k / 4) * innerH;
    html += `<line x1="${padL}" x2="${W - padR}" y1="${y}" y2="${y}" stroke="var(--line-2)" stroke-width="1"/>`;
  }
  const threshold = state.kpi.thresholdMm ?? THRESHOLD_MM_FALLBACK;
  const thrY = yMm(threshold);
  html += `<line x1="${padL}" x2="${W - padR}" y1="${thrY}" y2="${thrY}" stroke="var(--danger)" stroke-width="1" stroke-dasharray="4 6"/>`;
  html += `<text x="${W - padR}" y="${thrY - 6}" text-anchor="end" font-family="JetBrains Mono" font-size="10" fill="var(--danger)">threshold ${threshold} mm</text>`;

  const barW = Math.max(6, innerW / n - 4);
  list.forEach((e, i) => {
    const cx = xAt(i);
    const mm = e.mm ?? 0;
    const bh = (mm / maxMm) * innerH;
    const y = padT + innerH - bh;
    const cls = e.pred === 1 ? 'var(--accent)' : 'var(--olive)';
    html += `<rect data-ev="${i}" x="${cx - barW / 2}" y="${y}" width="${barW}" height="${bh}" fill="${cls}" opacity="0.85" style="cursor:pointer"/>`;
  });

  const pointsWithProb = list
    .map((e, i) => ({ i, p: e.pAnom }))
    .filter((x) => x.p !== null && x.p !== undefined);
  if (pointsWithProb.length > 1) {
    const probPath = pointsWithProb
      .map((x, idx) => `${idx === 0 ? 'M' : 'L'} ${xAt(x.i)} ${yProb(x.p)}`)
      .join(' ');
    html += `<path d="${probPath}" fill="none" stroke="var(--spark)" stroke-width="2"/>`;
    pointsWithProb.forEach((x) => {
      html += `<circle cx="${xAt(x.i)}" cy="${yProb(x.p)}" r="3.5" fill="var(--spark)" stroke="var(--panel)" stroke-width="1.5"/>`;
    });
  }

  svg.innerHTML = html;

  svg.querySelectorAll('rect[data-ev]').forEach((r) => {
    r.addEventListener('mouseenter', () => {
      const i = Number(r.dataset.ev);
      const e = list[i];
      const tip = $('#chartTooltip');
      const wrap = $('#chartWrap');
      if (!tip || !wrap || !e) return;
      tip.hidden = false;
      const mmText = e.mm !== null ? e.mm.toFixed(1) + ' mm' : '—';
      const pText = e.pAnom !== null ? (e.pAnom * 100).toFixed(1) + '%' : '—';
      tip.innerHTML = `<b>${e.time}</b><br>${mmText} · P(anom) ${pText}`;
      const br = r.getBoundingClientRect();
      tip.style.left = br.left - wrap.left + br.width / 2 - tip.offsetWidth / 2 + 'px';
      tip.style.top = br.top - wrap.top - tip.offsetHeight - 8 + 'px';
    });
    r.addEventListener('mouseleave', () => {
      const tip = $('#chartTooltip');
      if (tip) tip.hidden = true;
    });
    r.addEventListener('click', () => {
      const i = Number(r.dataset.ev);
      state.inspectIdx = list.length - 1 - i;
      renderInspect();
    });
  });
}

/* ========== WHAT-IF ========== */
function updateWhatIf(selectedEvent = null) {
  const slider = $('#whatifSlider');
  if (!slider) return;
  const mm = Number(slider.value);
  const threshold = state.kpi.thresholdMm ?? THRESHOLD_MM_FALLBACK;

  const modeEl = $('#whatifMode');
  if (modeEl) {
    modeEl.textContent = selectedEvent && selectedEvent.mm === mm
      ? `Selected event (${(selectedEvent.time || '').slice(11, 16) || 'latest'})`
      : 'Simulated override (approx)';
  }

  $('#whatifValue').textContent = `${mm.toFixed(1)} mm`;

  const vb = $('#whatifVerdict');
  const approx = mm >= threshold ? 'ANOMALY?' : 'NORMAL?';
  vb.textContent = approx;
  vb.className = `verdict-badge ${mm >= threshold ? 'anomaly' : 'normal'}`;

  const approxPAnom = mm >= threshold
    ? Math.min(0.999, 0.7 + (mm - threshold) * 0.08)
    : Math.max(0, (mm / threshold) * 0.25);
  const approxPNormal = 1 - approxPAnom;

  $('#whatifBarNormal').style.width = `${(approxPNormal * 100).toFixed(1)}%`;
  $('#whatifBarAnomaly').style.width = `${(approxPAnom * 100).toFixed(1)}%`;
  $('#whatifLegNormal').textContent = `Normal ${(approxPNormal * 100).toFixed(1)}% (approx)`;
  $('#whatifLegAnomaly').textContent = `Anomaly ${(approxPAnom * 100).toFixed(1)}% (approx)`;
}
$('#whatifSlider')?.addEventListener('input', () => updateWhatIf());

$('#copySnapshot')?.addEventListener('click', async () => {
  const e = filteredEvents()[state.inspectIdx];
  if (!e) return;
  try {
    await navigator.clipboard.writeText(JSON.stringify(e.raw || e, null, 2));
    toast('Snapshot copied');
  } catch {
    toast('Copy failed');
  }
});

/* ========== RUN TERMINAL (STATIC REFERENCE) ========== */
const termBody = $('#termBody');
let termTimer = null;
let termQueue = [];
let termRunning = false;

const commands = {
  compose: [
    `<span class="out"># Reference commands — run in your local terminal</span>`,
    `<span class="prompt">$</span> <span class="cmd">docker compose --profile master up -d</span>`,
    `<span class="out"># expected: 7 containers healthy (kafka, spark-master, spark-worker, jupyter, kafka-ui, history, init)</span>`,
  ],
  producer: [
    `<span class="prompt">$</span> <span class="cmd">export KAFKA_BOOTSTRAP=localhost:29092</span>`,
    `<span class="prompt">$</span> <span class="cmd">python scripts/rainfall_producer.py</span>`,
    `<span class="out"># fetches Open-Meteo hourly rainfall → publishes to topic rainfall.raw</span>`,
  ],
  stream: [
    `<span class="prompt">$</span> <span class="cmd">spark-submit --master "local[*]" \\</span>`,
    `<span class="cmd">    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 \\</span>`,
    `<span class="cmd">    /tmp/rainfall_ml_stream.py stream</span>`,
    `<span class="out"># consumes rainfall.raw → Random Forest inference → writes rainfall.predictions</span>`,
  ],
  api: [
    `<span class="prompt">$</span> <span class="cmd">python scripts/rainfall_dashboard_api.py</span>`,
    `<span class="out"># SSE bridge listens on http://0.0.0.0:8765/events</span>`,
    `<span class="prompt">$</span> <span class="cmd">cd frontend && python3 -m http.server 5173</span>`,
    `<span class="out"># frontend serves at http://localhost:5173</span>`,
  ],
};

function appendTerm(html) {
  if (!termBody) return;
  const line = document.createElement('div');
  line.className = 'term-line';
  line.innerHTML = html;
  termBody.appendChild(line);
  termBody.scrollTop = termBody.scrollHeight;
}

function flushQueue() {
  if (!termQueue.length) {
    termRunning = false;
    $('#termStatus').textContent = 'idle';
    $('#termStatus').classList.remove('running');
    return;
  }
  termRunning = true;
  $('#termStatus').textContent = 'reference';
  $('#termStatus').classList.add('running');
  const next = termQueue.shift();
  appendTerm(next);
  termTimer = setTimeout(flushQueue, 120);
}

function runCommand(key) {
  termQueue.push(...commands[key]);
  if (!termRunning) flushQueue();
}

$$('.run-card').forEach((c) => c.addEventListener('click', () => runCommand(c.dataset.cmd)));
$('#runAllBtn')?.addEventListener('click', () => {
  termBody.innerHTML = '';
  termQueue = [];
  ['compose', 'producer', 'stream', 'api'].forEach((k) => termQueue.push(...commands[k]));
  flushQueue();
});
$('#pauseTermBtn')?.addEventListener('click', () => {
  if (termTimer) {
    clearTimeout(termTimer);
    termTimer = null;
    $('#termStatus').textContent = 'paused';
    $('#termStatus').classList.remove('running');
    toast('Terminal paused');
  } else if (termQueue.length) {
    flushQueue();
  }
});
$('#clearTermBtn')?.addEventListener('click', () => {
  termBody.innerHTML = '';
  termQueue = [];
  if (termTimer) clearTimeout(termTimer);
  termTimer = null;
  termRunning = false;
  $('#termStatus').textContent = 'idle';
  $('#termStatus').classList.remove('running');
  toast('Terminal cleared');
});
$('#copyTermBtn')?.addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText(termBody.innerText);
    toast('Log copied');
  } catch {
    toast('Copy failed');
  }
});

/* ========== TOUR ========== */
let tourStep = 0;
const tourSteps = [
  { tab: 'flow', msg: 'Step 1/3 — Flow: klik node untuk lihat payload aktual dari backend / mock' },
  { tab: 'inspect', msg: 'Step 2/3 — Inspect: filter anomaly/normal, hover chart' },
  { tab: 'run', msg: 'Step 3/3 — Run: referensi command untuk menjalankan pipeline' },
];
$('#tourBtn')?.addEventListener('click', () => {
  const step = tourSteps[tourStep % tourSteps.length];
  setTab(step.tab);
  toast(step.msg);
  tourStep++;
});

/* ========== KEYBOARD ========== */
document.addEventListener('keydown', (e) => {
  if (e.target.tagName === 'INPUT' || e.target.tagName === 'TEXTAREA') return;
  if (state.tab === 'flow') {
    if (e.code === 'Space') {
      e.preventDefault();
      playFlow();
    }
    if (e.key === 'ArrowRight') {
      renderFlowNode(flowOrder[(state.flowIdx + 1) % flowOrder.length]);
    }
    if (e.key === 'ArrowLeft') {
      renderFlowNode(flowOrder[(state.flowIdx - 1 + flowOrder.length) % flowOrder.length]);
    }
  }
  if (state.tab === 'inspect') {
    const len = filteredEvents().length;
    if (!len) return;
    if (e.key === 'ArrowRight') {
      state.inspectIdx = Math.min(len - 1, state.inspectIdx + 1);
      renderInspect();
    }
    if (e.key === 'ArrowLeft') {
      state.inspectIdx = Math.max(0, state.inspectIdx - 1);
      renderInspect();
    }
  }
});

/* ========== BG CANVAS ========== */
const bgCanvas = $('#bgCanvas');
const bgCtx = bgCanvas?.getContext('2d');
let bgParticles = [];

function resizeBg() {
  if (!bgCanvas || !bgCtx) return;
  const dpr = window.devicePixelRatio || 1;
  bgCanvas.width = window.innerWidth * dpr;
  bgCanvas.height = window.innerHeight * dpr;
  bgCanvas.style.width = window.innerWidth + 'px';
  bgCanvas.style.height = window.innerHeight + 'px';
  bgCtx.setTransform(dpr, 0, 0, dpr, 0, 0);
  bgParticles = Array.from({ length: 28 }, () => ({
    x: Math.random() * window.innerWidth,
    y: Math.random() * window.innerHeight,
    vx: (Math.random() - 0.5) * 0.3,
    vy: (Math.random() - 0.5) * 0.3,
    r: 1 + Math.random() * 1.5,
  }));
}
resizeBg();
window.addEventListener('resize', resizeBg);

function tickBg() {
  if (!bgCtx) return;
  bgCtx.clearRect(0, 0, window.innerWidth, window.innerHeight);
  const isDark = document.body.dataset.theme === 'dark';
  const col = isDark ? 'rgba(196,217,78,0.35)' : 'rgba(92,122,62,0.35)';
  bgParticles.forEach((p) => {
    p.x += p.vx;
    p.y += p.vy;
    if (p.x < 0 || p.x > window.innerWidth) p.vx *= -1;
    if (p.y < 0 || p.y > window.innerHeight) p.vy *= -1;
    bgCtx.beginPath();
    bgCtx.arc(p.x, p.y, p.r, 0, Math.PI * 2);
    bgCtx.fillStyle = col;
    bgCtx.fill();
  });
  for (let i = 0; i < bgParticles.length; i++) {
    for (let j = i + 1; j < bgParticles.length; j++) {
      const a = bgParticles[i], b = bgParticles[j];
      const d = Math.hypot(a.x - b.x, a.y - b.y);
      if (d < 140) {
        bgCtx.beginPath();
        bgCtx.moveTo(a.x, a.y);
        bgCtx.lineTo(b.x, b.y);
        bgCtx.strokeStyle = isDark
          ? `rgba(196,217,78,${0.1 * (1 - d / 140)})`
          : `rgba(92,122,62,${0.1 * (1 - d / 140)})`;
        bgCtx.lineWidth = 1;
        bgCtx.stroke();
      }
    }
  }
  requestAnimationFrame(tickBg);
}
tickBg();

/* ========== INIT ========== */
syncSourceButtons('mock');
setConnectionStatus('mock');
seedMockData(false);
startMockStream();
updateKpiFromState();
requestAnimationFrame(() => {
  drawConnectors();
  renderFlowNode('source');
  renderInspect();
  renderChart();
  updateWhatIf(state.events[0] || null);
});
setTimeout(drawConnectors, 300);