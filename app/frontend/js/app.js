import { Api } from "./api.js";
import { SOUTENANCE_STEPS } from "./components/soutenance.js";

let currentUser = "AKAJJAJ TAHA (Admin Plateforme)";
let currentTab = "exploitation";
let currentTenant = "T-ATLAS";
let cachedOverview = null;
let timelineIdx = -1; // -1 = toutes les heures cumulées
let soutenanceStep = 0;

function toast(msg) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.style.display = "block";
  setTimeout(() => { el.style.display = "none"; }, 3200);
}

window.enterApp = () => {
  currentUser = document.getElementById("login-role").value;
  document.getElementById("user-name").textContent = currentUser;
  document.getElementById("user-avatar").textContent = currentUser.includes("SOULEIMANI") ? "SR" : "AT";
  document.getElementById("login-screen").style.display = "none";
  document.getElementById("app-shell").style.display = "block";
  refreshOverview();
};

window.logoutApp = () => {
  document.getElementById("app-shell").style.display = "none";
  document.getElementById("login-screen").style.display = "flex";
};

window.switchTab = (tab) => {
  currentTab = tab;
  document.querySelectorAll(".tab-panel").forEach(p => p.classList.remove("active"));
  document.querySelectorAll(".nav-btn").forEach(b => b.classList.remove("active"));
  document.getElementById("tab-" + tab).classList.add("active");
  const btn = document.querySelector(`.nav-btn[data-tab="${tab}"]`);
  if (btn) btn.classList.add("active");

  if (tab === "restaurants") loadRestaurants();
  if (tab === "network") loadGraph(currentTenant);
  if (tab === "remediation") loadAlerts();
  if (tab === "scenarios" || tab === "supervision") loadSupervision();
};

window.toggleSoutenance = (forceOpen = null) => {
  const banner = document.getElementById("soutenance-banner");
  const open = forceOpen !== null ? forceOpen : !banner.classList.contains("open");
  banner.classList.toggle("open", open);
  if (open) renderSoutenanceStep();
};

window.stepSoutenance = (delta) => {
  soutenanceStep = (soutenanceStep + delta + SOUTENANCE_STEPS.length) % SOUTENANCE_STEPS.length;
  renderSoutenanceStep();
};

function renderSoutenanceStep() {
  const s = SOUTENANCE_STEPS[soutenanceStep];
  document.getElementById("sout-title").textContent = s.title;
  document.getElementById("sout-desc").textContent = s.desc;
  switchTab(s.tab);
}

window.refreshOverview = async () => {
  const city = document.getElementById("filter-city").value;
  const mode = document.getElementById("filter-mode").value;
  const ov = await Api.getOverview(city, mode);
  cachedOverview = ov;

  document.getElementById("rev-chip").textContent = ov.revision;
  const k = ov.kpis;
  const isStreamOnly = mode === "STREAMING";
  document.getElementById("kpi-rest").textContent = k.restaurants_total;
  document.getElementById("kpi-batch").textContent = (isStreamOnly ? k.silver_streaming_unique : k.batch_total_events).toLocaleString("fr-FR");
  document.getElementById("kpi-batch-lbl").textContent = isStreamOnly ? "Flux Silver Dédupliqué" : "Commandes Batch (50k)";
  document.getElementById("kpi-stream").textContent = k.silver_streaming_unique.toLocaleString("fr-FR");
  document.getElementById("kpi-gold-ca").textContent = `${Math.round(isStreamOnly ? k.gold_live_ca_mad : k.batch_ca_mad).toLocaleString("fr-FR")} MAD`;
  document.getElementById("kpi-alerts").textContent = k.open_alerts_count;
  document.getElementById("nav-alert-badge").textContent = k.open_alerts_count;

  // Timeline slider setup
  const slider = document.getElementById("timeline-slider");
  slider.max = Math.max(0, ov.timeline.length - 1);
  if (timelineIdx === -1) {
    slider.value = slider.max;
    document.getElementById("timeline-label").textContent = "Cumul 24h (50 000 événements)";
  }

  // Panneau Priorités (à droite de la carte, façon Pedali.ma)
  document.getElementById("priorities-list").innerHTML = ov.priorities.map(r => `
    <div class="prio-item">
      <div>
        <strong>${r.name}</strong> <code style="margin-left:4px;">${r.restaurant_id}</code>
        <div style="font-size:11px; color:var(--muted);">${r.city} · ${r.category} · ${r.delivered_orders_batch} livrées</div>
      </div>
      <div style="text-align:right;">
        <div style="font-weight:700;">${Math.round(r.ca_total_mad).toLocaleString("fr-FR")} MAD</div>
        <span class="pill ${r.activity_level==='HIGH'?'pill-red':(r.activity_level==='MEDIUM'?'pill-orange':'pill-green')}">${r.activity_level}</span>
      </div>
    </div>`).join("");

  // Barres CA par ville
  const maxCa = Math.max(...ov.cities.map(c => c.batch_ca_mad + c.live_delta_ca_mad), 1);
  document.getElementById("city-bars").innerHTML = ov.cities.map(c => {
    const val = isStreamOnly ? c.gold_10m_ca_mad : (c.batch_ca_mad + c.live_delta_ca_mad);
    const pct = Math.min(100, Math.round((val / maxCa) * 100));
    return `<div class="bar-row">
      <div class="bar-meta"><span>${c.city} (${c.restaurants_count} rest.)</span><span>${Math.round(val).toLocaleString("fr-FR")} MAD</span></div>
      <div class="bar-track"><div class="bar-fill" style="width:${pct}%"></div></div>
    </div>`;
  }).join("");

  // Gold 10 min rows
  document.getElementById("gold-rows-body").innerHTML = ov.gold_rows
    .filter(g => g.window_start.includes("17:20") && (city === "ALL" || g.city === city))
    .map(g => `<tr><td><strong>${g.city}</strong></td><td>${g.nb_commandes}</td><td>${g.nb_livrees}</td><td><strong>${Number(g.ca_mad).toLocaleString("fr-FR")} MAD</strong></td></tr>`)
    .join("");

  const rest = await Api.getRestaurants(city);
  drawMoroccoMap(rest.items, ov.cities);
};

window.onTimelineInput = (val) => {
  if (!cachedOverview || !cachedOverview.timeline.length) return;
  timelineIdx = Number(val);
  const slot = cachedOverview.timeline[timelineIdx];
  if (!slot) return;
  document.getElementById("timeline-label").textContent =
    `Tranche ${slot.label} · ${slot.total} cmd (${slot.delivered} livrées · ${Math.round(slot.ca_mad).toLocaleString("fr-FR")} MAD)`;
};

window.resetTimeline = () => {
  timelineIdx = -1;
  refreshOverview();
};

function drawMoroccoMap(restaurants, cities) {
  const svg = document.getElementById("morocco-map");
  const minLon = -10.2, maxLon = -4.4, minLat = 29.8, maxLat = 36.2;
  const px = lon => 55 + ((lon - minLon) / (maxLon - minLon)) * 530;
  const py = lat => 300 - ((lat - minLat) / (maxLat - minLat)) * 270;
  const centers = {
    Casablanca: [33.57, -7.59], Rabat: [34.02, -6.84], Marrakech: [31.63, -7.98],
    "Fès": [34.02, -5.00], Tanger: [35.76, -5.82], Agadir: [30.42, -9.60],
  };
  const colors = { HIGH: "#dc2626", MEDIUM: "#d97706", NORMAL: "#059669" };

  let out = `<defs><linearGradient id="ocean" x1="0" y1="0" x2="1" y2="1"><stop offset="0%" stop-color="#e0f2fe"/><stop offset="100%" stop-color="#f8fafc"/></linearGradient></defs>`;
  out += `<rect width="640" height="320" fill="url(#ocean)"/>`;
  out += `<path d="M 35,310 L 65,240 L 165,175 L 265,135 L 345,100 L 435,24 L 570,32 L 620,115 L 580,250 L 420,310 Z" fill="#f1f5f9" stroke="#cbd5e1" stroke-width="2"/>`;

  restaurants.forEach(r => {
    const x = px(r.longitude).toFixed(1), y = py(r.latitude).toFixed(1);
    out += `<circle cx="${x}" cy="${y}" r="3.4" fill="${colors[r.activity_level] || '#059669'}" fill-opacity="0.82" stroke="#fff" stroke-width="0.6"><title>${r.name} (${r.city})</title></circle>`;
  });

  Object.entries(centers).forEach(([name, [lat, lon]]) => {
    const x = px(lon), y = py(lat);
    const c = cities.find(x => x.city === name);
    const lbl = c ? `${name} (${c.restaurants_count})` : name;
    out += `<circle cx="${x}" cy="${y}" r="8" fill="none" stroke="#0e2426" stroke-width="1.4" stroke-dasharray="2,2"/>`;
    out += `<rect x="${x + 10}" y="${y - 10}" width="${lbl.length * 6.3 + 10}" height="18" rx="4" fill="#0e2426" fill-opacity="0.9"/>`;
    out += `<text x="${x + 15}" y="${y + 3}" fill="#fff" font-size="10.2" font-weight="700">${lbl}</text>`;
  });
  out += `<rect x="12" y="12" width="225" height="26" rx="6" fill="#fff" stroke="#cbd5e1"/>
          <circle cx="25" cy="25" r="4" fill="#dc2626"/><text x="33" y="29" font-size="10.2" fill="#334155">Forte charge</text>
          <circle cx="105" cy="25" r="4" fill="#d97706"/><text x="113" y="29" font-size="10.2" fill="#334155">Moyenne</text>
          <circle cx="168" cy="25" r="4" fill="#059669"/><text x="176" y="29" font-size="10.2" fill="#334155">Normal</text>`;
  svg.innerHTML = out;
}

window.loadRestaurants = async () => {
  const city = document.getElementById("filter-city").value;
  const catSel = document.getElementById("rest-cat");
  const q = document.getElementById("rest-search").value;
  const data = await Api.getRestaurants(city, catSel.value, q);
  if (catSel.options.length <= 1) {
    data.categories.forEach(c => { const o = document.createElement("option"); o.value = c; o.textContent = c; catSel.appendChild(o); });
  }
  document.getElementById("restaurants-body").innerHTML = data.items.slice(0, 80).map(r => `
    <tr>
      <td><code>${r.restaurant_id}</code></td><td><strong>${r.name}</strong></td><td>${r.city}</td><td>${r.category}</td>
      <td>${r.total_orders_batch}</td><td>${r.delivered_orders_batch}</td><td>${r.ca_total_mad.toLocaleString("fr-FR")} MAD</td>
      <td><span class="pill ${r.activity_level==='HIGH'?'pill-red':(r.activity_level==='MEDIUM'?'pill-orange':'pill-green')}">${r.activity_level}</span></td>
    </tr>`).join("");

  if (cachedOverview) {
    document.getElementById("live-orders-body").innerHTML = (cachedOverview.recent_live_orders || []).map(o => `
      <tr><td><code>${o.order_id}</code></td><td>${o.restaurant_id}</td><td>${o.city}</td>
      <td><span class="pill ${o.status==='DELIVERED'?'pill-green':(o.status==='CANCELLED'?'pill-red':'pill-blue')}">${o.status}</span></td>
      <td>${o.amount_mad} MAD</td></tr>`).join("") || `<tr><td colspan="5" style="color:var(--muted)">Aucune injection manuelle pour le moment.</td></tr>`;
  }
};

window.runSimulation = async (fixedCount = null) => {
  const city = document.getElementById("sim-city").value;
  const count = fixedCount || Number(document.getElementById("sim-count").value || 25);
  const status = document.getElementById("sim-status").value;
  const res = await Api.simulateOrder({ city, count, status, actor: currentUser });
  document.getElementById("sim-result").innerHTML = `<span class="pill pill-green">✔ +${res.injected} commande(s) · +${res.delivered_ca_added_mad} MAD (${res.kafka_published ? "Kafka + Bronze" : res.bronze_file})</span>`;
  toast(`+${res.injected} commandes injectées sur ${city}`);
  await refreshOverview();
  await loadRestaurants();
};

window.loadGraph = async (tenant) => {
  currentTenant = tenant;
  const g = await Api.getGraph(tenant);
  document.getElementById("graph-title").textContent = `Topologie RBAC ${tenant} — GraphFrames (${g.graphframes_time_sec} s) vs GraphX (${g.graphx_time_sec} s, ${g.graphx_degree_divergence} écart)`;
  document.getElementById("graph-badge").textContent = `${g.vertices.length} sommets · ${g.edges.length} arêtes`;

  const top = [...g.vertices].sort((a, b) => b.degree - a.degree).slice(0, 12);
  document.getElementById("graph-deg-body").innerHTML = top.map(v => `
    <tr><td><code>${v.id}</code></td><td>${v.type}</td><td>${v.sensitivity}</td><td>${v.inDegree}</td><td>${v.outDegree}</td><td><strong>${v.degree}</strong></td></tr>`).join("");

  const users = g.vertices.filter(v => v.type === "user");
  const roles = g.vertices.filter(v => v.type === "role");
  const res = g.vertices.filter(v => v.type === "resource");
  const pos = {};
  users.forEach((v, i) => { pos[v.id] = { x: 95, y: 28 + i * (348 / Math.max(users.length - 1, 1)), v }; });
  roles.forEach((v, i) => { pos[v.id] = { x: 325, y: 65 + i * (265 / Math.max(roles.length - 1, 1)), v }; });
  res.forEach((v, i) => { pos[v.id] = { x: 525, y: 45 + i * (305 / Math.max(res.length - 1, 1)), v }; });

  let svg = `<rect width="700" height="400" fill="#fff"/>
    <text x="95" y="16" text-anchor="middle" font-size="10.5" font-weight="700" fill="#475569">UTILISATEURS</text>
    <text x="325" y="16" text-anchor="middle" font-size="10.5" font-weight="700" fill="#475569">RÔLES RBAC</text>
    <text x="525" y="16" text-anchor="middle" font-size="10.5" font-weight="700" fill="#475569">RESSOURCES</text>`;

  g.edges.forEach(e => {
    const a = pos[e.src], b = pos[e.dst];
    if (!a || !b) return;
    const cross = a.v.tenant_id !== b.v.tenant_id;
    svg += `<line x1="${a.x}" y1="${a.y}" x2="${b.x}" y2="${b.y}" stroke="${cross ? "#dc2626" : (e.rel === "CAN_ACCESS" ? "#93c5fd" : "#cbd5e1")}" stroke-width="${cross ? 3.2 : 1.1}" ${cross ? 'stroke-dasharray="5,3"' : ""} opacity="${cross ? 1 : 0.72}"/>`;
  });

  Object.values(pos).forEach(({ x, y, v }) => {
    const fill = v.is_cross_tenant_target ? "#dc2626" : (v.type === "user" ? "#2563eb" : (v.type === "role" ? "#d97706" : "#059669"));
    const r = v.type === "user" ? 6 : Math.min(18, 9 + v.degree * 0.5);
    const shortId = v.id.split(":")[1] || v.id;
    const tx = v.type === "user" ? x - 10 : (v.type === "resource" ? x + r + 5 : x);
    const anchor = v.type === "user" ? "end" : (v.type === "resource" ? "start" : "middle");
    const ty = v.type === "role" ? y - r - 4 : y + 3;
    svg += `<circle cx="${x}" cy="${y}" r="${r}" fill="${fill}" stroke="#0e2426" stroke-width="1"/>`;
    svg += `<text x="${tx}" y="${ty}" text-anchor="${anchor}" font-size="9.2" font-weight="600" fill="${v.is_cross_tenant_target ? '#b91c1c' : '#1e293b'}">${v.is_cross_tenant_target ? "[ALERTE] " + v.id : shortId}</text>`;
  });
  document.getElementById("rbac-svg").innerHTML = svg;
};

window.loadAlerts = async () => {
  const data = await Api.getAlerts();
  document.getElementById("alerts-list").innerHTML = data.alerts.map(a => `
    <div class="alert-card ${a.severity}">
      <div style="display:flex; justify-content:space-between; align-items:center;">
        <div>
          <span class="pill ${a.severity==='CRITICAL'?'pill-red':'pill-orange'}">${a.severity}</span>
          <strong style="margin-left:8px;">${a.entity_id}</strong>
          <span style="color:var(--muted); margin-left:6px;">(${a.tenant_id} · ${a.anomaly_type})</span>
        </div>
        <span class="pill ${a.status==='OPEN'?'pill-red':'pill-green'}">${a.status}</span>
      </div>
      <p style="margin:6px 0 3px;"><strong>Motif GraphFrames :</strong> ${a.reason}</p>
      <p style="margin:0; font-size:12px; color:#475569;"><strong>Action recommandée :</strong> ${a.recommended_action}</p>
      ${a.status === "OPEN" ? `
      <div style="margin-top:8px; display:flex; gap:8px;">
        <button class="btn btn-danger btn-sm" onclick="decide('${a.alert_id}','BLOCK')">🛡 Bloquer / Révoquer l'accès</button>
        <button class="btn btn-outline btn-sm" onclick="decide('${a.alert_id}','IGNORE')">Écarter</button>
      </div>` : `
      <div style="margin-top:8px; display:flex; justify-content:space-between; align-items:center; font-size:12px; color:#065f46;">
        <span>✔ ${a.resolution_note}</span>
        <button class="btn btn-outline btn-sm" onclick="decide('${a.alert_id}','REOPEN')">Réouvrir</button>
      </div>`}
    </div>`).join("");
};

window.decide = async (id, action) => {
  await Api.decideAlert(id, action, currentUser);
  toast(`Décision enregistrée : ${id} -> ${action}`);
  loadAlerts();
  refreshOverview();
};

window.loadSupervision = async () => {
  const [h, l] = await Promise.all([Api.getHealth(), Api.getLogs()]);
  document.getElementById("layers-body").innerHTML = h.layers.map(x => `
    <tr><td><strong>${x.layer}</strong></td><td><code>${x.path}</code></td><td>${x.files_count}</td><td><span class="pill pill-green">${x.status}</span></td></tr>`).join("");
  document.getElementById("delta-hist-body").innerHTML = h.delta_history.map(d => `
    <tr><td><strong>v${d.version}</strong></td><td>${d.timestamp}</td><td>${d.operation}</td><td><code>${JSON.stringify(d.operationMetrics)}</code></td></tr>`).join("");
  document.getElementById("services-list").innerHTML = h.services.map(s => `
    <div style="display:flex; justify-content:space-between; padding:6px 0; border-bottom:1px solid #f1f5f9;">
      <div><strong>${s.name}</strong> <span style="color:var(--muted); font-size:11.5px;">— ${s.detail}</span></div>
      <span class="pill ${s.up?'pill-green':'pill-orange'}">${s.up?'ACTIF':'STANDBY (Local)'}</span>
    </div>`).join("");
  document.getElementById("audit-logs-body").innerHTML = l.logs.map(x => `
    <tr><td>${x.timestamp.replace("T"," ").slice(0,19)}</td><td><span class="pill pill-blue">${x.kind}</span></td><td>${x.actor}</td><td>${x.summary}</td></tr>`).join("");
  document.getElementById("scen-watermark-text").textContent = h.scenarios.late_event_watermark;
};

// Paramètres URL pour accès direct / captures automatisées
const params = new URLSearchParams(location.search);
if (params.get("direct") === "1") {
  enterApp();
  if (params.get("soutenance") === "1") {
    toggleSoutenance(true);
  } else if (params.get("tab")) {
    switchTab(params.get("tab"));
  }
}
