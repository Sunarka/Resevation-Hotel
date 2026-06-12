/* ================================================================
   HorizonStay — Distributed Hotel Reservation System
   script.js · Vanilla JS · No dependencies
================================================================ */

"use strict";

/* ----------------------------------------------------------------
   CONSTANTS & STATE
---------------------------------------------------------------- */
const ROOM_TYPES  = ["Standard", "Deluxe", "Suite", "Presidential"];
const GUEST_NAMES = [
  "Budi Santoso","Siti Rahayu","Agus Pratama","Dewi Kusuma",
  "Rizky Firmansyah","Anisa Maharani","Hendra Wijaya","Linda Puspita",
  "Fajar Nugroho","Rina Handayani","Yusuf Hidayat","Maya Setiawati",
];

const ACTIVITY_TEMPLATES = [
  { msg: "Reservation {id} created for {guest}",        type: "green"  },
  { msg: "Worker {node} processing request {id}",        type: "cyan"   },
  { msg: "RabbitMQ message received on payment_queue",   type: "orange" },
  { msg: "Leader Node 3 confirmed payment for {id}",     type: "cyan"   },
  { msg: "MySQL: reservation {id} persisted to DB",      type: "purple" },
  { msg: "Load Balancer routed request to {node}",       type: "cyan"   },
  { msg: "Hirschberg–Sinclair: Leader election stable",  type: "green"  },
  { msg: "Probe CW sent from {node} — phase 2, hop=4",  type: "purple" },
  { msg: "Reply CCW received at {node}",                 type: "purple" },
  { msg: "Health check passed for all 3 worker nodes",   type: "green"  },
];

let reservations   = [];
let activityLog    = [];
let rrCounter      = 0;
let uptimeSeconds  = 0;
let mqMessages     = 1284;
let lbRequests     = 421;
let n1Req = 127, n2Req = 203, n3Req = 891;

/* ----------------------------------------------------------------
   SEED DATA
---------------------------------------------------------------- */
function seedData() {
  const now = Date.now();
  for (let i = 0; i < 10; i++) {
    const checkIn  = new Date(now - (10 - i) * 86400000 * 1.5);
    const checkOut = new Date(checkIn.getTime() + (Math.floor(Math.random() * 4) + 1) * 86400000);
    reservations.push({
      id:        genId(),
      guest:     GUEST_NAMES[i % GUEST_NAMES.length],
      roomType:  ROOM_TYPES[i % ROOM_TYPES.length],
      checkIn:   fmtDate(checkIn),
      checkOut:  fmtDate(checkOut),
      createdAt: fmtDateTime(new Date(now - (10 - i) * 3600000 * 2)),
      node:      `payment-${(i % 3) + 1}`,
    });
  }

  // Seed activity log
  const seedActivities = [
    { msg: "Hirschberg–Sinclair: Leader election completed — Node 3 elected", type: "green" },
    { msg: "Phase 0 done: hop=1, probe CW+CCW sent",  type: "purple" },
    { msg: "Phase 1 done: hop=2, both replies received", type: "purple" },
    { msg: "Phase 2: hop=4 ≥ TOTAL_NODES=3 → Victory declared", type: "cyan" },
    { msg: "RabbitMQ connected on amqp://rabbitmq:5672", type: "orange" },
    { msg: "MySQL connected to hotel_db", type: "green" },
    { msg: "Load Balancer online — 3 upstreams registered", type: "cyan" },
    { msg: "Worker payment-1 registered (Node 1)", type: "green" },
    { msg: "Worker payment-2 registered (Node 2)", type: "green" },
    { msg: "Worker payment-3 registered as Leader (Node 3)", type: "cyan" },
  ];
  seedActivities.reverse().forEach((a, i) => {
    activityLog.push({
      msg:  a.msg,
      type: a.type,
      time: new Date(Date.now() - (10 - i) * 60000),
    });
  });
}

/* ----------------------------------------------------------------
   UTILITIES
---------------------------------------------------------------- */
function genId() {
  return "RSV-" + Math.random().toString(36).substring(2, 8).toUpperCase();
}

function fmtDate(d) {
  return d.toISOString().split("T")[0];
}

function fmtDateTime(d) {
  return d.toLocaleString("id-ID", {
    day: "2-digit", month: "short", year: "numeric",
    hour: "2-digit", minute: "2-digit",
  });
}

function fmtTime(d) {
  return d.toLocaleTimeString("id-ID", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function nextNode() {
  const n = (rrCounter % 3) + 1;
  rrCounter++;
  return `payment-${n}`;
}

function escHtml(s) {
  return String(s)
    .replace(/&/g,"&amp;").replace(/</g,"&lt;")
    .replace(/>/g,"&gt;").replace(/"/g,"&quot;");
}

function animateCount(id, target) {
  const el = document.getElementById(id);
  if (!el) return;
  const start    = parseInt(el.textContent.replace(/\D/g,"")) || 0;
  const duration = 700;
  const t0       = performance.now();
  function step(now) {
    const p = Math.min((now - t0) / duration, 1);
    const e = 1 - Math.pow(1 - p, 3);
    el.textContent = Math.round(start + (target - start) * e).toLocaleString();
    if (p < 1) requestAnimationFrame(step);
  }
  requestAnimationFrame(step);
}

/* ----------------------------------------------------------------
   NAVIGATION
---------------------------------------------------------------- */
const PAGE_LABELS = {
  "dashboard":       "Dashboard",
  "reservations":    "Reservations",
  "new-reservation": "New Reservation",
  "monitoring":      "Monitoring",
  "architecture":    "Architecture",
};

function goToPage(id) {
  document.querySelectorAll(".page").forEach(p => p.classList.remove("active"));
  const page = document.getElementById("page-" + id);
  if (page) page.classList.add("active");

  document.querySelectorAll(".nav-link").forEach(a => {
    a.classList.toggle("active", a.dataset.page === id);
  });

  const bc = document.getElementById("bcPage");
  if (bc) bc.textContent = PAGE_LABELS[id] || id;

  if (window.innerWidth <= 900)
    document.getElementById("sidebar").classList.remove("open");

  if (id === "dashboard")    renderDashboard();
  if (id === "reservations") renderReservationPage();
  if (id === "monitoring")   animateNodeBars();
}

/* ----------------------------------------------------------------
   LOAD LEADER  (public API function)
---------------------------------------------------------------- */
function loadLeader() {
  const leaderName = "Node 3 (payment-3)";
  setEl("scLeader",       "Node 3");
  setEl("topbarLeaderName", "Node 3");
  setEl("monLeader",      leaderName);
  addActivityLog("Leader confirmed: Node 3 (payment-3) responding to who_is_leader", "green");
}

/* ----------------------------------------------------------------
   LOAD REPORT  (public API function)
---------------------------------------------------------------- */
function loadReport() {
  updateStats();
  addActivityLog("Dashboard report refreshed — " + reservations.length + " reservations loaded", "cyan");
}

/* ----------------------------------------------------------------
   STATS
---------------------------------------------------------------- */
function updateStats() {
  const today  = fmtDate(new Date());
  const total  = reservations.length;
  const active = reservations.filter(r => r.checkOut >= today).length;

  animateCount("scTotal", total);
  animateCount("mqMessages", mqMessages);
  animateCount("dbRows",     total);
  animateCount("lbRequests", lbRequests);

  const badge = document.getElementById("navBadge");
  if (badge) badge.textContent = total;
}

function setEl(id, val) {
  const el = document.getElementById(id);
  if (el) el.textContent = val;
}

/* ----------------------------------------------------------------
   DASHBOARD RENDER
---------------------------------------------------------------- */
function renderDashboard() {
  updateStats();
  renderDashTable();
  renderActivityFeed();
}

function renderDashTable() {
  const wrap = document.getElementById("dashTable");
  if (!wrap) return;
  const recent = [...reservations].reverse().slice(0, 6);
  if (!recent.length) {
    wrap.innerHTML = emptyState("No reservations yet", "Reserve a room to see data here.", "new-reservation");
    return;
  }
  wrap.innerHTML = `<div class="data-table-wrap">${tableHTML(recent)}</div>`;
}

/* ----------------------------------------------------------------
   ACTIVITY FEED
---------------------------------------------------------------- */
function addActivityLog(msg, type = "cyan") {
  activityLog.unshift({ msg, type, time: new Date() });
  if (activityLog.length > 50) activityLog.pop();
  renderActivityFeed();
}

function renderActivityFeed() {
  const feed = document.getElementById("activityFeed");
  if (!feed) return;
  feed.innerHTML = activityLog.slice(0, 14).map(a => `
    <div class="activity-item">
      <span class="ai-dot ${a.type}"></span>
      <div class="ai-body">
        <div class="ai-msg">${escHtml(a.msg)}</div>
        <div class="ai-time">${fmtTime(a.time)}</div>
      </div>
    </div>`).join("");
}

/* ----------------------------------------------------------------
   RESERVATION PAGE
---------------------------------------------------------------- */
function renderReservationPage() {
  const panel = document.getElementById("reservationPanel");
  if (!panel) return;

  const q    = (document.getElementById("searchQ")?.value || "").toLowerCase();
  const type = document.getElementById("filterType")?.value || "";

  let data = [...reservations].reverse();
  if (q)    data = data.filter(r =>
    r.guest.toLowerCase().includes(q) ||
    r.id.toLowerCase().includes(q) ||
    r.roomType.toLowerCase().includes(q)
  );
  if (type) data = data.filter(r => r.roomType === type);

  if (!data.length) {
    panel.innerHTML = emptyState(
      q || type ? "No matching reservations" : "No reservations yet",
      q || type ? "Try clearing your search or filter." : "Create a new reservation to get started.",
      "new-reservation"
    );
    return;
  }
  panel.innerHTML = `<div class="data-table-wrap">${tableHTML(data)}</div>`;
}

/* ----------------------------------------------------------------
   TABLE HTML
---------------------------------------------------------------- */
function tableHTML(data) {
  const rows = data.map(r => `
    <tr>
      <td class="td-id">${r.id}</td>
      <td class="td-guest">${escHtml(r.guest)}</td>
      <td><span class="room-pill ${r.roomType.toLowerCase()}">${r.roomType}</span></td>
      <td>${r.checkIn}</td>
      <td>${r.checkOut}</td>
      <td style="font-size:11px;color:var(--text-3)">${r.createdAt}</td>
    </tr>`).join("");
  return `
    <table class="data-table">
      <thead><tr>
        <th>Reservation ID</th><th>Guest Name</th><th>Room Type</th>
        <th>Check-in</th><th>Check-out</th><th>Created At</th>
      </tr></thead>
      <tbody>${rows}</tbody>
    </table>`;
}

/* ----------------------------------------------------------------
   EMPTY STATE
---------------------------------------------------------------- */
function emptyState(title, sub, gotoId) {
  return `
    <div class="empty-state">
      <div class="es-icon">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5">
          <rect x="3" y="4" width="18" height="18" rx="2"/>
          <line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/>
          <line x1="3" y1="10" x2="21" y2="10"/>
        </svg>
      </div>
      <div class="es-title">${title}</div>
      <div class="es-sub">${sub}</div>
      ${gotoId ? `<button class="btn-primary" onclick="goToPage('${gotoId}')">+ New Reservation</button>` : ""}
    </div>`;
}

/* ----------------------------------------------------------------
   RESERVE ROOM  (public API function)
---------------------------------------------------------------- */
function reserveRoom() {
  const guest    = document.getElementById("guestName")?.value.trim();
  const roomType = document.getElementById("roomType")?.value;
  const checkIn  = document.getElementById("checkIn")?.value;
  const checkOut = document.getElementById("checkOut")?.value;

  // Validate
  const invalids = [];
  if (!guest)    invalids.push("guestName");
  if (!roomType) invalids.push("roomType");
  if (!checkIn)  invalids.push("checkIn");
  if (!checkOut) invalids.push("checkOut");
  if (checkIn && checkOut && checkOut <= checkIn) invalids.push("checkOut");

  ["guestName","roomType","checkIn","checkOut"].forEach(id => {
    const el = document.getElementById(id);
    if (el) el.style.borderColor = invalids.includes(id) ? "var(--red)" : "";
  });

  if (invalids.length) {
    shakeForm();
    return;
  }

  const assignedNode = nextNode();
  const nodeNum      = assignedNode.split("-")[1];

  // Update flow UI
  setEl("flowWorker", `Node ${nodeNum} (${assignedNode})`);

  // Show loading
  showLoading(true, "Routing to Load Balancer…");

  // Simulate distributed processing steps
  const steps = document.querySelectorAll(".flow-step");
  let stepIdx = 0;

  const stepMessages = [
    "Connecting to Load Balancer…",
    `Routing to ${assignedNode} (Node ${nodeNum})…`,
    "Forwarding to Leader Node 3…",
    "Persisting to MySQL…",
  ];

  function advanceStep() {
    if (stepIdx < steps.length) {
      if (stepIdx > 0) steps[stepIdx - 1].className = "flow-step done";
      steps[stepIdx].className = "flow-step active";
      const status = steps[stepIdx].querySelector(".fs-status");
      if (status) status.textContent = stepIdx < steps.length - 1 ? "Active" : "Writing";
      setEl("loadingText", stepMessages[stepIdx] || "Processing…");
      stepIdx++;
      setTimeout(advanceStep, 380);
    } else {
      // All steps done
      steps.forEach(s => { s.className = "flow-step done"; const st = s.querySelector(".fs-status"); if(st) st.textContent = "Done"; });

      const newRes = {
        id:        genId(),
        guest,
        roomType,
        checkIn,
        checkOut,
        createdAt: fmtDateTime(new Date()),
        node:      assignedNode,
      };
      reservations.push(newRes);
      mqMessages += Math.floor(Math.random() * 3) + 1;
      lbRequests += 1;

      // Activity log entries
      addActivityLog(`Load Balancer routed request to ${assignedNode}`, "cyan");
      addActivityLog(`Worker ${assignedNode} received reservation request`, "cyan");
      addActivityLog(`Leader Node 3 processing payment for ${newRes.id}`, "green");
      addActivityLog(`MySQL: ${newRes.id} persisted for ${guest}`, "purple");
      addActivityLog(`RabbitMQ: payment confirmed on queue`, "orange");
      addActivityLog(`Reservation ${newRes.id} created for ${guest}`, "green");

      showLoading(false);
      showModal(newRes, assignedNode);
      updateStats();

      // Reset steps after delay
      setTimeout(() => {
        steps.forEach(s => { s.className = "flow-step idle"; const st = s.querySelector(".fs-status"); if(st) st.textContent = "Idle"; });
      }, 3000);
    }
  }

  setTimeout(advanceStep, 200);
}

/* ----------------------------------------------------------------
   RESET FORM  (public API function)
---------------------------------------------------------------- */
function resetForm() {
  ["guestName","roomType","checkIn","checkOut"].forEach(id => {
    const el = document.getElementById(id);
    if (el) { el.value = ""; el.style.borderColor = ""; }
  });
  setDefaultDates();
}

/* ----------------------------------------------------------------
   REFRESH DASHBOARD  (public API function)
---------------------------------------------------------------- */
function refreshDashboard() {
  const btn = document.getElementById("refreshTopBtn");
  if (btn) btn.classList.add("spin");

  // Simulate metric fluctuation
  n1Req += Math.floor(Math.random() * 8);
  n2Req += Math.floor(Math.random() * 8);
  n3Req += Math.floor(Math.random() * 20);
  mqMessages += Math.floor(Math.random() * 5);
  lbRequests += Math.floor(Math.random() * 4);

  setEl("n1req", n1Req);
  setEl("n2req", n2Req);
  setEl("n3req", n3Req);

  setTimeout(() => {
    renderDashboard();
    addActivityLog("Dashboard refreshed — metrics updated", "cyan");
    if (btn) btn.classList.remove("spin");
  }, 750);
}

/* ----------------------------------------------------------------
   LOADING OVERLAY
---------------------------------------------------------------- */
function showLoading(show, msg) {
  const ov = document.getElementById("loadingOverlay");
  if (ov) ov.classList.toggle("show", show);
  if (msg) setEl("loadingText", msg);
}

/* ----------------------------------------------------------------
   SUCCESS MODAL
---------------------------------------------------------------- */
function showModal(res, node) {
  const receipt = document.getElementById("modalReceipt");
  if (receipt) {
    receipt.innerHTML = [
      ["Reservation ID", res.id],
      ["Guest",          escHtml(res.guest)],
      ["Room Type",      res.roomType],
      ["Check-in",       res.checkIn],
      ["Check-out",      res.checkOut],
      ["Routed via",     `${node} → Leader (Node 3)`],
      ["Database",       "MySQL · hotel_db"],
    ].map(([k,v]) => `
      <div class="mr-row">
        <span class="mr-k">${k}</span>
        <span class="mr-v">${v}</span>
      </div>`).join("");
  }
  document.getElementById("modalBg")?.classList.add("open");
  resetForm();
}

function closeModal() {
  document.getElementById("modalBg")?.classList.remove("open");
}

/* ----------------------------------------------------------------
   SHAKE FORM
---------------------------------------------------------------- */
function shakeForm() {
  const fp = document.querySelector(".form-panel");
  if (!fp) return;
  fp.style.animation = "none";
  requestAnimationFrame(() => { fp.style.animation = "shake 0.38s ease"; });
}

(function injectShake() {
  const s = document.createElement("style");
  s.textContent = `@keyframes shake{0%,100%{transform:translateX(0)}20%{transform:translateX(-7px)}40%{transform:translateX(7px)}60%{transform:translateX(-4px)}80%{transform:translateX(4px)}}`;
  document.head.appendChild(s);
})();

/* ----------------------------------------------------------------
   NODE BAR ANIMATION (Monitoring page)
---------------------------------------------------------------- */
function animateNodeBars() {
  document.querySelectorAll(".nmc-bar").forEach(bar => {
    const w = bar.style.width;
    bar.style.width = "0%";
    setTimeout(() => { bar.style.width = w; }, 100);
  });
}

/* ----------------------------------------------------------------
   UPTIME COUNTER
---------------------------------------------------------------- */
function startUptime() {
  const el = document.getElementById("uptimeDisplay");
  setInterval(() => {
    uptimeSeconds++;
    const h = String(Math.floor(uptimeSeconds / 3600)).padStart(2, "0");
    const m = String(Math.floor((uptimeSeconds % 3600) / 60)).padStart(2, "0");
    const s = String(uptimeSeconds % 60).padStart(2, "0");
    if (el) el.textContent = `${h}:${m}:${s}`;
  }, 1000);
}

/* ----------------------------------------------------------------
   AUTO ACTIVITY (simulates live system)
---------------------------------------------------------------- */
function startAutoActivity() {
  setInterval(() => {
    const tpl = ACTIVITY_TEMPLATES[Math.floor(Math.random() * ACTIVITY_TEMPLATES.length)];
    const node = `payment-${Math.floor(Math.random() * 3) + 1}`;
    const id   = genId();
    const guest = GUEST_NAMES[Math.floor(Math.random() * GUEST_NAMES.length)];
    const msg = tpl.msg
      .replace("{id}", id)
      .replace("{node}", node)
      .replace("{guest}", guest);
    addActivityLog(msg, tpl.type);

    // Tick node request counts slightly
    n1Req += (Math.random() > 0.6) ? 1 : 0;
    n2Req += (Math.random() > 0.6) ? 1 : 0;
    n3Req += (Math.random() > 0.4) ? 1 : 0;
    setEl("n1req", n1Req);
    setEl("n2req", n2Req);
    setEl("n3req", n3Req);

  }, 4500);
}

/* ----------------------------------------------------------------
   DEFAULT DATES
---------------------------------------------------------------- */
function setDefaultDates() {
  const today    = fmtDate(new Date());
  const tomorrow = fmtDate(new Date(Date.now() + 86400000));
  const ci = document.getElementById("checkIn");
  const co = document.getElementById("checkOut");
  if (ci) { ci.value = today;    ci.min = today; }
  if (co) { co.value = tomorrow; co.min = today; }
}

/* ----------------------------------------------------------------
   RING HERO ANIMATION
---------------------------------------------------------------- */
function startHeroRing() {
  const nodes = ["hrN1","hrN3","hrN2"];
  let i = 0;
  setInterval(() => {
    nodes.forEach((id, idx) => {
      const el = document.getElementById(id);
      if (!el) return;
      const active = idx === i;
      el.style.opacity   = active ? "1" : "0.55";
      el.style.transform = active
        ? (id === "hrN1" ? "translateX(-50%) scale(1.18)" : "scale(1.18)")
        : (id === "hrN1" ? "translateX(-50%)" : "scale(1)");
    });
    i = (i + 1) % 3;
  }, 1300);
}

/* ----------------------------------------------------------------
   BIND EVENTS
---------------------------------------------------------------- */
function bindEvents() {
  // Nav links
  document.querySelectorAll(".nav-link[data-page]").forEach(a => {
    a.addEventListener("click", e => { e.preventDefault(); goToPage(a.dataset.page); });
  });

  // Panel links (View all →)
  document.querySelectorAll(".panel-link[data-page]").forEach(a => {
    a.addEventListener("click", e => { e.preventDefault(); goToPage(a.dataset.page); });
  });

  // Hamburger
  const ham = document.getElementById("hamburger");
  const sb  = document.getElementById("sidebar");
  if (ham && sb) {
    ham.addEventListener("click", () => sb.classList.toggle("open"));
    document.addEventListener("click", e => {
      if (window.innerWidth <= 900 && !sb.contains(e.target) && !ham.contains(e.target))
        sb.classList.remove("open");
    });
  }

  // Refresh button
  document.getElementById("refreshTopBtn")?.addEventListener("click", refreshDashboard);

  // Search + filter
  document.getElementById("searchQ")?.addEventListener("input", renderReservationPage);
  document.getElementById("filterType")?.addEventListener("change", renderReservationPage);

  // Modal backdrop
  document.getElementById("modalBg")?.addEventListener("click", e => {
    if (e.target.id === "modalBg") closeModal();
  });
}

/* ----------------------------------------------------------------
   INIT
---------------------------------------------------------------- */
document.addEventListener("DOMContentLoaded", () => {
  seedData();
  bindEvents();
  setDefaultDates();
  startUptime();
  startHeroRing();
  startAutoActivity();
  loadLeader();
  renderDashboard();
  goToPage("dashboard");

  setTimeout(animateNodeBars, 600);
});