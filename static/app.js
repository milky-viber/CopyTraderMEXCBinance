const $ = (id) => document.getElementById(id);

let appState = {
  running: false,
  dry_run: true,
};

function showToast(msg, type = "ok") {
  const el = $("toast");
  el.textContent = msg;
  el.className = `toast ${type}`;
  clearTimeout(showToast._t);
  showToast._t = setTimeout(() => el.classList.add("hidden"), 4500);
}

async function api(path, options = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.detail || data.message || `Request failed (${res.status})`);
  }
  return data;
}

// ---------- Tabs ----------
document.querySelectorAll(".tab").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
    document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
    btn.classList.add("active");
    $(`tab-${btn.dataset.tab}`).classList.add("active");
  });
});

// ---------- Render Status ----------
function renderStatus(st) {
  appState.running = st.running;
  appState.dry_run = st.dry_run;

  const badge = $("statusBadge");
  const toggleBtn = $("btnToggle");

  if (!st.running) {
    badge.className = "badge badge-stopped";
    badge.textContent = "STOPPED";
    toggleBtn.textContent = "Start Copier";
    toggleBtn.className = "btn btn-primary";
  } else if (st.dry_run) {
    badge.className = "badge badge-dry";
    badge.textContent = "RUNNING · DRY RUN";
    toggleBtn.textContent = "Stop Copier";
    toggleBtn.className = "btn btn-danger";
  } else {
    badge.className = "badge badge-live";
    badge.textContent = "RUNNING · LIVE";
    toggleBtn.textContent = "Stop Copier";
    toggleBtn.className = "btn btn-danger";
  }

  const mexcBal = st.balances?.mexc_usdt;
  const binBal = st.balances?.binance_usdt;
  $("kpiMexcBal").textContent = mexcBal !== null && mexcBal !== undefined ? `$${mexcBal.toFixed(2)}` : "—";
  $("kpiMexcSub").textContent = st.has_mexc_keys ? "API key saved" : "API key missing";

  $("kpiBinanceBal").textContent = binBal !== null && binBal !== undefined ? `$${binBal.toFixed(2)}` : "—";
  $("kpiBinanceSub").textContent = st.has_binance_keys ? "API key saved" : "API key missing";

  if (st.stats) {
    $("kpiCopied").textContent = st.stats.copied;
    $("kpiErrors").textContent = `${st.stats.errors} errors · ${st.stats.skipped} skipped`;
    $("kpiLatency").textContent = `${st.stats.avg_latency_ms} ms`;
  }

  $("kpiMode").textContent = `${(st.market_type || "futures").toUpperCase()} · ${(st.copy_direction || "same").toUpperCase()} · ${st.dry_run ? "DRY RUN" : "LIVE"}`;
}

// ---------- Render Trades ----------
function formatTime(ms) {
  const d = new Date(ms);
  return d.toLocaleTimeString([], { hour12: false });
}

function tradeRowHtml(t) {
  const mSideClass = t.mexc_side === "buy" ? "side-buy" : "side-sell";
  const bSideClass = t.binance_side === "buy" ? "side-buy" : "side-sell";
  const bCell = t.binance_symbol
    ? `<span class="${bSideClass}">${(t.binance_side || "").toUpperCase()}</span> ${t.binance_qty} @ ${t.binance_price || "mkt"}`
    : "—";

  return `
    <tr>
      <td>${formatTime(t.created_at)}</td>
      <td><strong>${t.mexc_symbol}</strong></td>
      <td><span class="${mSideClass}">${t.mexc_side.toUpperCase()}</span> ${t.mexc_qty} @ ${t.mexc_price}</td>
      <td>${bCell}</td>
      <td><span class="pill pill-${t.status}">${t.status}</span></td>
      <td>${t.latency_ms ? `${t.latency_ms} ms` : "—"}</td>
      <td class="muted">${t.note || ""}</td>
    </tr>
  `;
}

function renderTrades(trades) {
  const tbody = $("tradesBody");
  if (!trades || trades.length === 0) {
    tbody.innerHTML = `<tr class="empty-row"><td colspan="7">No trades yet. Configure your API keys or click "Test Trade" to see it in action.</td></tr>`;
    return;
  }
  tbody.innerHTML = trades.map(tradeRowHtml).join("");
}

function prependTrade(t) {
  const tbody = $("tradesBody");
  if (tbody.querySelector(".empty-row")) {
    tbody.innerHTML = "";
  }
  tbody.insertAdjacentHTML("afterbegin", tradeRowHtml(t));
}

// ---------- Render Logs ----------
function appendLog(entry) {
  const box = $("logBox");
  const div = document.createElement("div");
  div.className = "log-line";
  div.innerHTML = `<span class="log-ts">[${entry.ts}]</span><span class="log-${entry.level}">${entry.level}</span><span></span>`;
  div.lastChild.textContent = entry.message;
  box.appendChild(div);
  box.scrollTop = box.scrollHeight;
}

// ---------- Load Config ----------
async function loadConfig() {
  const cfg = await api("/api/config");
  $("mexc_api_key").value = "";
  $("mexc_api_key").placeholder = cfg.mexc_api_key_masked || "Enter MEXC API Key";
  $("mexc_api_secret").value = "";
  $("mexc_api_secret").placeholder = cfg.mexc_api_secret_masked || "Enter MEXC API Secret";
  $("binance_api_key").value = "";
  $("binance_api_key").placeholder = cfg.binance_api_key_masked || "Enter Binance API Key";
  $("binance_api_secret").value = "";
  $("binance_api_secret").placeholder = cfg.binance_api_secret_masked || "Enter Binance API Secret";
  $("telegram_bot_token").value = "";
  $("telegram_bot_token").placeholder = cfg.telegram_bot_token_masked || "123456789:ABC...";
  $("telegram_chat_id").value = cfg.telegram_chat_id || "";
  $("telegram_enabled").checked = Boolean(cfg.telegram_enabled);

  $("market_type").value = cfg.market_type;
  $("copy_direction").value = cfg.copy_direction;
  $("dry_run").checked = Boolean(cfg.dry_run);
  $("volume_multiplier").value = cfg.volume_multiplier;
  $("leverage").value = cfg.leverage;
  $("min_order_usdt").value = cfg.min_order_usdt;
  $("max_order_usdt").value = cfg.max_order_usdt;
  $("poll_interval_ms").value = cfg.poll_interval_ms;

  $("watch_symbols").value = (cfg.watch_symbols || []).join(", ");
  $("ignore_symbols").value = (cfg.ignore_symbols || []).join(", ");

  const mapLines = Object.entries(cfg.symbol_map || {}).map(([k, v]) => `${k}=${v}`);
  $("symbol_map").value = mapLines.join("\n");

  updateLiveWarning();
}

function updateLiveWarning() {
  const isDry = $("dry_run").checked;
  $("liveWarning").classList.toggle("hidden", isDry);
}
$("dry_run").addEventListener("change", updateLiveWarning);

// ---------- Save Config ----------
$("settingsForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  try {
    const symbolMap = {};
    $("symbol_map").value.split("\n").forEach((line) => {
      const [k, v] = line.split("=").map((s) => (s || "").trim().toUpperCase());
      if (k && v) symbolMap[k] = v;
    });

    const payload = {
      mexc_api_key: $("mexc_api_key").value.trim(),
      mexc_api_secret: $("mexc_api_secret").value.trim(),
      binance_api_key: $("binance_api_key").value.trim(),
      binance_api_secret: $("binance_api_secret").value.trim(),
      telegram_enabled: $("telegram_enabled").checked,
      telegram_bot_token: $("telegram_bot_token").value.trim(),
      telegram_chat_id: $("telegram_chat_id").value.trim(),
      market_type: $("market_type").value,
      copy_direction: $("copy_direction").value,
      dry_run: $("dry_run").checked,
      volume_multiplier: parseFloat($("volume_multiplier").value) || 1.0,
      leverage: parseInt($("leverage").value, 10) || 5,
      min_order_usdt: parseFloat($("min_order_usdt").value) || 0,
      max_order_usdt: parseFloat($("max_order_usdt").value) || 0,
      poll_interval_ms: parseInt($("poll_interval_ms").value, 10) || 1000,
      watch_symbols: $("watch_symbols").value.split(",").map((s) => s.trim()).filter(Boolean),
      ignore_symbols: $("ignore_symbols").value.split(",").map((s) => s.trim()).filter(Boolean),
      symbol_map: symbolMap,
    };

    await api("/api/config", { method: "POST", body: JSON.stringify(payload) });
    await loadConfig();
    showToast("Settings saved successfully.", "ok");
  } catch (err) {
    showToast(err.message, "err");
  }
});

// ---------- Buttons ----------
$("btnToggle").addEventListener("click", async () => {
  try {
    if (appState.running) {
      await api("/api/stop", { method: "POST" });
      showToast("Copier stopped.", "ok");
    } else {
      if (!appState.dry_run) {
        const ok = confirm("LIVE TRADING is enabled. Real orders will be placed on Binance. Continue?");
        if (!ok) return;
      }
      await api("/api/start", { method: "POST" });
      showToast("Copier started.", "ok");
    }
  } catch (err) {
    showToast(err.message, "err");
  }
});

$("btnTestConn").addEventListener("click", async () => {
  const btn = $("btnTestConn");
  btn.disabled = true;
  btn.textContent = "Testing...";
  try {
    const res = await api("/api/test-connection", { method: "POST" });
    const box = $("connResult");
    box.classList.remove("hidden");
    const m = res.mexc;
    const b = res.binance;
    box.innerHTML = `
      <div><strong>MEXC:</strong> ${m.ok ? `✅ Connected (${m.latency_ms} ms) · Balance: $${m.usdt} USDT` : `❌ ${m.error}`}</div>
      <div style="margin-top:4px"><strong>Binance:</strong> ${b.ok ? `✅ Connected (${b.latency_ms} ms) · Balance: $${b.usdt} USDT` : `❌ ${b.error}`}</div>
    `;
  } catch (err) {
    showToast(err.message, "err");
  } finally {
    btn.disabled = false;
    btn.textContent = "Test Connections";
  }
});

$("btnSimulate").addEventListener("click", async () => {
  try {
    await api("/api/simulate-trade", {
      method: "POST",
      body: JSON.stringify({ symbol: "BTC/USDT", side: "buy", qty: 0.002, price: 95000 }),
    });
    showToast("Simulated trade processed.", "ok");
  } catch (err) {
    showToast(err.message, "err");
  }
});

$("btnClearTrades").addEventListener("click", async () => {
  await api("/api/trades", { method: "DELETE" });
  renderTrades([]);
  const st = await api("/api/status");
  renderStatus(st);
  showToast("Trade history cleared.", "ok");
});

$("btnTestTg").addEventListener("click", async () => {
  const btn = $("btnTestTg");
  btn.disabled = true;
  btn.textContent = "Sending...";
  try {
    await api("/api/test-telegram", { method: "POST" });
    showToast("Telegram test message sent!", "ok");
  } catch (err) {
    showToast(`Telegram error: ${err.message}`, "err");
  } finally {
    btn.disabled = false;
    btn.textContent = "Test Telegram";
  }
});

// ---------- Auth ----------
$("loginForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  const errBox = $("loginError");
  errBox.classList.add("hidden");
  try {
    await api("/api/auth/login", {
      method: "POST",
      body: JSON.stringify({ password: $("loginPassword").value }),
    });
    $("loginPassword").value = "";
    $("loginOverlay").classList.add("hidden");
    await bootstrapDashboard();
  } catch (err) {
    errBox.textContent = err.message;
    errBox.classList.remove("hidden");
  }
});

$("btnLogout").addEventListener("click", async () => {
  await api("/api/auth/logout", { method: "POST" });
  location.reload();
});

// ---------- SSE Stream & Bootstrap ----------
let _es = null;
function connectStream() {
  if (_es) _es.close();
  _es = new EventSource("/api/stream");
  _es.onmessage = (ev) => {
    try {
      const msg = JSON.parse(ev.data);
      if (msg.type === "status") renderStatus(msg.data);
      if (msg.type === "log") appendLog(msg.data);
      if (msg.type === "trade") prependTrade(msg.data);
    } catch (_) {}
  };
  _es.onerror = () => {
    _es.close();
    setTimeout(connectStream, 3000);
  };
}

async function bootstrapDashboard() {
  const [status, tradesData, logsData] = await Promise.all([
    api("/api/status"),
    api("/api/trades"),
    api("/api/logs"),
    loadConfig(),
  ]);
  renderStatus(status);
  renderTrades(tradesData.trades);
  $("logBox").innerHTML = "";
  (logsData.logs || []).forEach(appendLog);
  connectStream();
}

async function init() {
  try {
    const auth = await api("/api/auth/status");
    if (auth.auth_enabled) {
      $("btnLogout").classList.remove("hidden");
    }
    if (auth.auth_enabled && !auth.authenticated) {
      $("loginOverlay").classList.remove("hidden");
      $("loginPassword").focus();
      return;
    }
    await bootstrapDashboard();
  } catch (err) {
    showToast(`Failed to connect to server: ${err.message}`, "err");
  }
}

init();
