(() => {
  const LB_WS_BASE = `ws://${window.location.hostname}:8080/ws`;
  const TELEMETRY_WS = `ws://${window.location.host}/api/telemetry/ws`;

  const history = [];
  const MAX_POINTS = 60;
  const MAX_FRAMES = 40;

  const el = (id) => document.getElementById(id);

  // ---- Telemetry WebSocket ----
  function connectTelemetry() {
    const badge = el("telemetryStatus");
    const ws = new WebSocket(TELEMETRY_WS);

    ws.onopen = () => {
      badge.textContent = "Telemetry Live";
      badge.className = "pill pill-ok";
    };

    ws.onmessage = (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.type === "cluster_snapshot") {
        renderSnapshot(msg);
      } else if (msg.type === "frame") {
        appendFrame(msg);
      }
    };

    ws.onclose = () => {
      badge.textContent = "Telemetry Reconnecting...";
      badge.className = "pill pill-warn";
      setTimeout(connectTelemetry, 1500);
    };
  }

  function renderSnapshot(snap) {
    const s = snap.summary;
    el("kpiConns").textContent = s.total_connections;
    el("kpiThroughput").innerHTML = `${s.msgs_per_sec.toFixed(1)} <span class="unit">msg/s</span>`;
    el("kpiP95").innerHTML = `${s.p95_latency_ms.toFixed(2)} <span class="unit">ms</span>`;
    el("kpiP50P99").textContent = `P50: ${s.p50_latency_ms.toFixed(2)}ms · P99: ${s.p99_latency_ms.toFixed(2)}ms`;
    el("kpiRouted").textContent = snap.broker.total_routed;
    el("kpiDropped").textContent = `Backpressure dropped: ${s.dropped_messages_total}`;

    el("lbInfo").textContent =
      `L7 LB :${snap.load_balancer.port} (${snap.load_balancer.strategy}) · Proxied: ${snap.load_balancer.total_proxied} · Failovers: ${snap.load_balancer.total_failovers}`;

    renderNodes(snap.nodes, snap.load_balancer.backends);

    history.push({ tps: s.msgs_per_sec, p95: s.p95_latency_ms });
    if (history.length > MAX_POINTS) history.shift();
    drawChart();
  }

  function renderNodes(nodes, lbBackends) {
    const lbMap = new Map(lbBackends.map((b) => [b.node_id, b]));
    const grid = el("nodesGrid");
    grid.innerHTML = "";
    nodes.forEach((n) => {
      const lb = lbMap.get(n.node_id) || {};
      const card = document.createElement("div");
      card.className = `node-card ${n.alive ? "" : "down"}`;
      card.innerHTML = `
        <div class="node-top">
          <div>
            <div class="node-name">${n.node_id}</div>
            <div class="node-region">${n.region} · :${n.port}</div>
          </div>
          <span class="pill ${n.alive ? "pill-ok" : "pill-err"}">${n.alive ? "HEALTHY" : "DOWN"}</span>
        </div>
        <div class="node-metrics">
          <div><span>WS Clients</span><strong>${n.active_connections}</strong></div>
          <div><span>Msgs In / Out</span><strong>${n.messages_in_total} / ${n.messages_out_total}</strong></div>
          <div><span>LB Routed</span><strong>${lb.total_requests || 0}</strong></div>
        </div>
        <div>
          <button class="btn ${n.alive ? "btn-danger" : "btn-success"}" data-chaos="${n.node_id}" data-action="${n.alive ? "kill" : "revive"}">
            ${n.alive ? "Simulate Node Crash (Kill)" : "Revive Edge Node"}
          </button>
        </div>
      `;
      grid.appendChild(card);
    });

    grid.querySelectorAll("button[data-chaos]").forEach((btn) => {
      btn.onclick = async () => {
        const nodeId = btn.getAttribute("data-chaos");
        const action = btn.getAttribute("data-action");
        await fetch(`/api/chaos/${nodeId}/${action}`, { method: "POST" });
      };
    });
  }

  function appendFrame(f) {
    const tbody = el("frameBody");
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td><code>${escapeHtml(f.channel)}</code></td>
      <td>${escapeHtml(f.origin_node)}</td>
      <td>${escapeHtml(f.user)}</td>
      <td>${f.bytes} B</td>
      <td>${escapeHtml(f.preview || "")}</td>
    `;
    tbody.prepend(tr);
    while (tbody.children.length > MAX_FRAMES) {
      tbody.removeChild(tbody.lastChild);
    }
  }

  function drawChart() {
    const canvas = el("metricsChart");
    const ctx = canvas.getContext("2d");
    const w = canvas.width;
    const h = canvas.height;
    ctx.clearRect(0, 0, w, h);

    // Subtle horizontal grid lines
    ctx.strokeStyle = "#1a2436";
    ctx.lineWidth = 1;
    for (let i = 1; i < 4; i++) {
      const y = (h / 4) * i;
      ctx.beginPath();
      ctx.moveTo(0, y);
      ctx.lineTo(w, y);
      ctx.stroke();
    }

    if (history.length < 2) return;

    const maxTps = Math.max(10, ...history.map((p) => p.tps));
    const maxLat = Math.max(5, ...history.map((p) => p.p95));

    plotLine(ctx, history.map((p) => p.tps), maxTps, "#22d3ee", w, h);
    plotLine(ctx, history.map((p) => p.p95), maxLat, "#f59e0b", w, h);
  }

  function plotLine(ctx, vals, maxVal, color, w, h) {
    ctx.strokeStyle = color;
    ctx.lineWidth = 2;
    ctx.beginPath();
    vals.forEach((v, idx) => {
      const x = (idx / Math.max(1, MAX_POINTS - 1)) * (w - 20) + 10;
      const y = h - 14 - (v / maxVal) * (h - 28);
      if (idx === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.stroke();
  }

  // ---- Playground Clients (Alice on edge-us-east, Bob on edge-eu-west) ----
  function createDemoClient({ user, preferredNode, nodeBadgeId, logId, onStroke }) {
    let ws = null;
    let backoffMs = 500;
    let manualClose = false;

    function connect() {
      manualClose = false;
      const badge = el(nodeBadgeId);
      badge.textContent = "connecting...";
      ws = new WebSocket(`${LB_WS_BASE}?user=${encodeURIComponent(user)}&node=${encodeURIComponent(preferredNode)}`);

      ws.onopen = () => {
        backoffMs = 500;
        ws.send(JSON.stringify({ op: "sub", channel: "room:demo" }));
      };

      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === "welcome") {
          badge.textContent = `${msg.node_id} (${msg.region})`;
        } else if (msg.type === "sub_ok" || msg.type === "presence") {
          renderPresence(msg.members || []);
        } else if (msg.type === "message") {
          if (msg.data && msg.data.kind === "stroke") {
            if (onStroke && msg.user !== user) onStroke(msg.data);
            return;
          }
          appendChat(logId, msg);
        }
      };

      ws.onclose = () => {
        badge.textContent = "reconnecting (failover)...";
        if (!manualClose) {
          setTimeout(connect, backoffMs);
          backoffMs = Math.min(5000, backoffMs * 1.5);
        }
      };
    }

    function sendChat(text) {
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ op: "pub", channel: "room:demo", data: text }));
      }
    }

    function sendStroke(stroke) {
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ op: "pub", channel: "room:demo", data: { kind: "stroke", ...stroke } }));
      }
    }

    function reconnect() {
      manualClose = true;
      if (ws) ws.close();
      setTimeout(connect, 150);
    }

    connect();
    return { sendChat, sendStroke, reconnect };
  }

  function renderPresence(members) {
    const container = el("presenceList");
    container.innerHTML = "";
    members.forEach((m) => {
      const chip = document.createElement("span");
      chip.className = "chip";
      chip.textContent = `${m.user} @ ${m.node_id}`;
      container.appendChild(chip);
    });
  }

  function appendChat(logId, msg) {
    const box = el(logId);
    const div = document.createElement("div");
    div.className = "chat-msg";
    const text = typeof msg.data === "string" ? msg.data : JSON.stringify(msg.data);
    div.innerHTML = `
      <div class="meta">
        <span><strong>${escapeHtml(msg.user)}</strong></span>
        <span>${escapeHtml(msg.origin_node)} &rarr; ${escapeHtml(msg.delivery_node)} (${msg.latency_ms ?? 0} ms)</span>
      </div>
      <div>${escapeHtml(text)}</div>
    `;
    box.appendChild(div);
    box.scrollTop = box.scrollHeight;
  }

  // ---- Collaborative Drawing Pad ----
  const collab = el("collabCanvas");
  const cctx = collab.getContext("2d");
  let drawing = false;
  let lastPt = null;

  function drawLine(x0, y0, x1, y1, color) {
    cctx.strokeStyle = color;
    cctx.lineWidth = 2.5;
    cctx.lineCap = "round";
    cctx.beginPath();
    cctx.moveTo(x0, y0);
    cctx.lineTo(x1, y1);
    cctx.stroke();
  }

  const clientA = createDemoClient({
    user: "Alice",
    preferredNode: "edge-us-east",
    nodeBadgeId: "clientANode",
    logId: "clientALog",
    onStroke: (s) => drawLine(s.x0, s.y0, s.x1, s.y1, "#f59e0b"),
  });

  const clientB = createDemoClient({
    user: "Bob",
    preferredNode: "edge-eu-west",
    nodeBadgeId: "clientBNode",
    logId: "clientBLog",
    onStroke: (s) => drawLine(s.x0, s.y0, s.x1, s.y1, "#22d3ee"),
  });

  function canvasPoint(e) {
    const rect = collab.getBoundingClientRect();
    return {
      x: ((e.clientX - rect.left) / rect.width) * collab.width,
      y: ((e.clientY - rect.top) / rect.height) * collab.height,
    };
  }

  collab.addEventListener("pointerdown", (e) => {
    drawing = true;
    lastPt = canvasPoint(e);
  });
  collab.addEventListener("pointermove", (e) => {
    if (!drawing || !lastPt) return;
    const pt = canvasPoint(e);
    drawLine(lastPt.x, lastPt.y, pt.x, pt.y, "#22d3ee");
    clientA.sendStroke({ x0: Math.round(lastPt.x), y0: Math.round(lastPt.y), x1: Math.round(pt.x), y1: Math.round(pt.y) });
    lastPt = pt;
  });
  window.addEventListener("pointerup", () => {
    drawing = false;
    lastPt = null;
  });

  el("clearCanvasBtn").onclick = () => cctx.clearRect(0, 0, collab.width, collab.height);
  el("clearFramesBtn").onclick = () => (el("frameBody").innerHTML = "");
  el("reconnectABtn").onclick = () => clientA.reconnect();
  el("reconnectBBtn").onclick = () => clientB.reconnect();

  el("clientAForm").onsubmit = (e) => {
    e.preventDefault();
    const inp = el("clientAInput");
    if (inp.value.trim()) {
      clientA.sendChat(inp.value.trim());
      inp.value = "";
    }
  };

  el("clientBForm").onsubmit = (e) => {
    e.preventDefault();
    const inp = el("clientBInput");
    if (inp.value.trim()) {
      clientB.sendChat(inp.value.trim());
      inp.value = "";
    }
  };

  el("burstBtn").onclick = () => {
    for (let i = 1; i <= 50; i++) {
      setTimeout(() => clientA.sendChat(`burst-packet #${i}`), i * 12);
    }
  };

  el("issueTokenBtn").onclick = async () => {
    const res = await fetch("/api/tokens", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ sub: "resume-reviewer", channels: ["room:demo", "alerts:*"], ttl_seconds: 3600 }),
    });
    const data = await res.json();
    el("tokenOutput").textContent = JSON.stringify(data, null, 2) +
      `\n\n# Connect using:\nws://127.0.0.1:8080/ws?token=${data.token}`;
    el("tokenPanel").classList.remove("hidden");
  };
  el("closeTokenBtn").onclick = () => el("tokenPanel").classList.add("hidden");

  function escapeHtml(str) {
    return String(str).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  }

  connectTelemetry();
})();
