(function () {
  const state = {
    mode: "DEMO", // "LIVE" when http4k backend responds on /api/health, else "DEMO"
    backendModeLabel: "DEMO",
    activeView: "fleet", // "fleet" or clusterId
    activeTab: "quorum", // "quorum" | "brokers" | "topics" | "waste"
    costRate: 0.12,
    hotDiskPct: 75,
    topicSearch: "",
    topicFilter: "all", // all | urp | az | unused | waste
    recFilter: "all",
    overview: null,
    snapshots: {}
  };

  const els = {
    navFleetBtn: document.getElementById("nav-fleet-btn"),
    fleetBadgeCount: document.getElementById("fleet-badge-count"),
    clusterCountPill: document.getElementById("cluster-count-pill"),
    clusterNavList: document.getElementById("cluster-nav-list"),
    inputCostRate: document.getElementById("input-cost-rate"),
    inputHotPct: document.getElementById("input-hot-pct"),
    labelHotPct: document.getElementById("label-hot-pct"),
    connDot: document.getElementById("conn-dot"),
    connModeLabel: document.getElementById("conn-mode-label"),
    connSubLabel: document.getElementById("conn-sub-label"),
    modePill: document.getElementById("mode-pill"),
    pageTitle: document.getElementById("page-title"),
    pageSubtitle: document.getElementById("page-subtitle"),
    kpiStrip: document.getElementById("kpi-strip"),
    clusterTabs: document.getElementById("cluster-tabs"),
    workspace: document.getElementById("workspace"),
    btnRefresh: document.getElementById("btn-refresh"),
    btnExportReport: document.getElementById("btn-export-report"),
    drawerBackdrop: document.getElementById("drawer-backdrop"),
    drawer: document.getElementById("detail-drawer"),
    drawerKicker: document.getElementById("drawer-kicker"),
    drawerTitle: document.getElementById("drawer-title"),
    drawerBody: document.getElementById("drawer-body"),
    drawerClose: document.getElementById("drawer-close"),
    toast: document.getElementById("toast")
  };

  function esc(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function formatBytes(bytes) {
    return window.QuorumLensMock.formatBytes(bytes || 0);
  }

  function formatUsd(val) {
    return "$" + Number(val || 0).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  function formatRetention(ms) {
    if (ms === -1) return "Infinite";
    const days = ms / 86_400_000;
    if (days >= 1) return Math.round(days) + "d";
    const hrs = ms / 3_600_000;
    return hrs.toFixed(1) + "h";
  }

  function formatAgo(ms) {
    if (ms == null) return "n/a";
    if (ms < 1000) return ms + "ms";
    return (ms / 1000).toFixed(1) + "s";
  }

  function healthDotClass(health) {
    if (health === "HEALTHY") return "dot-ok";
    if (health === "DEGRADED") return "dot-warn";
    return "dot-crit";
  }

  function healthPill(health) {
    const cls = health === "HEALTHY" ? "pill-ok" : health === "DEGRADED" ? "pill-warn" : "pill-crit";
    return `<span class="pill ${cls}">${esc(health)}</span>`;
  }

  function severityPill(sev) {
    const cls = sev === "CRITICAL" ? "pill-crit" : sev === "HIGH" ? "pill-warn" : sev === "MEDIUM" ? "pill-info" : "pill-neutral";
    return `<span class="pill ${cls}">${esc(sev)}</span>`;
  }

  function categoryLabel(cat) {
    const map = {
      UNUSED_TOPIC: "Unused / Idle Topic",
      AZ_IMBALANCE: "AZ Spread Violation",
      DISK_SKEW: "Broker Disk Skew",
      RETENTION_WASTE: "Retention / Compression",
      OVER_PROVISIONED: "Over-Partitioned",
      URP_ALERT: "URP / Offline Alert",
      QUORUM_RISK: "KRaft Quorum Risk"
    };
    return map[cat] || cat;
  }

  function showToast(msg) {
    els.toast.textContent = msg;
    els.toast.classList.remove("hidden");
    clearTimeout(showToast._t);
    showToast._t = setTimeout(() => els.toast.classList.add("hidden"), 2200);
  }

  async function copyText(text, label = "Copied to clipboard") {
    try {
      await navigator.clipboard.writeText(text);
      showToast(label);
    } catch {
      const ta = document.createElement("textarea");
      ta.value = text;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      document.body.removeChild(ta);
      showToast(label);
    }
  }

  function downloadFile(filename, content) {
    const blob = new Blob([content], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
    showToast(`Downloaded ${filename}`);
  }

  // Data Loading (auto-detects http4k backend vs standalone Demo mode)
  async function initData(forceRefresh = false) {
    if (window.location.protocol !== "file:") {
      try {
        const healthRes = await fetch("/api/health", { cache: "no-store" });
        if (healthRes.ok) {
          const h = await healthRes.json();
          state.mode = "LIVE";
          state.backendModeLabel = h.mode || "LIVE";
          await loadFromBackend(forceRefresh);
          updateConnectionUI();
          render();
          return;
        }
      } catch {
        // Fallback smoothly to standalone demo mode
      }
    }

    state.mode = "DEMO";
    rebuildDemoState();
    updateConnectionUI();
    render();
  }

  async function loadFromBackend(forceRefresh = false) {
    const q = forceRefresh ? "?refresh=true" : "";
    const ovRes = await fetch("/api/overview" + q);
    state.overview = await ovRes.json();
    const snaps = {};
    await Promise.all(
      state.overview.clusters.map(async (c) => {
        const res = await fetch(`/api/clusters/${encodeURIComponent(c.id)}`);
        if (res.ok) snaps[c.id] = await res.json();
      })
    );
    state.snapshots = snaps;
  }

  function rebuildDemoState() {
    const built = window.QuorumLensMock.buildDemoState({
      storageCostPerGbMonthUsd: state.costRate,
      brokerHotUsageThresholdPct: state.hotDiskPct
    });
    state.overview = built.overview;
    state.snapshots = built.snapshots;
  }

  function updateConnectionUI() {
    if (state.mode === "LIVE") {
      els.connDot.className = "status-dot dot-ok";
      els.connModeLabel.textContent = `http4k API (${state.backendModeLabel})`;
      els.connSubLabel.textContent = "Connected to /api/* backend";
      els.modePill.className = "pill pill-live";
      els.modePill.textContent = `HTTP4K ${state.backendModeLabel}`;
    } else {
      els.connDot.className = "status-dot dot-info";
      els.connModeLabel.textContent = "Standalone Demo Engine";
      els.connSubLabel.textContent = "Zero-install browser preview";
      els.modePill.className = "pill pill-demo";
      els.modePill.textContent = "STANDALONE DEMO";
    }
  }

  // Rendering: Sidebar
  function renderSidebar() {
    const ov = state.overview;
    if (!ov) return;

    const totalAlerts = ov.totalUnderReplicatedPartitions + ov.totalAzViolations + ov.totalHotBrokers;
    els.fleetBadgeCount.textContent = totalAlerts;
    els.clusterCountPill.textContent = ov.clusterCount;
    els.navFleetBtn.classList.toggle("active", state.activeView === "fleet");

    els.clusterNavList.innerHTML = ov.clusters
      .map((c) => {
        const active = state.activeView === c.id ? "active" : "";
        const envCls = c.environment === "PROD" ? "pill-purple" : c.environment === "STAGING" ? "pill-info" : "pill-neutral";
        const badges = [];
        if (c.offlinePartitions > 0) badges.push(`<span class="pill pill-crit">${c.offlinePartitions} OFFLINE</span>`);
        if (c.underReplicatedPartitions > 0) badges.push(`<span class="pill pill-crit">${c.underReplicatedPartitions} URP</span>`);
        if (c.quorumStatus === "DEGRADED" || c.quorumStatus === "NO_QUORUM") badges.push(`<span class="pill pill-warn">QUORUM</span>`);
        if (c.azViolationCount > 0) badges.push(`<span class="pill pill-warn">${c.azViolationCount} AZ</span>`);
        if (c.hotBrokerCount > 0) badges.push(`<span class="pill pill-warn">${c.hotBrokerCount} HOT DISK</span>`);
        if (badges.length === 0) badges.push(`<span class="pill pill-ok">CLEAN</span>`);

        return `
          <button class="cluster-card-nav ${active}" data-cluster-id="${esc(c.id)}" type="button">
            <div class="cluster-nav-top">
              <span class="cluster-nav-name">
                <span class="status-dot ${healthDotClass(c.health)}"></span>
                <span>${esc(c.name)}</span>
              </span>
              <span class="pill ${envCls}">${esc(c.environment)}</span>
            </div>
            <div class="cluster-nav-meta">
              <span>${c.brokerCount} brokers · ${c.topicCount} topics</span>
              <span class="mono">${formatUsd(c.estimatedMonthlySavingsUsd)}/mo</span>
            </div>
            <div class="cluster-mini-pills">${badges.join("")}</div>
          </button>
        `;
      })
      .join("");

    els.clusterNavList.querySelectorAll(".cluster-card-nav").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.activeView = btn.dataset.clusterId;
        state.topicSearch = "";
        state.topicFilter = "all";
        state.recFilter = "all";
        render();
      });
    });
  }

  // Rendering: Main
  function render() {
    renderSidebar();
    if (!state.overview) return;

    if (state.activeView === "fleet") {
      els.clusterTabs.classList.add("hidden");
      renderFleetView();
    } else {
      els.clusterTabs.classList.remove("hidden");
      els.clusterTabs.querySelectorAll(".tab").forEach((t) => {
        t.classList.toggle("active", t.dataset.tab === state.activeTab);
      });
      renderClusterView(state.snapshots[state.activeView]);
    }
  }

  function renderFleetView() {
    const ov = state.overview;
    els.pageTitle.textContent = "Multi-Cluster Fleet Overview";
    els.pageSubtitle.textContent = `Monitoring ${ov.clusterCount} Kafka clusters · ${ov.totalBrokers} brokers · ${ov.totalTopics} topics · ${ov.totalPartitions} partitions`;

    const urpTone = ov.totalOfflinePartitions > 0 || ov.totalUnderReplicatedPartitions > 0 ? "kpi-crit" : "kpi-ok";
    const azTone = ov.totalAzViolations > 0 ? "kpi-warn" : "kpi-ok";
    const diskTone = ov.totalHotBrokers > 0 ? "kpi-warn" : "kpi-ok";

    els.kpiStrip.innerHTML = `
      <div class="kpi-card ${ov.criticalClusters > 0 ? "kpi-crit" : ov.degradedClusters > 0 ? "kpi-warn" : "kpi-ok"}">
        <div class="kpi-label">Fleet Health</div>
        <div class="kpi-value">${ov.healthyClusters}/${ov.clusterCount}</div>
        <div class="kpi-sub">${ov.degradedClusters} degraded · ${ov.criticalClusters} critical</div>
      </div>
      <div class="kpi-card ${urpTone}">
        <div class="kpi-label">URP / Offline</div>
        <div class="kpi-value ${urpTone === "kpi-crit" ? "text-crit" : "text-ok"}">${ov.totalUnderReplicatedPartitions} <span style="font-size:14px">/ ${ov.totalOfflinePartitions}</span></div>
        <div class="kpi-sub">Under-replicated / Offline partitions</div>
      </div>
      <div class="kpi-card ${azTone}">
        <div class="kpi-label">AZ Violations</div>
        <div class="kpi-value ${ov.totalAzViolations > 0 ? "text-warn" : "text-ok"}">${ov.totalAzViolations}</div>
        <div class="kpi-sub">Topics missing full rack diversity</div>
      </div>
      <div class="kpi-card ${diskTone}">
        <div class="kpi-label">Hot Brokers</div>
        <div class="kpi-value ${ov.totalHotBrokers > 0 ? "text-warn" : "text-ok"}">${ov.totalHotBrokers}</div>
        <div class="kpi-sub">Above ${state.hotDiskPct}% or &gt;1.25x disk skew</div>
      </div>
      <div class="kpi-card kpi-accent">
        <div class="kpi-label">Reclaimable Waste</div>
        <div class="kpi-value text-ok">${formatUsd(ov.estimatedMonthlySavingsUsd)}<span style="font-size:13px">/mo</span></div>
        <div class="kpi-sub">${formatBytes(ov.totalReclaimableBytes)} reclaimable · ${formatUsd(ov.estimatedMonthlySavingsUsd * 12)}/yr</div>
      </div>
    `;

    // Gather all recommendations across fleet
    const allRecs = Object.values(state.snapshots)
      .flatMap((s) => s.recommendations.map((r) => ({ ...r, clusterName: s.summary.name })))
      .sort((a, b) => {
        const order = { CRITICAL: 0, HIGH: 1, MEDIUM: 2, LOW: 3 };
        return (order[a.severity] - order[b.severity]) || (b.reclaimableBytes - a.reclaimableBytes);
      });

    els.workspace.innerHTML = `
      <div class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">Cluster Health &amp; Waste Matrix</h2>
            <div class="panel-sub">Click any cluster to inspect KRaft quorum, broker disk skew, AZ spread, and copyable remediation plans.</div>
          </div>
          <span class="pill pill-neutral">Total Managed Storage: ${formatBytes(ov.totalStorageBytes)}</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Cluster</th>
                <th>Health</th>
                <th>Quorum</th>
                <th>URP / Offline</th>
                <th>AZ Issues</th>
                <th>Max Disk</th>
                <th>Unused Topics</th>
                <th>Storage</th>
                <th>Est. Savings</th>
              </tr>
            </thead>
            <tbody>
              ${ov.clusters
                .map(
                  (c) => `
                <tr class="clickable-row" data-open-cluster="${esc(c.id)}">
                  <td>
                    <div style="font-weight:700">${esc(c.name)}</div>
                    <div class="muted mono" style="font-size:11px">${esc(c.region)} · ${c.availabilityZones.join(", ")}</div>
                  </td>
                  <td>${healthPill(c.health)}</td>
                  <td>${healthPill(c.quorumStatus === "HEALTHY" ? "HEALTHY" : c.quorumStatus === "DEGRADED" ? "DEGRADED" : "CRITICAL")}</td>
                  <td class="mono ${c.underReplicatedPartitions > 0 || c.offlinePartitions > 0 ? "text-crit" : "text-ok"}">
                    ${c.underReplicatedPartitions} / ${c.offlinePartitions}
                  </td>
                  <td class="mono ${c.azViolationCount > 0 ? "text-warn" : "text-ok"}">${c.azViolationCount}</td>
                  <td class="mono ${c.maxBrokerDiskPct >= state.hotDiskPct ? "text-crit" : ""}">${c.maxBrokerDiskPct}%</td>
                  <td class="mono">${c.unusedTopicCount}</td>
                  <td class="mono">${formatBytes(c.totalStorageBytes)}</td>
                  <td class="mono text-ok" style="font-weight:700">${formatUsd(c.estimatedMonthlySavingsUsd)}/mo</td>
                </tr>
              `
                )
                .join("")}
            </tbody>
          </table>
        </div>
      </div>

      <div class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">Priority Fleet Findings (${allRecs.length})</h2>
            <div class="panel-sub">Highest-impact reliability risks and storage waste reductions across all clusters.</div>
          </div>
        </div>
        <div class="rec-list">
          ${allRecs.slice(0, 8).map((r) => renderRecCardHtml(r, true)).join("")}
        </div>
      </div>
    `;

    els.workspace.querySelectorAll("[data-open-cluster]").forEach((row) => {
      row.addEventListener("click", () => {
        state.activeView = row.dataset.openCluster;
        state.activeTab = "quorum";
        render();
      });
    });

    bindRecCardButtons(allRecs);
  }

  function renderClusterView(snap) {
    if (!snap) return;
    const s = snap.summary;
    els.pageTitle.textContent = s.name;
    els.pageSubtitle.innerHTML = `<span class="mono">${esc(s.bootstrapServers)}</span> · ${esc(s.region)} · AZs: ${s.availabilityZones.map((z) => `<span class="mono">${esc(z)}</span>`).join(", ")}`;

    const quorumTone = snap.quorum.status === "HEALTHY" ? "kpi-ok" : snap.quorum.status === "DEGRADED" ? "kpi-warn" : "kpi-crit";
    const urpTone = s.underReplicatedPartitions > 0 || s.offlinePartitions > 0 ? "kpi-crit" : "kpi-ok";
    const azTone = s.azViolationCount > 0 ? "kpi-warn" : "kpi-ok";
    const diskTone = s.hotBrokerCount > 0 ? "kpi-warn" : "kpi-ok";

    els.kpiStrip.innerHTML = `
      <div class="kpi-card ${quorumTone}">
        <div class="kpi-label">KRaft Quorum</div>
        <div class="kpi-value ${quorumTone === "kpi-ok" ? "text-ok" : quorumTone === "kpi-warn" ? "text-warn" : "text-crit"}">${esc(snap.quorum.status)}</div>
        <div class="kpi-sub">Leader #${snap.quorum.leaderId ?? "NONE"} · Epoch ${snap.quorum.leaderEpoch} · Max lag ${snap.quorum.maxVoterLag}</div>
      </div>
      <div class="kpi-card ${urpTone}">
        <div class="kpi-label">URP / Offline</div>
        <div class="kpi-value ${urpTone === "kpi-crit" ? "text-crit" : "text-ok"}">${s.underReplicatedPartitions} <span style="font-size:14px">/ ${s.offlinePartitions}</span></div>
        <div class="kpi-sub">Across ${s.partitionCount} total partitions</div>
      </div>
      <div class="kpi-card ${azTone}">
        <div class="kpi-label">AZ Violations</div>
        <div class="kpi-value ${s.azViolationCount > 0 ? "text-warn" : "text-ok"}">${s.azViolationCount}</div>
        <div class="kpi-sub">${s.availabilityZones.length} AZs configured</div>
      </div>
      <div class="kpi-card ${diskTone}">
        <div class="kpi-label">Disk Skew / Peak</div>
        <div class="kpi-value ${s.hotBrokerCount > 0 ? "text-warn" : "text-ok"}">${snap.diskStats.maxUsagePct}% <span style="font-size:13px">(${snap.diskStats.skewRatioMaxToMean}x)</span></div>
        <div class="kpi-sub">${s.hotBrokerCount} hot broker(s) · Avg ${snap.diskStats.avgUsagePct}%</div>
      </div>
      <div class="kpi-card kpi-accent">
        <div class="kpi-label">Reclaimable Waste</div>
        <div class="kpi-value text-ok">${formatUsd(s.estimatedMonthlySavingsUsd)}<span style="font-size:13px">/mo</span></div>
        <div class="kpi-sub">${formatBytes(s.reclaimableBytes)} · ${s.unusedTopicCount} unused/idle topic(s)</div>
      </div>
    `;

    if (state.activeTab === "quorum") renderQuorumTab(snap);
    else if (state.activeTab === "brokers") renderBrokersTab(snap);
    else if (state.activeTab === "topics") renderTopicsTab(snap);
    else if (state.activeTab === "waste") renderWasteTab(snap);
  }

  // Tab 1: Quorum & Health
  function renderQuorumTab(snap) {
    const q = snap.quorum;
    const urgentRecs = snap.recommendations.slice(0, 4);

    els.workspace.innerHTML = `
      <div class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">KRaft Metadata Quorum Topology (${esc(q.mode)})</h2>
            <div class="panel-sub">High Watermark: <span class="mono">${q.highWatermark.toLocaleString()}</span> · Leader Epoch: <span class="mono">${q.leaderEpoch}</span> · Voters: <span class="mono">${q.voters.length}</span> · Observers: <span class="mono">${q.observers.length}</span></div>
          </div>
          ${healthPill(q.status === "HEALTHY" ? "HEALTHY" : q.status === "DEGRADED" ? "DEGRADED" : "CRITICAL")}
        </div>

        ${q.notes && q.notes.length ? `<div class="pill pill-warn" style="margin-bottom:12px;border-radius:8px;padding:7px 11px;white-space:normal">⚠ ${esc(q.notes.join(" "))}</div>` : ""}

        <div class="drawer-section-title" style="margin-top:4px">Controller Quorum Voters</div>
        <div class="quorum-grid">
          ${q.voters
            .map((v) => {
              const isLeader = v.role === "LEADER";
              const cardCls = isLeader ? "is-leader" : !v.healthy ? "is-unhealthy" : "";
              return `
                <div class="quorum-node-card ${cardCls}">
                  <div class="quorum-node-top">
                    <span class="mono" style="font-weight:700">Controller-${v.replicaId}</span>
                    <span class="pill ${isLeader ? "pill-info" : v.healthy ? "pill-ok" : "pill-crit"}">${esc(v.role)}</span>
                  </div>
                  <div class="quorum-kv"><span>AZ / Rack</span><span class="mono">${esc(v.rack || "n/a")}</span></div>
                  <div class="quorum-kv"><span>Log End Offset</span><span class="mono">${v.logEndOffset.toLocaleString()}</span></div>
                  <div class="quorum-kv"><span>Quorum Lag</span><span class="mono ${v.lag > 500 ? "text-crit" : "text-ok"}">${v.lag.toLocaleString()}</span></div>
                  <div class="quorum-kv"><span>Last Caught Up</span><span class="mono">${isLeader ? "Authoritative" : formatAgo(v.lastCaughtUpAgoMs)}</span></div>
                </div>
              `;
            })
            .join("")}
        </div>

        ${
          q.observers.length
            ? `
          <div class="drawer-section-title">Broker Metadata Observers (${q.observers.length})</div>
          <div class="observer-strip">
            ${q.observers
              .map(
                (o) => `
              <div class="observer-chip">
                <span class="status-dot ${o.healthy ? "dot-ok" : "dot-crit"}"></span>
                <span class="mono" style="font-weight:600">Broker-${o.replicaId}</span>
                <span class="muted">${esc(o.rack || "")}</span>
                <span class="mono ${o.lag > 500 ? "text-crit" : "muted"}">lag ${o.lag}</span>
              </div>
            `
              )
              .join("")}
          </div>
        `
            : ""
        }
      </div>

      <div class="grid-2">
        <div class="panel">
          <div class="panel-header">
            <div>
              <h2 class="panel-title">Top Cluster Action Items</h2>
              <div class="panel-sub">Highest priority reliability and waste findings on ${esc(snap.summary.name)}.</div>
            </div>
            <button class="btn btn-secondary btn-sm" id="btn-jump-waste" type="button">View All (${snap.recommendations.length}) →</button>
          </div>
          ${
            urgentRecs.length
              ? `<div class="rec-list">${urgentRecs.map((r) => renderRecCardHtml(r, false)).join("")}</div>`
              : `<div class="muted" style="padding:18px 0">No active risks or waste recommendations detected on this cluster.</div>`
          }
        </div>

        <div class="panel">
          <div class="panel-header">
            <div>
              <h2 class="panel-title">Storage Breakdown by Topic</h2>
              <div class="panel-sub">Total broker disk footprint: <span class="mono">${formatBytes(snap.diskStats.totalUsedBytes)}</span></div>
            </div>
          </div>
          ${renderTopicStorageBars(snap)}
        </div>
      </div>
    `;

    document.getElementById("btn-jump-waste")?.addEventListener("click", () => {
      state.activeTab = "waste";
      render();
    });
    bindRecCardButtons(snap.recommendations);
  }

  function renderTopicStorageBars(snap) {
    const total = Math.max(1, snap.topics.reduce((a, t) => a + t.totalSizeBytes, 0));
    return snap.topics
      .slice(0, 7)
      .map((t) => {
        const pct = Math.min(100, (t.totalSizeBytes / total) * 100);
        const fillCls = t.usageStatus !== "ACTIVE" ? "fill-warn" : t.wasteFlags.length ? "fill-crit" : "fill-ok";
        return `
          <div style="margin-bottom:12px">
            <div style="display:flex;justify-content:space-between;font-size:12.5px;margin-bottom:4px">
              <span class="mono" style="font-weight:600">${esc(t.name)}</span>
              <span class="mono muted">${formatBytes(t.totalSizeBytes)} (${pct.toFixed(0)}%)</span>
            </div>
            <div class="disk-bar-track" style="height:8px">
              <div class="disk-bar-fill ${fillCls}" style="width:${Math.max(2, pct)}%"></div>
            </div>
          </div>
        `;
      })
      .join("");
  }

  // Tab 2: Brokers & Disk Skew
  function renderBrokersTab(snap) {
    const ds = snap.diskStats;
    els.workspace.innerHTML = `
      <div class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">Broker Disk Utilization &amp; Skew Analysis</h2>
            <div class="panel-sub">
              Cluster Average: <span class="mono text-accent">${ds.avgUsagePct}%</span> (cyan marker) ·
              Hot Threshold: <span class="mono text-crit">${state.hotDiskPct}%</span> (red marker) ·
              Click any broker to inspect heaviest topics &amp; generate a disk rebalance plan.
            </div>
          </div>
          <span class="pill ${ds.hotBrokers.length ? "pill-warn" : "pill-ok"}">
            ${ds.hotBrokers.length ? `${ds.hotBrokers.length} Hot Broker(s)` : "Balanced Disk Spread"}
          </span>
        </div>

        <div class="broker-disk-list">
          ${snap.brokers
            .map((b) => {
              const fillCls = b.diskStatus === "HOT" ? "fill-crit" : b.diskStatus === "ELEVATED" ? "fill-warn" : "fill-ok";
              const pillCls = b.diskStatus === "HOT" ? "pill-crit" : b.diskStatus === "ELEVATED" ? "pill-warn" : "pill-ok";
              const topTopic = b.topTopicsByDisk[0];
              return `
                <div class="broker-row ${b.diskStatus === "HOT" ? "broker-hot" : ""}" data-broker-id="${b.id}">
                  <div class="broker-row-top">
                    <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
                      <span class="mono" style="font-weight:700;font-size:14px">Broker-${b.id}</span>
                      <span class="pill pill-neutral">${esc(b.rack)}</span>
                      <span class="pill ${pillCls}">${esc(b.diskStatus)}</span>
                      ${b.isController ? `<span class="pill pill-info">CONTROLLER</span>` : ""}
                      <span class="muted mono" style="font-size:11.5px">${esc(b.host)}:${b.port}</span>
                    </div>
                    <div class="mono" style="font-size:12.5px">
                      <strong>${formatBytes(b.diskUsedBytes)}</strong> / ${formatBytes(b.diskCapacityBytes)}
                      (<span class="${b.diskStatus === "HOT" ? "text-crit" : ""}">${b.diskUsagePct}%</span> · ${b.skewRatioVsMean}x avg)
                    </div>
                  </div>
                  <div class="disk-bar-track">
                    <div class="disk-bar-fill ${fillCls}" style="width:${Math.min(100, b.diskUsagePct)}%"></div>
                    <div class="disk-marker disk-marker-mean" style="left:${Math.min(99, ds.avgUsagePct)}%" title="Cluster mean: ${ds.avgUsagePct}%"></div>
                    <div class="disk-marker disk-marker-hot" style="left:${Math.min(99, state.hotDiskPct)}%" title="Hot threshold: ${state.hotDiskPct}%"></div>
                  </div>
                  <div style="display:flex;justify-content:space-between;margin-top:8px;font-size:12px;color:var(--text-secondary);flex-wrap:wrap;gap:8px">
                    <span>${b.partitionCount} replicas · ${b.leaderCount} leaders · ${b.logDirs.length} log dir(s)</span>
                    <span>Heaviest topic: <strong class="mono" style="color:var(--text-primary)">${topTopic ? `${esc(topTopic.topic)} (${formatBytes(topTopic.sizeBytes)})` : "none"}</strong></span>
                  </div>
                </div>
              `;
            })
            .join("")}
        </div>
      </div>
    `;

    els.workspace.querySelectorAll("[data-broker-id]").forEach((el) => {
      el.addEventListener("click", () => {
        const bId = Number(el.dataset.brokerId);
        const broker = snap.brokers.find((x) => x.id === bId);
        if (broker) openBrokerDrawer(snap, broker);
      });
    });
  }

  // Tab 3: Topics, URP & AZ Audit
  function renderTopicsTab(snap) {
    const filtered = snap.topics.filter((t) => {
      const matchesText = !state.topicSearch || t.name.toLowerCase().includes(state.topicSearch.toLowerCase());
      const matchesFilter =
        state.topicFilter === "all" ||
        (state.topicFilter === "urp" && (t.underReplicatedPartitions > 0 || t.offlinePartitions > 0)) ||
        (state.topicFilter === "az" && !t.isAzBalanced) ||
        (state.topicFilter === "unused" && t.usageStatus !== "ACTIVE") ||
        (state.topicFilter === "waste" && t.wasteFlags.length > 0);
      return matchesText && matchesFilter;
    });

    els.workspace.innerHTML = `
      <div class="panel">
        <div class="toolbar">
          <input id="topic-search-input" class="search-input" type="search" placeholder="Filter topics by name…" value="${esc(state.topicSearch)}" />
          <div class="filter-chips">
            ${[
              ["all", `All (${snap.topics.length})`],
              ["urp", `URP / Offline (${snap.topics.filter((t) => t.underReplicatedPartitions > 0 || t.offlinePartitions > 0).length})`],
              ["az", `AZ Imbalanced (${snap.topics.filter((t) => !t.isAzBalanced).length})`],
              ["unused", `Unused / Idle (${snap.topics.filter((t) => t.usageStatus !== "ACTIVE").length})`],
              ["waste", `Has Waste Flags (${snap.topics.filter((t) => t.wasteFlags.length > 0).length})`]
            ]
              .map(([k, label]) => `<button class="chip ${state.topicFilter === k ? "active" : ""}" data-tfilter="${k}" type="button">${label}</button>`)
              .join("")}
          </div>
        </div>

        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Topic</th>
                <th>Usage</th>
                <th>Parts / RF</th>
                <th>URP / Off</th>
                <th>AZ Spread</th>
                <th>Disk Size</th>
                <th>Retention</th>
                <th>Cost / Mo</th>
                <th>Waste Flags</th>
              </tr>
            </thead>
            <tbody>
              ${
                filtered.length
                  ? filtered
                      .map((t) => {
                        const usageCls = t.usageStatus === "ACTIVE" ? "pill-ok" : t.usageStatus === "EMPTY" ? "pill-neutral" : "pill-warn";
                        const azBadges = [
                          ...t.azSpread.map((z) => `<span class="pill pill-ok" style="font-size:10px">${esc(z.split("-").pop())}</span>`),
                          ...t.missingAzs.map((z) => `<span class="pill pill-az-missing" style="font-size:10px" title="Missing AZ ${esc(z)}">✕ ${esc(z.split("-").pop())}</span>`)
                        ].join(" ");
                        return `
                          <tr class="clickable-row" data-topic-name="${esc(t.name)}">
                            <td>
                              <div class="mono" style="font-weight:700">${esc(t.name)}</div>
                              <div class="muted" style="font-size:11px">${t.activeConsumerGroups} active / ${t.totalConsumerGroups} total groups · ${esc(t.compressionType)}</div>
                            </td>
                            <td><span class="pill ${usageCls}">${esc(t.usageStatus)}</span></td>
                            <td class="mono">${t.partitionCount} / RF ${t.replicationFactor}</td>
                            <td class="mono ${t.underReplicatedPartitions > 0 || t.offlinePartitions > 0 ? "text-crit" : "text-ok"}">
                              ${t.underReplicatedPartitions} / ${t.offlinePartitions}
                            </td>
                            <td>${azBadges || `<span class="muted">n/a</span>`}</td>
                            <td class="mono">${formatBytes(t.totalSizeBytes)}</td>
                            <td class="mono">${formatRetention(t.retentionMs)}</td>
                            <td class="mono">${formatUsd(t.estimatedMonthlyCostUsd)}</td>
                            <td>
                              <div style="display:flex;gap:4px;flex-wrap:wrap">
                                ${t.wasteFlags.length ? t.wasteFlags.map((f) => `<span class="pill pill-warn" style="font-size:10px">${esc(f)}</span>`).join("") : `<span class="muted">—</span>`}
                              </div>
                            </td>
                          </tr>
                        `;
                      })
                      .join("")
                  : `<tr><td colspan="9" class="muted" style="text-align:center;padding:24px">No topics match the current filter.</td></tr>`
              }
            </tbody>
          </table>
        </div>
      </div>
    `;

    const searchInput = document.getElementById("topic-search-input");
    searchInput.addEventListener("input", (e) => {
      state.topicSearch = e.target.value;
      renderTopicsTab(snap);
      const next = document.getElementById("topic-search-input");
      if (next) {
        next.focus();
        next.setSelectionRange(next.value.length, next.value.length);
      }
    });

    els.workspace.querySelectorAll("[data-tfilter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.topicFilter = btn.dataset.tfilter;
        renderTopicsTab(snap);
      });
    });

    els.workspace.querySelectorAll("[data-topic-name]").forEach((row) => {
      row.addEventListener("click", () => {
        const topic = snap.topics.find((x) => x.name === row.dataset.topicName);
        if (topic) openTopicDrawer(snap, topic);
      });
    });
  }

  // Tab 4: Waste & Optimization Advisor
  function renderWasteTab(snap) {
    const s = snap.summary;
    const filtered = snap.recommendations.filter((r) => state.recFilter === "all" || r.category === state.recFilter);

    const categories = [
      ["all", `All (${snap.recommendations.length})`],
      ["UNUSED_TOPIC", "Unused Topics"],
      ["AZ_IMBALANCE", "AZ Spread"],
      ["DISK_SKEW", "Disk Skew"],
      ["RETENTION_WASTE", "Retention / Compression"],
      ["URP_ALERT", "URP / Offline"],
      ["QUORUM_RISK", "Quorum"],
      ["OVER_PROVISIONED", "Over-Partitioned"]
    ];

    els.workspace.innerHTML = `
      <div class="savings-banner">
        <div>
          <div style="font-size:11.5px;font-weight:700;text-transform:uppercase;letter-spacing:0.06em;color:#34d399">Waste Reduction Opportunity</div>
          <div style="font-size:15px;font-weight:700;margin-top:2px">Actionable, read-only plans to cut storage spend &amp; harden HA on ${esc(s.name)}</div>
        </div>
        <div class="savings-metrics">
          <div>
            <div class="muted" style="font-size:11px">Reclaimable Disk</div>
            <div class="savings-metric-val">${formatBytes(s.reclaimableBytes)}</div>
          </div>
          <div>
            <div class="muted" style="font-size:11px">Est. Monthly Savings</div>
            <div class="savings-metric-val">${formatUsd(s.estimatedMonthlySavingsUsd)}</div>
          </div>
          <div>
            <div class="muted" style="font-size:11px">Annualized Savings</div>
            <div class="savings-metric-val">${formatUsd(s.estimatedMonthlySavingsUsd * 12)}</div>
          </div>
        </div>
      </div>

      <div class="panel">
        <div class="toolbar">
          <div class="filter-chips">
            ${categories
              .map(([k, label]) => `<button class="chip ${state.recFilter === k ? "active" : ""}" data-rfilter="${k}" type="button">${label}</button>`)
              .join("")}
          </div>
        </div>

        <div class="rec-list">
          ${
            filtered.length
              ? filtered.map((r) => renderRecCardHtml(r, false)).join("")
              : `<div class="muted" style="text-align:center;padding:24px">No recommendations in this category.</div>`
          }
        </div>
      </div>
    `;

    els.workspace.querySelectorAll("[data-rfilter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.recFilter = btn.dataset.rfilter;
        renderWasteTab(snap);
      });
    });
    bindRecCardButtons(filtered);
  }

  function renderRecCardHtml(r, showCluster) {
    const evidenceHtml = Object.entries(r.evidence || {})
      .map(([k, v]) => `<span class="evidence-tag">${esc(k)}: ${esc(v)}</span>`)
      .join("");

    return `
      <div class="rec-card sev-${esc(r.severity)}">
        <div class="rec-body">
          <div class="rec-header">
            ${severityPill(r.severity)}
            <span class="pill pill-neutral">${esc(categoryLabel(r.category))}</span>
            ${showCluster ? `<span class="pill pill-info">${esc(r.clusterName || r.clusterId)}</span>` : ""}
            <span class="rec-title">${esc(r.title)}</span>
          </div>
          <div class="rec-summary">${esc(r.summary)}</div>
          <div class="evidence-row">${evidenceHtml}</div>
        </div>
        <div class="rec-actions">
          ${
            r.reclaimableBytes > 0
              ? `<div class="savings-callout">
                   <div class="savings-amount">Save ${formatUsd(r.estimatedMonthlySavingsUsd)}/mo</div>
                   <div class="savings-bytes">${formatBytes(r.reclaimableBytes)} reclaimable</div>
                 </div>`
              : ""
          }
          <button class="btn btn-secondary btn-sm" data-open-rec="${esc(r.id)}" type="button">
            ${r.remediation.reassignmentJson ? "View Reassignment JSON & CLI →" : "View Remediation CLI →"}
          </button>
        </div>
      </div>
    `;
  }

  function bindRecCardButtons(recList) {
    els.workspace.querySelectorAll("[data-open-rec]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const rec = recList.find((x) => x.id === btn.dataset.openRec);
        if (rec) openRemediationDrawer(rec);
      });
    });
  }

  // Drawers
  function openDrawer(kicker, title, html) {
    els.drawerKicker.textContent = kicker;
    els.drawerTitle.textContent = title;
    els.drawerBody.innerHTML = html;
    els.drawerBackdrop.classList.remove("hidden");
    els.drawer.classList.remove("hidden");
    els.drawer.setAttribute("aria-hidden", "false");
  }

  function closeDrawer() {
    els.drawerBackdrop.classList.add("hidden");
    els.drawer.classList.add("hidden");
    els.drawer.setAttribute("aria-hidden", "true");
  }

  function openRemediationDrawer(rec) {
    const rem = rec.remediation;
    const dryRunText = (rem.dryRunCommands || []).join("\n");
    const execText = (rem.executionCommands || []).join("\n");

    openDrawer(
      `${categoryLabel(rec.category)} · ${rec.severity}`,
      rec.affectedResource,
      `
        <div style="margin-bottom:12px;font-weight:700;font-size:15px">${esc(rec.title)}</div>
        <p class="muted" style="margin-top:0">${esc(rec.summary)}</p>

        <div class="kv-grid">
          ${Object.entries(rec.evidence || {})
            .map(([k, v]) => `<div class="kv-box"><div class="kv-box-label">${esc(k)}</div><div class="kv-box-val">${esc(v)}</div></div>`)
            .join("")}
          ${
            rec.reclaimableBytes > 0
              ? `<div class="kv-box"><div class="kv-box-label">Est. Savings</div><div class="kv-box-val text-ok">${formatUsd(rec.estimatedMonthlySavingsUsd)}/mo</div></div>`
              : ""
          }
        </div>

        <div class="drawer-section-title">Recommended Strategy</div>
        <div class="panel" style="padding:11px 13px;margin-bottom:14px">${esc(rem.summary)}</div>

        <div class="drawer-section-title">1. Dry-Run / Verification Commands</div>
        <div class="code-block-wrap">
          <div class="code-block-header">
            <span>Read-only inspection / verify</span>
            <button class="btn btn-secondary btn-sm" id="copy-dryrun" type="button">Copy</button>
          </div>
          <pre class="code-block">${esc(dryRunText)}</pre>
        </div>

        <div class="drawer-section-title">2. Execution Commands (Run via Kafka CLI)</div>
        <div class="code-block-wrap">
          <div class="code-block-header">
            <span>Throttled / staged commands</span>
            <button class="btn btn-secondary btn-sm" id="copy-exec" type="button">Copy</button>
          </div>
          <pre class="code-block">${esc(execText)}</pre>
        </div>

        ${
          rem.reassignmentJson
            ? `
          <div class="drawer-section-title">3. Generated Reassignment Plan (${esc(rem.reassignmentFileName)})</div>
          <div class="code-block-wrap">
            <div class="code-block-header">
              <span class="mono">${esc(rem.reassignmentFileName)}</span>
              <div style="display:flex;gap:6px">
                <button class="btn btn-secondary btn-sm" id="copy-plan-json" type="button">Copy JSON</button>
                <button class="btn btn-primary btn-sm" id="download-plan-json" type="button">Download .json</button>
              </div>
            </div>
            <pre class="code-block">${esc(rem.reassignmentJson)}</pre>
          </div>
        `
            : ""
        }
      `
    );

    document.getElementById("copy-dryrun")?.addEventListener("click", () => copyText(dryRunText, "Copied dry-run commands"));
    document.getElementById("copy-exec")?.addEventListener("click", () => copyText(execText, "Copied execution commands"));
    document.getElementById("copy-plan-json")?.addEventListener("click", () => copyText(rem.reassignmentJson, "Copied reassignment JSON"));
    document.getElementById("download-plan-json")?.addEventListener("click", () => downloadFile(rem.reassignmentFileName, rem.reassignmentJson));
  }

  function openTopicDrawer(snap, topic) {
    const azPlanJson = !topic.isAzBalanced ? window.QuorumLensMock.planAzSpread(topic, snap.brokers) : null;
    const bs = snap.summary.bootstrapServers.split(",")[0];
    const fileName = `reassign-az-${topic.name}.json`;

    openDrawer(
      `TOPIC AUDIT · ${snap.summary.name}`,
      topic.name,
      `
        <div class="kv-grid">
          <div class="kv-box"><div class="kv-box-label">Usage Status</div><div class="kv-box-val">${esc(topic.usageStatus)}</div></div>
          <div class="kv-box"><div class="kv-box-label">Partitions / RF</div><div class="kv-box-val">${topic.partitionCount} / RF ${topic.replicationFactor}</div></div>
          <div class="kv-box"><div class="kv-box-label">Disk Footprint</div><div class="kv-box-val">${formatBytes(topic.totalSizeBytes)}</div></div>
          <div class="kv-box"><div class="kv-box-label">Est. Cost / Mo</div><div class="kv-box-val">${formatUsd(topic.estimatedMonthlyCostUsd)}</div></div>
          <div class="kv-box"><div class="kv-box-label">Retention</div><div class="kv-box-val">${formatRetention(topic.retentionMs)} (${esc(topic.cleanupPolicy)})</div></div>
          <div class="kv-box"><div class="kv-box-label">Compression</div><div class="kv-box-val">${esc(topic.compressionType)}</div></div>
        </div>

        <div class="drawer-section-title">Consumer Groups (${topic.consumerGroups.length})</div>
        ${
          topic.consumerGroups.length
            ? `<div class="table-wrap" style="margin-bottom:14px">
                 <table>
                   <thead><tr><th>Group ID</th><th>State</th><th>Members</th><th>Total Lag</th></tr></thead>
                   <tbody>
                     ${topic.consumerGroups
                       .map(
                         (g) => `<tr>
                           <td class="mono">${esc(g.groupId)}</td>
                           <td><span class="pill ${g.state === "STABLE" ? "pill-ok" : "pill-warn"}">${esc(g.state)}</span></td>
                           <td class="mono">${g.memberCount}</td>
                           <td class="mono">${g.totalLag.toLocaleString()}</td>
                         </tr>`
                       )
                       .join("")}
                   </tbody>
                 </table>
               </div>`
            : `<div class="pill pill-warn" style="margin-bottom:14px">No consumer groups registered for this topic</div>`
        }

        <div class="drawer-section-title">Partition Replica &amp; AZ Placement (${topic.partitions.length})</div>
        <div class="table-wrap" style="margin-bottom:16px">
          <table>
            <thead>
              <tr><th>Part</th><th>Leader</th><th>Replicas</th><th>ISR</th><th>AZ Spread</th><th>Status</th><th>Size</th></tr>
            </thead>
            <tbody>
              ${topic.partitions
                .map((p) => {
                  const status = p.isOffline
                    ? `<span class="pill pill-crit">OFFLINE</span>`
                    : p.isUnderReplicated
                    ? `<span class="pill pill-crit">URP</span>`
                    : !p.isAzBalanced
                    ? `<span class="pill pill-warn">AZ SKEW</span>`
                    : `<span class="pill pill-ok">OK</span>`;
                  return `<tr>
                    <td class="mono">${p.partition}</td>
                    <td class="mono">${p.leaderId ?? "NONE"}</td>
                    <td class="mono">[${p.replicas.join(", ")}]</td>
                    <td class="mono ${p.isUnderReplicated ? "text-crit" : ""}">[${p.isr.join(", ")}]</td>
                    <td class="mono" style="font-size:11px">${p.distinctRacks.map((r) => r.split("-").pop()).join(", ")}</td>
                    <td>${status}</td>
                    <td class="mono">${formatBytes(p.sizeBytes)}</td>
                  </tr>`;
                })
                .join("")}
            </tbody>
          </table>
        </div>

        ${
          azPlanJson
            ? `
          <div class="drawer-section-title">Generated AZ-Diverse Reassignment Plan</div>
          <div class="code-block-wrap">
            <div class="code-block-header">
              <span class="mono">${esc(fileName)}</span>
              <div style="display:flex;gap:6px">
                <button class="btn btn-secondary btn-sm" id="copy-topic-az" type="button">Copy JSON</button>
                <button class="btn btn-primary btn-sm" id="dl-topic-az" type="button">Download .json</button>
              </div>
            </div>
            <pre class="code-block">${esc(azPlanJson)}</pre>
          </div>
          <div class="code-block-wrap">
            <div class="code-block-header"><span>Throttled CLI Command</span></div>
            <pre class="code-block">kafka-reassign-partitions.sh --bootstrap-server ${esc(bs)} --reassignment-json-file ${esc(fileName)} --throttle 50000000 --execute</pre>
          </div>
        `
            : ""
        }
      `
    );

    document.getElementById("copy-topic-az")?.addEventListener("click", () => copyText(azPlanJson, "Copied AZ reassignment JSON"));
    document.getElementById("dl-topic-az")?.addEventListener("click", () => downloadFile(fileName, azPlanJson));
  }

  function openBrokerDrawer(snap, broker) {
    const plan = window.QuorumLensMock.planDiskRebalance(broker, snap.brokers, snap.topics);
    const fileName = `rebalance-disk-broker-${broker.id}.json`;
    const bs = snap.summary.bootstrapServers.split(",")[0];
    const projectedPct = ((plan.projectedBytesByBroker[broker.id] / Math.max(1, broker.diskCapacityBytes)) * 100).toFixed(1);

    openDrawer(
      `BROKER DISK INSPECTOR · ${snap.summary.name}`,
      `Broker-${broker.id} (${broker.rack})`,
      `
        <div class="kv-grid">
          <div class="kv-box"><div class="kv-box-label">Disk Used</div><div class="kv-box-val">${formatBytes(broker.diskUsedBytes)} (${broker.diskUsagePct}%)</div></div>
          <div class="kv-box"><div class="kv-box-label">Skew vs Mean</div><div class="kv-box-val">${broker.skewRatioVsMean}x</div></div>
          <div class="kv-box"><div class="kv-box-label">Replicas / Leaders</div><div class="kv-box-val">${broker.partitionCount} / ${broker.leaderCount}</div></div>
          <div class="kv-box"><div class="kv-box-label">Projected After Rebalance</div><div class="kv-box-val text-ok">${projectedPct}% (-${formatBytes(plan.bytesMoved)})</div></div>
        </div>

        <div class="drawer-section-title">Log Directories</div>
        <div class="table-wrap" style="margin-bottom:14px">
          <table>
            <thead><tr><th>Path</th><th>Used</th><th>Capacity</th><th>Replicas</th></tr></thead>
            <tbody>
              ${broker.logDirs
                .map(
                  (d) => `<tr>
                    <td class="mono">${esc(d.path)}</td>
                    <td class="mono">${formatBytes(d.usedBytes)}</td>
                    <td class="mono">${d.capacityBytes ? formatBytes(d.capacityBytes) : "n/a"}</td>
                    <td class="mono">${d.partitionCount}</td>
                  </tr>`
                )
                .join("")}
            </tbody>
          </table>
        </div>

        <div class="drawer-section-title">Heaviest Topics on Broker-${broker.id}</div>
        <div class="table-wrap" style="margin-bottom:16px">
          <table>
            <thead><tr><th>Topic</th><th>Partitions Hosted</th><th>Size on Broker</th></tr></thead>
            <tbody>
              ${broker.topTopicsByDisk
                .map(
                  (t) => `<tr>
                    <td class="mono" style="font-weight:600">${esc(t.topic)}</td>
                    <td class="mono">[${t.partitions.join(", ")}]</td>
                    <td class="mono">${formatBytes(t.sizeBytes)}</td>
                  </tr>`
                )
                .join("")}
            </tbody>
          </table>
        </div>

        <div class="drawer-section-title">AZ-Safe Disk Rebalance Plan (${esc(fileName)})</div>
        <div class="code-block-wrap">
          <div class="code-block-header">
            <span class="mono">Offloads ${formatBytes(plan.bytesMoved)} to cooler brokers</span>
            <div style="display:flex;gap:6px">
              <button class="btn btn-secondary btn-sm" id="copy-broker-plan" type="button">Copy JSON</button>
              <button class="btn btn-primary btn-sm" id="dl-broker-plan" type="button">Download .json</button>
            </div>
          </div>
          <pre class="code-block">${esc(plan.json)}</pre>
        </div>
        <div class="code-block-wrap">
          <div class="code-block-header"><span>Throttled CLI Execution</span></div>
          <pre class="code-block">kafka-reassign-partitions.sh --bootstrap-server ${esc(bs)} --reassignment-json-file ${esc(fileName)} --throttle 50000000 --execute</pre>
        </div>
      `
    );

    document.getElementById("copy-broker-plan")?.addEventListener("click", () => copyText(plan.json, "Copied disk rebalance JSON"));
    document.getElementById("dl-broker-plan")?.addEventListener("click", () => downloadFile(fileName, plan.json));
  }

  // Event Bindings
  els.navFleetBtn.addEventListener("click", () => {
    state.activeView = "fleet";
    render();
  });

  els.clusterTabs.querySelectorAll(".tab").forEach((tab) => {
    tab.addEventListener("click", () => {
      state.activeTab = tab.dataset.tab;
      render();
    });
  });

  els.inputCostRate.addEventListener("input", () => {
    const val = parseFloat(els.inputCostRate.value);
    if (!isNaN(val) && val > 0) {
      state.costRate = val;
      if (state.mode === "DEMO") {
        rebuildDemoState();
        render();
      }
    }
  });

  els.inputHotPct.addEventListener("input", () => {
    state.hotDiskPct = Number(els.inputHotPct.value);
    els.labelHotPct.textContent = state.hotDiskPct;
    if (state.mode === "DEMO") {
      rebuildDemoState();
      render();
    }
  });

  els.btnRefresh.addEventListener("click", async () => {
    await initData(true);
    showToast("Telemetry refreshed");
  });

  els.btnExportReport.addEventListener("click", () => {
    const payload = state.activeView === "fleet" ? state.overview : state.snapshots[state.activeView];
    const name = state.activeView === "fleet" ? "quorumlens-fleet-report.json" : `quorumlens-${state.activeView}.json`;
    downloadFile(name, JSON.stringify(payload, null, 2));
  });

  els.drawerClose.addEventListener("click", closeDrawer);
  els.drawerBackdrop.addEventListener("click", closeDrawer);
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") closeDrawer();
  });

  // Boot
  initData();
})();
