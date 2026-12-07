(function () {
  const state = {
    mode: "DEMO", // "LIVE" when http4k backend responds on /api/health, else "DEMO"
    backendModeLabel: "DEMO",
    activeView: "fleet", // "fleet" or clusterId
    activeTab: "quorum", // "quorum" | "brokers" | "topics" | "waste"
    costRate: 0.05,
    hotDiskPct: 75,
    clusterFilter: "",
    clusterFilterTimer: null,
    fleetTopicQuery: "",
    fleetTopicTimer: null,
    fleetTopicHits: [],
    historyHours: 168, // 24 | 168 (7d) | 720 (30d) | 0 (All)
    topicSearch: "",
    topicSearchTimer: null,
    topicFilter: "all", // all | urp | az | unused | stale30d | stale6m | stale1y | waste
    topicPage: 1,
    topicPageSize: 100,
    recFilter: "all",
    recPage: 1,
    recPageSize: 50,
    overview: null,
    snapshots: {},
    inFlightFetches: new Set(),
    pollTimer: null,
    cancelDemoLoader: null,
    syncedLiveCostRate: false
  };

  const els = {
    navFleetBtn: document.getElementById("nav-fleet-btn"),
    fleetBadgeCount: document.getElementById("fleet-badge-count"),
    clusterCountPill: document.getElementById("cluster-count-pill"),
    clusterFilterInput: document.getElementById("cluster-filter-input"),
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
    loadingBanner: document.getElementById("loading-banner"),
    loadingBannerTitle: document.getElementById("loading-banner-title"),
    loadingBannerSub: document.getElementById("loading-banner-sub"),
    loadingBannerPct: document.getElementById("loading-banner-pct"),
    loadingProgressBar: document.getElementById("loading-progress-bar"),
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

  function formatLastWritten(isoStr, daysAgo) {
    if (!isoStr) return { date: "Never", age: "no records" };
    const date = String(isoStr).slice(0, 10);
    if (daysAgo == null) return { date, age: "" };
    if (daysAgo === 0) return { date, age: "today" };
    if (daysAgo < 30) return { date, age: `${daysAgo}d ago` };
    if (daysAgo < 365) return { date, age: `${daysAgo}d (${Math.floor(daysAgo / 30)}mo) ago` };
    return { date, age: `${daysAgo}d (${(daysAgo / 365).toFixed(1)}y) ago` };
  }

  function renderTopicTagPill(flag) {
    if (flag === "STALE_1Y") return `<span class="pill pill-crit" style="font-size:10px" title="No writes in 1+ year">NO WRITES 1Y+</span>`;
    if (flag === "STALE_6M") return `<span class="pill pill-warn" style="font-size:10px" title="No writes in 6+ months">NO WRITES 6M+</span>`;
    if (flag === "STALE_30D") return `<span class="pill pill-purple" style="font-size:10px" title="No writes in 30+ days">NO WRITES 30D+</span>`;
    return `<span class="pill pill-warn" style="font-size:10px">${esc(flag)}</span>`;
  }

  function isClusterLoading(summary) {
    return !summary || summary.loadState === "LOADING" || summary.health === "LOADING";
  }

  function matchesClusterFilter(cluster) {
    const q = state.clusterFilter.trim().toLowerCase();
    if (!q) return true;
    return (
      cluster.name.toLowerCase().includes(q) ||
      cluster.id.toLowerCase().includes(q) ||
      (cluster.region || "").toLowerCase().includes(q) ||
      (cluster.environment || "").toLowerCase().includes(q) ||
      (cluster.metadataMode || "").toLowerCase().includes(q)
    );
  }

  function quorumPill(quorumStatus, metadataMode) {
    const isZk = (metadataMode || "").toUpperCase() === "ZOOKEEPER";
    if (quorumStatus === "ZOOKEEPER_LEGACY") {
      return `<span class="pill pill-info">ZK 3.9</span>`;
    }
    if (quorumStatus === "HEALTHY") {
      return `<span class="pill pill-ok">${isZk ? "ZK HEALTHY" : "KRAFT OK"}</span>`;
    }
    if (quorumStatus === "DEGRADED") {
      return `<span class="pill pill-warn">${isZk ? "ZK DEGRADED" : "DEGRADED"}</span>`;
    }
    if (quorumStatus === "NO_QUORUM") {
      return `<span class="pill pill-crit">${isZk ? "ZK NO QUORUM" : "NO QUORUM"}</span>`;
    }
    return `<span class="pill pill-neutral">${esc(quorumStatus || "UNKNOWN")}</span>`;
  }

  function healthDotClass(summary) {
    if (isClusterLoading(summary)) return "dot-loading";
    if (summary.health === "HEALTHY") return "dot-ok";
    if (summary.health === "DEGRADED") return "dot-warn";
    return "dot-crit";
  }

  function healthPill(health) {
    if (health === "LOADING") {
      return `<span class="pill pill-info"><span class="spinner spinner-sm"></span> LOADING</span>`;
    }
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

  function stopPolling() {
    if (state.pollTimer) {
      clearTimeout(state.pollTimer);
      state.pollTimer = null;
    }
  }

  // Data Loading (auto-detects http4k backend vs standalone Demo mode; always non-blocking)
  async function initData(forceRefresh = false) {
    stopPolling();
    if (state.cancelDemoLoader) {
      state.cancelDemoLoader();
      state.cancelDemoLoader = null;
    }

    if (window.location.protocol !== "file:") {
      try {
        const healthRes = await fetch("/api/health", { cache: "no-store" });
        if (healthRes.ok) {
          const h = await healthRes.json();
          state.mode = "LIVE";
          state.backendModeLabel = h.mode || "LIVE";
          updateConnectionUI();
          await fetchOverviewFromBackend(forceRefresh);
          return;
        }
      } catch {
        // Fallback smoothly to standalone demo mode
      }
    }

    state.mode = "DEMO";
    updateConnectionUI();
    startDemoProgressiveLoad();
  }

  function startDemoProgressiveLoad() {
    if (state.cancelDemoLoader) state.cancelDemoLoader();
    state.cancelDemoLoader = window.QuorumLensMock.startProgressiveDemoLoad(
      {
        storageCostPerGbMonthUsd: state.costRate,
        brokerHotUsageThresholdPct: state.hotDiskPct,
        maxConcurrentInspections: 5
      },
      ({ overview, snapshots }) => {
        state.overview = overview;
        state.snapshots = snapshots;
        render();
      }
    );
  }

  function rebuildDemoImmediate() {
    if (state.cancelDemoLoader) {
      state.cancelDemoLoader();
      state.cancelDemoLoader = null;
    }
    const built = window.QuorumLensMock.buildDemoState({
      storageCostPerGbMonthUsd: state.costRate,
      brokerHotUsageThresholdPct: state.hotDiskPct,
      maxConcurrentInspections: 5
    });
    state.overview = built.overview;
    state.snapshots = built.snapshots;
    render();
  }

  async function fetchOverviewFromBackend(forceRefresh = false) {
    const endpoint = forceRefresh ? "/api/refresh" : "/api/overview";
    const opts = forceRefresh ? { method: "POST" } : { cache: "no-store" };
    const ovRes = await fetch(endpoint, opts);
    if (!ovRes.ok) return;
    const ov = await ovRes.json();
    state.overview = ov;

    if (!state.syncedLiveCostRate && typeof ov.storageCostPerGbMonthUsd === "number") {
      state.costRate = ov.storageCostPerGbMonthUsd;
      els.inputCostRate.value = ov.storageCostPerGbMonthUsd.toFixed(2);
      state.syncedLiveCostRate = true;
    }

    // If a cluster just transitioned to READY (or refreshed) and is currently open, fetch its detail snapshot
    if (state.activeView !== "fleet") {
      const activeSummary = ov.clusters.find((c) => c.id === state.activeView);
      const cached = state.snapshots[state.activeView];
      const needsDetail =
        activeSummary &&
        !isClusterLoading(activeSummary) &&
        (!cached || isClusterLoading(cached.summary) || cached.summary.fetchedAt !== activeSummary.fetchedAt);
      if (needsDetail) {
        fetchClusterDetailFromBackend(state.activeView);
      }
    } else {
      // Lazily fetch top ready clusters with findings (capped at 5) for Fleet Priority Findings without hammering 100s of clusters
      const candidates = ov.clusters
        .filter((c) => !isClusterLoading(c) && c.recommendationCount > 0)
        .filter((c) => {
          const cached = state.snapshots[c.id];
          return !cached || isClusterLoading(cached.summary) || cached.summary.fetchedAt !== c.fetchedAt;
        })
        .slice(0, 5);
      candidates.forEach((c) => fetchClusterDetailFromBackend(c.id));
    }

    render();

    const anyRefreshing = ov.clusters.some((c) => c.refreshing);
    if (ov.loadingClusters > 0 || anyRefreshing) {
      stopPolling();
      state.pollTimer = setTimeout(() => fetchOverviewFromBackend(false), 900);
    } else {
      stopPolling();
    }
  }

  async function fetchClusterDetailFromBackend(clusterId, forceRefresh = false) {
    const key = clusterId + (forceRefresh ? ":refresh" : "");
    if (state.inFlightFetches.has(key)) return;
    state.inFlightFetches.add(key);
    try {
      const url = forceRefresh
        ? `/api/clusters/${encodeURIComponent(clusterId)}/refresh`
        : `/api/clusters/${encodeURIComponent(clusterId)}/detail?hours=${state.historyHours}`;
      const res = await fetch(url, forceRefresh ? { method: "POST" } : { cache: "no-store" });
      if (res.ok) {
        state.snapshots[clusterId] = await res.json();
        render();
      }
    } finally {
      state.inFlightFetches.delete(key);
    }
  }

  async function fetchClusterHistoryFromBackend(clusterId, hours) {
    try {
      const res = await fetch(`/api/clusters/${encodeURIComponent(clusterId)}/history?hours=${hours}`, { cache: "no-store" });
      if (res.ok && state.snapshots[clusterId]) {
        const hist = await res.json();
        state.snapshots[clusterId].history = hist.points || [];
        state.snapshots[clusterId].brokerHistory = hist.brokerHistory || {};
        render();
      }
    } catch {
      // ignore transient network errors
    }
  }

  async function runGlobalTopicSearch(query) {
    const q = query.trim();
    if (!q) {
      state.fleetTopicHits = [];
      return [];
    }
    if (state.mode === "LIVE") {
      try {
        const res = await fetch(`/api/topics/search?q=${encodeURIComponent(q)}&limit=30`, { cache: "no-store" });
        if (res.ok) {
          state.fleetTopicHits = await res.json();
          return state.fleetTopicHits;
        }
      } catch {
        return [];
      }
    }
    const lower = q.toLowerCase();
    const hits = [];
    Object.values(state.snapshots).forEach((s) => {
      if (!s || isClusterLoading(s.summary) || !Array.isArray(s.topics)) return;
      s.topics.forEach((t) => {
        if (t.name.toLowerCase().includes(lower)) {
          hits.push({
            clusterId: s.summary.id,
            clusterName: s.summary.name,
            environment: s.summary.environment,
            region: s.summary.region,
            topicName: t.name,
            partitionCount: t.partitionCount,
            replicationFactor: t.replicationFactor,
            usageStatus: t.usageStatus,
            totalSizeBytes: t.totalSizeBytes,
            lastWrittenAt: t.lastWrittenAt,
            daysSinceLastWrite: t.daysSinceLastWrite,
            writeStalenessTag: t.writeStalenessTag,
            underReplicatedPartitions: t.underReplicatedPartitions,
            isAzBalanced: t.isAzBalanced
          });
        }
      });
    });
    hits.sort((a, b) => b.totalSizeBytes - a.totalSizeBytes);
    state.fleetTopicHits = hits.slice(0, 30);
    return state.fleetTopicHits;
  }

  function updateConnectionUI() {
    if (state.mode === "LIVE") {
      els.connDot.className = "status-dot dot-ok";
      els.connModeLabel.textContent = `http4k + SQLite (${state.backendModeLabel})`;
      els.connSubLabel.textContent = "WAL DB · server-side paging";
      els.modePill.className = "pill pill-live";
      els.modePill.textContent = `HTTP4K ${state.backendModeLabel}`;
    } else {
      els.connDot.className = "status-dot dot-info";
      els.connModeLabel.textContent = "Standalone Demo Engine";
      els.connSubLabel.textContent = "5-worker simulated loader";
      els.modePill.className = "pill pill-demo";
      els.modePill.textContent = "STANDALONE DEMO";
    }
  }

  function renderLoadingBanner() {
    const ov = state.overview;
    if (!ov || ov.loadingClusters <= 0) {
      els.loadingBanner.classList.add("hidden");
      return;
    }
    const pct = ov.clusterCount > 0 ? Math.round((ov.readyClusters / ov.clusterCount) * 100) : 0;
    const conc = ov.maxConcurrentInspections || 5;
    els.loadingBanner.classList.remove("hidden");
    els.loadingBannerTitle.textContent = `Inspecting Kafka clusters in parallel (${conc} at a time)…`;
    els.loadingBannerSub.textContent = `${ov.loadingClusters} remaining — clusters marked ready can be inspected right away.`;
    els.loadingBannerPct.textContent = `${ov.readyClusters} / ${ov.clusterCount} ready`;
    els.loadingProgressBar.style.width = `${Math.max(6, pct)}%`;
  }

  // Rendering: Sidebar
  function renderSidebar() {
    const ov = state.overview;
    if (!ov) return;

    const totalAlerts = ov.totalUnderReplicatedPartitions + ov.totalAzViolations + ov.totalHotBrokers;
    els.fleetBadgeCount.textContent = totalAlerts;
    els.navFleetBtn.classList.toggle("active", state.activeView === "fleet");

    const filteredClusters = ov.clusters.filter(matchesClusterFilter);
    const hasFilter = state.clusterFilter.trim().length > 0;
    if (hasFilter) {
      els.clusterCountPill.textContent = `${filteredClusters.length}/${ov.clusterCount}`;
    } else if (ov.loadingClusters > 0) {
      els.clusterCountPill.textContent = `${ov.readyClusters}/${ov.clusterCount} ready`;
    } else {
      els.clusterCountPill.textContent = `${ov.clusterCount} ready`;
    }

    if (filteredClusters.length === 0) {
      els.clusterNavList.innerHTML = `<div class="muted" style="font-size:12px;padding:12px 8px;text-align:center">No clusters match "${esc(state.clusterFilter)}"</div>`;
      return;
    }

    els.clusterNavList.innerHTML = filteredClusters
      .map((c) => {
        const active = state.activeView === c.id ? "active" : "";
        const loading = isClusterLoading(c);
        const envCls = c.environment === "PROD" ? "pill-purple" : c.environment === "STAGING" ? "pill-info" : "pill-neutral";

        let metaLine = "";
        const badges = [];
        if (loading) {
          metaLine = `<span>${esc(c.region || "connecting")}</span><span class="mono text-accent">loading…</span>`;
          badges.push(`<span class="pill pill-info"><span class="spinner spinner-sm"></span> LOADING</span>`);
        } else if (c.loadState === "UNREACHABLE" || c.health === "UNREACHABLE") {
          metaLine = `<span>${esc(c.region || "")}</span><span class="mono text-crit">error</span>`;
          badges.push(`<span class="pill pill-crit">UNREACHABLE</span>`);
        } else {
          metaLine = `<span>${c.brokerCount} brokers · ${c.topicCount} topics</span><span class="mono">${formatUsd(c.estimatedMonthlySavingsUsd)}/mo</span>`;
          if (c.refreshing) badges.push(`<span class="pill pill-info"><span class="spinner spinner-sm"></span> SYNC</span>`);
          if (c.metadataMode === "ZOOKEEPER") badges.push(`<span class="pill pill-info">ZK 3.9</span>`);
          if (c.offlinePartitions > 0) badges.push(`<span class="pill pill-crit">${c.offlinePartitions} OFFLINE</span>`);
          if (c.underReplicatedPartitions > 0) badges.push(`<span class="pill pill-crit">${c.underReplicatedPartitions} URP</span>`);
          if (c.quorumStatus === "DEGRADED" || c.quorumStatus === "NO_QUORUM") badges.push(`<span class="pill pill-warn">QUORUM</span>`);
          if (c.azViolationCount > 0) badges.push(`<span class="pill pill-warn">${c.azViolationCount} AZ</span>`);
          if (c.hotBrokerCount > 0) badges.push(`<span class="pill pill-warn">${c.hotBrokerCount} HOT DISK</span>`);
          if (badges.length === 0) badges.push(`<span class="pill pill-ok">READY</span>`);
        }

        return `
          <button class="cluster-card-nav ${active} ${loading ? "is-loading" : ""}" data-cluster-id="${esc(c.id)}" type="button">
            <div class="cluster-nav-top">
              <span class="cluster-nav-name">
                <span class="status-dot ${healthDotClass(c)}"></span>
                <span>${esc(c.name)}</span>
              </span>
              <span class="pill ${envCls}">${esc(c.environment)}</span>
            </div>
            <div class="cluster-nav-meta">${metaLine}</div>
            <div class="cluster-mini-pills">${badges.join("")}</div>
          </button>
        `;
      })
      .join("");

    els.clusterNavList.querySelectorAll(".cluster-card-nav").forEach((btn) => {
      btn.addEventListener("click", () => selectCluster(btn.dataset.clusterId));
    });
  }

  function selectCluster(clusterId) {
    delete els.workspace.dataset.topicsMountKey;
    state.activeView = clusterId;
    state.topicSearch = "";
    state.topicFilter = "all";
    state.topicPage = 1;
    state.recFilter = "all";
    state.recPage = 1;
    if (state.topicSearchTimer) {
      clearTimeout(state.topicSearchTimer);
      state.topicSearchTimer = null;
    }
    if (state.mode === "LIVE" && !state.snapshots[clusterId]) {
      fetchClusterDetailFromBackend(clusterId);
    }
    render();
  }

  // Rendering: Main
  function render() {
    renderSidebar();
    renderLoadingBanner();
    if (!state.overview) return;

    if (state.activeView === "fleet") {
      els.clusterTabs.classList.add("hidden");
      renderFleetView();
    } else {
      const summary = state.overview.clusters.find((c) => c.id === state.activeView);
      const snap = state.snapshots[state.activeView];
      if (!snap || isClusterLoading(snap.summary) || (summary && isClusterLoading(summary))) {
        els.clusterTabs.classList.add("hidden");
        renderClusterLoadingView(summary || snap?.summary);
      } else if (snap.summary.loadState === "UNREACHABLE" || snap.summary.health === "UNREACHABLE") {
        els.clusterTabs.classList.add("hidden");
        renderClusterUnreachableView(snap.summary);
      } else {
        els.clusterTabs.classList.remove("hidden");
        els.clusterTabs.querySelectorAll(".tab").forEach((t) => {
          t.classList.toggle("active", t.dataset.tab === state.activeTab);
        });
        renderClusterView(snap);
      }
    }
  }

  function renderClusterLoadingView(summary) {
    const name = summary?.name || state.activeView;
    els.pageTitle.textContent = name;
    els.pageSubtitle.innerHTML = `<span class="mono">${esc(summary?.bootstrapServers || "")}</span> · ${esc(summary?.region || "")}`;
    els.kpiStrip.innerHTML = "";
    els.workspace.innerHTML = `
      <div class="panel loading-state-panel">
        <span class="spinner" style="width:28px;height:28px;border-width:3px"></span>
        <div style="font-size:16px;font-weight:700">Loading ${esc(name)}…</div>
        <div class="muted" style="max-width:460px">
          Inspecting KRaft quorum, broker log directories, partition AZ placement, and consumer groups in the background.
          Other ready clusters in the sidebar remain fully interactive.
        </div>
      </div>
    `;
  }

  function renderClusterUnreachableView(summary) {
    els.pageTitle.textContent = summary.name;
    els.pageSubtitle.innerHTML = `<span class="mono">${esc(summary.bootstrapServers)}</span> · ${esc(summary.region)}`;
    els.kpiStrip.innerHTML = "";
    els.workspace.innerHTML = `
      <div class="panel loading-state-panel">
        <span class="pill pill-crit" style="font-size:12px">UNREACHABLE</span>
        <div style="font-size:16px;font-weight:700">Could not inspect ${esc(summary.name)}</div>
        <div class="muted mono" style="max-width:560px;font-size:12px">${esc(summary.error || "Unable to connect to Kafka bootstrap servers")}</div>
        <button id="btn-retry-cluster" class="btn btn-primary" type="button">↻ Retry Connection</button>
      </div>
    `;
    document.getElementById("btn-retry-cluster")?.addEventListener("click", () => {
      if (state.mode === "LIVE") {
        fetchClusterDetailFromBackend(summary.id, true);
        fetchOverviewFromBackend(false);
      }
    });
  }

  function renderFleetView() {
    const ov = state.overview;
    els.pageTitle.textContent = "Multi-Cluster Fleet Overview";
    const statusNote = ov.loadingClusters > 0
      ? `${ov.readyClusters}/${ov.clusterCount} clusters ready (${ov.loadingClusters} loading)`
      : `${ov.clusterCount} clusters ready`;
    els.pageSubtitle.textContent = `${statusNote} · ${ov.totalBrokers} brokers · ${ov.totalTopics} topics · ${ov.totalPartitions} partitions`;

    const urpTone = ov.totalOfflinePartitions > 0 || ov.totalUnderReplicatedPartitions > 0 ? "kpi-crit" : "kpi-ok";
    const azTone = ov.totalAzViolations > 0 ? "kpi-warn" : "kpi-ok";
    const diskTone = ov.totalHotBrokers > 0 ? "kpi-warn" : "kpi-ok";

    els.kpiStrip.innerHTML = `
      <div class="kpi-card ${ov.criticalClusters > 0 ? "kpi-crit" : ov.degradedClusters > 0 ? "kpi-warn" : "kpi-ok"}">
        <div class="kpi-label">Clusters Ready</div>
        <div class="kpi-value">${ov.readyClusters}/${ov.clusterCount}</div>
        <div class="kpi-sub">${ov.healthyClusters} healthy · ${ov.degradedClusters} degraded · ${ov.criticalClusters} critical${ov.loadingClusters > 0 ? ` · ${ov.loadingClusters} loading` : ""}</div>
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
        <div class="kpi-sub">${formatBytes(ov.totalReclaimableBytes)} @ ${formatUsd(ov.storageCostPerGbMonthUsd)}/GB · ${formatUsd(ov.estimatedMonthlySavingsUsd * 12)}/yr</div>
      </div>
    `;

    const visibleClusters = ov.clusters.filter(matchesClusterFilter);

    // Gather all recommendations across currently loaded snapshots matching filter
    const allRecs = Object.values(state.snapshots)
      .filter((s) => s && !isClusterLoading(s.summary) && matchesClusterFilter(s.summary))
      .flatMap((s) => (s.topRecommendations || s.recommendations || []).map((r) => ({ ...r, clusterName: s.summary.name })))
      .sort((a, b) => {
        const order = { CRITICAL: 0, HIGH: 1, MEDIUM: 2, LOW: 3 };
        return (order[a.severity] - order[b.severity]) || (b.reclaimableBytes - a.reclaimableBytes);
      });

    const filterNote = state.clusterFilter.trim()
      ? `Showing ${visibleClusters.length} of ${ov.clusterCount} clusters matching "${esc(state.clusterFilter)}"`
      : `Click any ready cluster to inspect quorum, storage trends over time, broker disk skew, AZ spread, and copyable remediation plans.`;

    els.workspace.innerHTML = `
      <div class="panel">
        <div class="panel-header" style="margin-bottom:8px">
          <div>
            <h2 class="panel-title">Cross-Cluster Topic Search</h2>
            <div class="panel-sub">Locate any topic across all loaded clusters via indexed SQLite search.</div>
          </div>
          <input
            id="fleet-topic-search-input"
            class="search-input"
            type="search"
            placeholder="Search any topic across all clusters…"
            value="${esc(state.fleetTopicQuery)}"
            autocomplete="off"
          />
        </div>
        <div id="fleet-topic-results"></div>
      </div>

      <div class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">Cluster Health &amp; Waste Matrix</h2>
            <div class="panel-sub">${filterNote}</div>
          </div>
          <span class="pill pill-neutral">Loaded Storage: ${formatBytes(ov.totalStorageBytes)}</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Cluster</th>
                <th>Status</th>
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
              ${
                visibleClusters.length
                  ? visibleClusters
                      .map((c) => {
                        const loading = isClusterLoading(c);
                        if (loading) {
                          return `
                            <tr class="clickable-row" data-open-cluster="${esc(c.id)}" style="opacity:0.75">
                              <td>
                                <div style="font-weight:700">${esc(c.name)}</div>
                                <div class="muted mono" style="font-size:11px">${esc(c.region)} · ${esc(c.environment)}</div>
                              </td>
                              <td>${healthPill("LOADING")}</td>
                              <td class="muted mono">—</td>
                              <td class="muted mono">—</td>
                              <td class="muted mono">—</td>
                              <td class="muted mono">—</td>
                              <td class="muted mono">—</td>
                              <td class="muted mono">—</td>
                              <td class="muted mono">—</td>
                            </tr>
                          `;
                        }
                        return `
                          <tr class="clickable-row" data-open-cluster="${esc(c.id)}">
                            <td>
                              <div style="font-weight:700">${esc(c.name)}</div>
                              <div class="muted mono" style="font-size:11px">${esc(c.region)} · ${c.availabilityZones.join(", ")}</div>
                            </td>
                            <td>${healthPill(c.health)}</td>
                            <td>${quorumPill(c.quorumStatus, c.metadataMode)}</td>
                            <td class="mono ${c.underReplicatedPartitions > 0 || c.offlinePartitions > 0 ? "text-crit" : "text-ok"}">
                              ${c.underReplicatedPartitions} / ${c.offlinePartitions}
                            </td>
                            <td class="mono ${c.azViolationCount > 0 ? "text-warn" : "text-ok"}">${c.azViolationCount}</td>
                            <td class="mono ${c.maxBrokerDiskPct >= state.hotDiskPct ? "text-crit" : ""}">${c.maxBrokerDiskPct}%</td>
                            <td class="mono">${c.unusedTopicCount}</td>
                            <td class="mono">${formatBytes(c.totalStorageBytes)}</td>
                            <td class="mono text-ok" style="font-weight:700">${formatUsd(c.estimatedMonthlySavingsUsd)}/mo</td>
                          </tr>
                        `;
                      })
                      .join("")
                  : `<tr><td colspan="9" class="muted" style="text-align:center;padding:24px">No clusters match "${esc(state.clusterFilter)}".</td></tr>`
              }
            </tbody>
          </table>
        </div>
      </div>

      <div class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">Priority Fleet Findings (${allRecs.length})</h2>
            <div class="panel-sub">Highest-impact reliability risks and storage waste reductions across ready clusters.</div>
          </div>
        </div>
        ${
          allRecs.length
            ? `<div class="rec-list">${allRecs.slice(0, 8).map((r) => renderRecCardHtml(r, true)).join("")}</div>`
            : `<div class="muted" style="padding:18px 0">${ov.loadingClusters > 0 ? "Findings will populate here as clusters finish loading…" : "No active risks or waste recommendations across displayed clusters."}</div>`
        }
      </div>
    `;

    els.workspace.querySelectorAll("[data-open-cluster]").forEach((row) => {
      row.addEventListener("click", () => {
        state.activeTab = "quorum";
        selectCluster(row.dataset.openCluster);
      });
    });

    bindRecCardButtons(allRecs);

    // Wire Cross-Cluster Topic Search
    const fleetTopicInput = document.getElementById("fleet-topic-search-input");
    const fleetTopicResultsEl = document.getElementById("fleet-topic-results");

    function renderGlobalTopicHits(hits) {
      if (!state.fleetTopicQuery.trim()) {
        fleetTopicResultsEl.innerHTML = "";
        return;
      }
      if (!hits.length) {
        fleetTopicResultsEl.innerHTML = `<div class="global-search-results muted" style="font-size:12.5px">No topics across the fleet match "${esc(state.fleetTopicQuery)}".</div>`;
        return;
      }
      fleetTopicResultsEl.innerHTML = `
        <div class="global-search-results table-wrap">
          <table>
            <thead>
              <tr><th>Topic</th><th>Cluster</th><th>Usage</th><th>Last Written</th><th>Size</th><th>Flags</th></tr>
            </thead>
            <tbody>
              ${hits
                .map((h) => {
                  const lw = formatLastWritten(h.lastWrittenAt, h.daysSinceLastWrite);
                  return `
                    <tr class="clickable-row" data-jump-cluster="${esc(h.clusterId)}" data-jump-topic="${esc(h.topicName)}">
                      <td class="mono" style="font-weight:700">${esc(h.topicName)}</td>
                      <td><span class="pill pill-info">${esc(h.clusterName)}</span></td>
                      <td><span class="pill ${h.usageStatus === "ACTIVE" ? "pill-ok" : "pill-warn"}">${esc(h.usageStatus)}</span></td>
                      <td class="mono" style="font-size:12px">${esc(lw.date)} <span class="muted">${esc(lw.age)}</span></td>
                      <td class="mono">${formatBytes(h.totalSizeBytes)}</td>
                      <td>${h.writeStalenessTag ? renderTopicTagPill(h.writeStalenessTag) : h.underReplicatedPartitions > 0 ? `<span class="pill pill-crit">${h.underReplicatedPartitions} URP</span>` : !h.isAzBalanced ? `<span class="pill pill-warn">AZ SKEW</span>` : `<span class="muted">—</span>`}</td>
                    </tr>
                  `;
                })
                .join("")}
            </tbody>
          </table>
        </div>
      `;
      fleetTopicResultsEl.querySelectorAll("[data-jump-cluster]").forEach((row) => {
        row.addEventListener("click", () => {
          state.activeTab = "topics";
          state.topicSearch = row.dataset.jumpTopic;
          selectCluster(row.dataset.jumpCluster);
        });
      });
    }

    if (state.fleetTopicQuery.trim()) {
      renderGlobalTopicHits(state.fleetTopicHits);
    }

    fleetTopicInput?.addEventListener("input", (e) => {
      const val = e.target.value;
      state.fleetTopicQuery = val;
      if (state.fleetTopicTimer) clearTimeout(state.fleetTopicTimer);
      if (!val.trim()) {
        state.fleetTopicHits = [];
        fleetTopicResultsEl.innerHTML = "";
        return;
      }
      fleetTopicResultsEl.innerHTML = `<div class="global-search-results muted" style="font-size:12px">Searching across fleet…</div>`;
      state.fleetTopicTimer = setTimeout(async () => {
        const hits = await runGlobalTopicSearch(val);
        renderGlobalTopicHits(hits);
      }, 280);
    });
  }

  function renderClusterView(snap) {
    if (!snap) return;
    const s = snap.summary;
    els.pageTitle.textContent = s.name;
    els.pageSubtitle.innerHTML = `<span class="mono">${esc(s.bootstrapServers)}</span> · ${esc(s.region)} · AZs: ${s.availabilityZones.map((z) => `<span class="mono">${esc(z)}</span>`).join(", ")}`;

    const isZk = snap.quorum.mode === "ZOOKEEPER";
    const quorumTone =
      snap.quorum.status === "HEALTHY"
        ? "kpi-ok"
        : snap.quorum.status === "ZOOKEEPER_LEGACY"
        ? "kpi-accent"
        : snap.quorum.status === "DEGRADED"
        ? "kpi-warn"
        : "kpi-crit";
    const quorumValueLabel =
      snap.quorum.status === "ZOOKEEPER_LEGACY"
        ? "ZK 3.9"
        : snap.quorum.status;
    const quorumSub = isZk
      ? `Controller Broker-${snap.quorum.leaderId ?? "NONE"} · ${
          (snap.quorum.zookeeperEnsemble || []).length
            ? `${snap.quorum.zookeeperEnsemble.filter((n) => n.healthy).length}/${snap.quorum.zookeeperEnsemble.length} ZK nodes healthy`
            : "AdminClient controller check"
        }`
      : `Leader #${snap.quorum.leaderId ?? "NONE"} · Epoch ${snap.quorum.leaderEpoch} · Max lag ${snap.quorum.maxVoterLag}`;

    const urpTone = s.underReplicatedPartitions > 0 || s.offlinePartitions > 0 ? "kpi-crit" : "kpi-ok";
    const azTone = s.azViolationCount > 0 ? "kpi-warn" : "kpi-ok";
    const diskTone = s.hotBrokerCount > 0 ? "kpi-warn" : "kpi-ok";

    els.kpiStrip.innerHTML = `
      <div class="kpi-card ${quorumTone}">
        <div class="kpi-label">${isZk ? "ZooKeeper Quorum" : "KRaft Quorum"}</div>
        <div class="kpi-value ${quorumTone === "kpi-ok" ? "text-ok" : quorumTone === "kpi-accent" ? "text-accent" : quorumTone === "kpi-warn" ? "text-warn" : "text-crit"}">${esc(quorumValueLabel)}</div>
        <div class="kpi-sub">${esc(quorumSub)}</div>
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

  // Interactive Dual-Area SVG Chart: Total Storage Usage vs. Reclaimable Usage Over Time
  function getFilteredHistoryPoints(snap) {
    const raw = snap.history || [];
    if (!state.historyHours || state.historyHours <= 0) return raw;
    const cutoff = Date.now() - state.historyHours * 3_600_000;
    const subset = raw.filter((p) => Date.parse(p.recordedAt) >= cutoff);
    return subset.length >= 2 ? subset : raw;
  }

  function renderStorageHistoryCardHtml(snap) {
    const points = getFilteredHistoryPoints(snap);
    const timeframes = [
      [24, "24h"],
      [168, "7d"],
      [720, "30d"],
      [0, "All"]
    ];

    const headerHtml = `
      <div class="panel-header">
        <div>
          <h2 class="panel-title">Storage Usage &amp; Reclaimable Waste Over Time</h2>
          <div class="panel-sub">Persisted cluster history rollups showing total disk footprint vs. reclaimable unused/stale/excess-retention storage.</div>
        </div>
        <div class="chart-header-meta">
          <div class="chart-legend">
            <span class="legend-item"><span class="legend-swatch" style="background:#38bdf8"></span>Total Storage</span>
            <span class="legend-item"><span class="legend-swatch" style="background:#10b981"></span>Reclaimable Waste</span>
          </div>
          <div class="filter-chips" id="history-timeframe-chips">
            ${timeframes
              .map(([hrs, label]) => `<button class="chip ${state.historyHours === hrs ? "active" : ""}" data-hist-hours="${hrs}" type="button">${label}</button>`)
              .join("")}
          </div>
        </div>
      </div>
    `;

    if (points.length < 2) {
      const pt = points[0];
      return `
        <div class="panel" id="storage-history-panel">
          ${headerHtml}
          <div class="muted" style="padding:20px 6px;font-size:13px">
            ${pt
              ? `1 snapshot recorded so far (${formatBytes(pt.totalStorageBytes)} total · ${formatBytes(pt.reclaimableBytes)} reclaimable). The trend chart builds automatically as subsequent refreshes are persisted to SQLite.`
              : "No historical snapshots recorded yet. Click Refresh or wait for the next inspection cycle."}
          </div>
        </div>
      `;
    }

    const W = 860;
    const H = 220;
    const padL = 68;
    const padR = 18;
    const padT = 16;
    const padB = 30;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;

    const maxBytes = Math.max(1, ...points.map((p) => p.totalStorageBytes)) * 1.12;
    const xAt = (i) => padL + (i / Math.max(1, points.length - 1)) * plotW;
    const yAt = (bytes) => padT + plotH - (Math.max(0, bytes) / maxBytes) * plotH;

    const totalCoords = points.map((p, i) => [xAt(i), yAt(p.totalStorageBytes)]);
    const reclaimCoords = points.map((p, i) => [xAt(i), yAt(p.reclaimableBytes)]);

    const toLine = (coords) => coords.map(([x, y], i) => `${i === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
    const toArea = (coords) =>
      `${toLine(coords)} L${coords[coords.length - 1][0].toFixed(1)},${(padT + plotH).toFixed(1)} L${coords[0][0].toFixed(1)},${(padT + plotH).toFixed(1)} Z`;

    const yTicks = [0, 0.25, 0.5, 0.75, 1.0].map((frac) => {
      const val = maxBytes * frac;
      const y = yAt(val);
      return `
        <line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="rgba(148,163,184,0.12)" stroke-dasharray="3,4" />
        <text x="${padL - 8}" y="${(y + 4).toFixed(1)}" text-anchor="end" fill="#64748b" font-size="10.5" font-family="ui-monospace,monospace">${esc(formatBytes(val))}</text>
      `;
    });

    const labelStep = Math.max(1, Math.floor((points.length - 1) / 5));
    const xLabels = [];
    for (let i = 0; i < points.length; i += labelStep) {
      const d = new Date(points[i].recordedAt);
      const lbl =
        state.historyHours === 24
          ? d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })
          : d.toLocaleDateString([], { month: "short", day: "numeric" });
      xLabels.push(`<text x="${xAt(i).toFixed(1)}" y="${H - 8}" text-anchor="middle" fill="#64748b" font-size="10.5" font-family="ui-monospace,monospace">${esc(lbl)}</text>`);
    }

    const first = points[0];
    const last = points[points.length - 1];
    const totalDelta = last.totalStorageBytes - first.totalStorageBytes;
    const reclaimDelta = last.reclaimableBytes - first.reclaimableBytes;
    const wastePct = last.totalStorageBytes > 0 ? ((last.reclaimableBytes / last.totalStorageBytes) * 100).toFixed(1) : "0.0";
    const fmtDelta = (d) => `${d >= 0 ? "+" : "-"}${formatBytes(Math.abs(d))}`;

    return `
      <div class="panel" id="storage-history-panel">
        ${headerHtml}
        <div class="chart-wrap" id="storage-chart-wrap">
          <svg class="chart-svg" id="storage-history-svg" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">
            <defs>
              <linearGradient id="grad-total" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stop-color="#38bdf8" stop-opacity="0.32" />
                <stop offset="100%" stop-color="#38bdf8" stop-opacity="0.02" />
              </linearGradient>
              <linearGradient id="grad-reclaim" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stop-color="#10b981" stop-opacity="0.36" />
                <stop offset="100%" stop-color="#10b981" stop-opacity="0.04" />
              </linearGradient>
            </defs>
            ${yTicks.join("")}
            <path d="${toArea(totalCoords)}" fill="url(#grad-total)" />
            <path d="${toLine(totalCoords)}" fill="none" stroke="#38bdf8" stroke-width="2.2" stroke-linejoin="round" />
            <path d="${toArea(reclaimCoords)}" fill="url(#grad-reclaim)" />
            <path d="${toLine(reclaimCoords)}" fill="none" stroke="#10b981" stroke-width="2.2" stroke-linejoin="round" />
            ${xLabels.join("")}
            <line id="chart-crosshair" x1="0" y1="${padT}" x2="0" y2="${padT + plotH}" stroke="rgba(226,232,240,0.4)" stroke-dasharray="3,3" visibility="hidden" />
            <circle id="chart-dot-total" r="4.5" fill="#38bdf8" stroke="#090d14" stroke-width="2" visibility="hidden" />
            <circle id="chart-dot-reclaim" r="4.5" fill="#10b981" stroke="#090d14" stroke-width="2" visibility="hidden" />
            <rect id="chart-hit-area" x="${padL}" y="${padT}" width="${plotW}" height="${plotH}" fill="transparent" style="cursor:crosshair" />
          </svg>
          <div id="storage-chart-tooltip" class="chart-tooltip hidden"></div>
        </div>
        <div class="chart-stats-strip">
          <span>Total Usage Δ: <strong class="mono ${totalDelta > 0 ? "text-accent" : "text-ok"}">${esc(fmtDelta(totalDelta))}</strong></span>
          <span>Reclaimable Waste Δ: <strong class="mono ${reclaimDelta > 0 ? "text-warn" : "text-ok"}">${esc(fmtDelta(reclaimDelta))}</strong></span>
          <span>Current Waste Share: <strong class="mono text-ok">${wastePct}%</strong> (${formatUsd(last.estimatedMonthlySavingsUsd)}/mo)</span>
          <span class="mono muted" style="margin-left:auto">${points.length} snapshots</span>
        </div>
      </div>
    `;
  }

  function bindStorageHistoryInteractions(snap) {
    const chips = document.getElementById("history-timeframe-chips");
    chips?.addEventListener("click", (e) => {
      const btn = e.target.closest("button[data-hist-hours]");
      if (!btn) return;
      state.historyHours = Number(btn.dataset.histHours);
      if (state.mode === "LIVE") {
        fetchClusterHistoryFromBackend(snap.summary.id, state.historyHours);
      } else {
        renderQuorumTab(snap);
      }
    });

    const points = getFilteredHistoryPoints(snap);
    if (points.length < 2) return;

    const svg = document.getElementById("storage-history-svg");
    const hitArea = document.getElementById("chart-hit-area");
    const crosshair = document.getElementById("chart-crosshair");
    const dotTotal = document.getElementById("chart-dot-total");
    const dotReclaim = document.getElementById("chart-dot-reclaim");
    const tooltip = document.getElementById("storage-chart-tooltip");
    const wrap = document.getElementById("storage-chart-wrap");
    if (!svg || !hitArea || !tooltip || !wrap) return;

    const W = 860, H = 220, padL = 68, padR = 18, padT = 16, padB = 30;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;
    const maxBytes = Math.max(1, ...points.map((p) => p.totalStorageBytes)) * 1.12;
    const xAt = (i) => padL + (i / Math.max(1, points.length - 1)) * plotW;
    const yAt = (bytes) => padT + plotH - (Math.max(0, bytes) / maxBytes) * plotH;

    hitArea.addEventListener("mousemove", (e) => {
      const rect = svg.getBoundingClientRect();
      const relX = ((e.clientX - rect.left) / rect.width) * W;
      const frac = Math.min(1, Math.max(0, (relX - padL) / plotW));
      const idx = Math.round(frac * (points.length - 1));
      const pt = points[idx];
      const cx = xAt(idx);
      const cyT = yAt(pt.totalStorageBytes);
      const cyR = yAt(pt.reclaimableBytes);

      crosshair.setAttribute("x1", cx);
      crosshair.setAttribute("x2", cx);
      crosshair.setAttribute("visibility", "visible");
      dotTotal.setAttribute("cx", cx);
      dotTotal.setAttribute("cy", cyT);
      dotTotal.setAttribute("visibility", "visible");
      dotReclaim.setAttribute("cx", cx);
      dotReclaim.setAttribute("cy", cyR);
      dotReclaim.setAttribute("visibility", "visible");

      const d = new Date(pt.recordedAt);
      const pct = pt.totalStorageBytes > 0 ? ((pt.reclaimableBytes / pt.totalStorageBytes) * 100).toFixed(1) : "0.0";
      tooltip.innerHTML = `
        <div class="mono muted" style="font-size:11px;margin-bottom:5px">${esc(d.toLocaleString())}</div>
        <div style="display:flex;justify-content:space-between;gap:12px"><span>Total Storage</span><strong class="mono text-accent">${formatBytes(pt.totalStorageBytes)}</strong></div>
        <div style="display:flex;justify-content:space-between;gap:12px"><span>Reclaimable</span><strong class="mono text-ok">${formatBytes(pt.reclaimableBytes)} (${pct}%)</strong></div>
        <div style="display:flex;justify-content:space-between;gap:12px"><span>Est. Savings</span><strong class="mono text-ok">${formatUsd(pt.estimatedMonthlySavingsUsd)}/mo</strong></div>
        <div style="display:flex;justify-content:space-between;gap:12px"><span>Peak Broker Disk</span><span class="mono">${pt.maxBrokerDiskPct}%</span></div>
      `;
      tooltip.classList.remove("hidden");
      const wrapRect = wrap.getBoundingClientRect();
      const leftPx = Math.min(wrapRect.width - 210, Math.max(8, e.clientX - wrapRect.left + 14));
      tooltip.style.left = leftPx + "px";
      tooltip.style.top = "12px";
    });

    hitArea.addEventListener("mouseleave", () => {
      crosshair.setAttribute("visibility", "hidden");
      dotTotal.setAttribute("visibility", "hidden");
      dotReclaim.setAttribute("visibility", "hidden");
      tooltip.classList.add("hidden");
    });
  }

  // Tab 1: Quorum & Health
  function renderQuorumTab(snap) {
    const q = snap.quorum;
    const isZk = q.mode === "ZOOKEEPER";
    const urgentRecs = (snap.topRecommendations || snap.recommendations || []).slice(0, 4);
    const totalRecsCount = snap.summary.recommendationCount ?? (snap.recommendations ? snap.recommendations.length : urgentRecs.length);
    const zkEnsemble = q.zookeeperEnsemble || [];

    const quorumPanelBody = isZk
      ? `
        <div class="panel-header">
          <div>
            <h2 class="panel-title">ZooKeeper 3.9 Controller &amp; Ensemble Topology</h2>
            <div class="panel-sub">Active Controller: <span class="mono">Broker-${q.leaderId ?? "NONE"}</span> · Ensemble Nodes Probed: <span class="mono">${zkEnsemble.length}</span> · Kafka 3.9 ZooKeeper mode</div>
          </div>
          ${quorumPill(q.status, q.mode)}
        </div>

        ${q.notes && q.notes.length ? `<div class="pill ${q.status === "NO_QUORUM" ? "pill-crit" : q.status === "DEGRADED" ? "pill-warn" : "pill-info"}" style="margin-bottom:12px;border-radius:8px;padding:7px 11px;white-space:normal">${esc(q.notes.join(" "))}</div>` : ""}

        ${
          zkEnsemble.length
            ? `
          <div class="drawer-section-title" style="margin-top:4px">ZooKeeper Ensemble Quorum (${zkEnsemble.filter((n) => n.healthy).length}/${zkEnsemble.length} healthy)</div>
          <div class="quorum-grid">
            ${zkEnsemble
              .map((n) => {
                const isLeader = n.mode === "LEADER" || n.mode === "STANDALONE";
                const cardCls = isLeader ? "is-leader" : !n.healthy ? "is-unhealthy" : "";
                return `
                  <div class="quorum-node-card ${cardCls}">
                    <div class="quorum-node-top">
                      <span class="mono" style="font-weight:700">${esc(n.host)}:${n.port}</span>
                      <span class="pill ${isLeader ? "pill-info" : n.healthy ? "pill-ok" : "pill-crit"}">${esc(n.mode)}</span>
                    </div>
                    <div class="quorum-kv"><span>ZXID</span><span class="mono">${esc(n.zxid || "n/a")}</span></div>
                    <div class="quorum-kv"><span>Avg Latency</span><span class="mono">${n.avgLatencyMs != null ? n.avgLatencyMs + " ms" : "n/a"}</span></div>
                    ${n.syncedFollowers != null ? `<div class="quorum-kv"><span>Synced Followers</span><span class="mono">${n.syncedFollowers}</span></div>` : ""}
                    ${n.pendingSyncs != null ? `<div class="quorum-kv"><span>Pending Syncs</span><span class="mono ${n.pendingSyncs > 10 ? "text-warn" : "text-ok"}">${n.pendingSyncs}</span></div>` : ""}
                    ${n.error ? `<div class="muted" style="font-size:11px;margin-top:6px">${esc(n.error)}</div>` : ""}
                  </div>
                `;
              })
              .join("")}
          </div>
        `
            : `
          <div class="quorum-node-card" style="margin-top:8px">
            <div style="font-weight:600;margin-bottom:4px">ZooKeeper Ensemble Probing Not Configured</div>
            <div class="muted" style="font-size:12.5px">
              URP, broker disk skew, AZ spread, and unused topic analysis work automatically via Kafka AdminClient on 3.9 ZooKeeper brokers.
              Add <span class="mono">zookeeperConnect: zk-1:2181,zk-2:2181,zk-3:2181</span> to <span class="mono">clusters.yaml</span> to also inspect live ZooKeeper leader/follower quorum health via read-only <span class="mono">mntr</span> probes.
            </div>
          </div>
        `
        }

        <div class="drawer-section-title">ZooKeeper-Elected Broker Controller &amp; Brokers</div>
        <div class="observer-strip">
          ${q.voters
            .map(
              (v) => `
            <div class="observer-chip" style="border-color:rgba(56,189,248,0.5)">
              <span class="status-dot dot-ok"></span>
              <span class="mono" style="font-weight:700">Broker-${v.replicaId}</span>
              <span class="pill pill-info">CONTROLLER</span>
              <span class="muted">${esc(v.rack || "")}</span>
            </div>
          `
            )
            .join("")}
          ${q.observers
            .map(
              (o) => `
            <div class="observer-chip">
              <span class="status-dot dot-ok"></span>
              <span class="mono" style="font-weight:600">Broker-${o.replicaId}</span>
              <span class="muted">${esc(o.rack || "")}</span>
            </div>
          `
            )
            .join("")}
        </div>
      `
      : `
        <div class="panel-header">
          <div>
            <h2 class="panel-title">KRaft Metadata Quorum Topology (${esc(q.mode)})</h2>
            <div class="panel-sub">High Watermark: <span class="mono">${q.highWatermark.toLocaleString()}</span> · Leader Epoch: <span class="mono">${q.leaderEpoch}</span> · Voters: <span class="mono">${q.voters.length}</span> · Observers: <span class="mono">${q.observers.length}</span></div>
          </div>
          ${quorumPill(q.status, q.mode)}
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
      `;

    els.workspace.innerHTML = `
      ${renderStorageHistoryCardHtml(snap)}

      <div class="panel">
        ${quorumPanelBody}
      </div>

      <div class="grid-2">
        <div class="panel">
          <div class="panel-header">
            <div>
              <h2 class="panel-title">Top Cluster Action Items</h2>
              <div class="panel-sub">Highest priority reliability and waste findings on ${esc(snap.summary.name)}.</div>
            </div>
            <button class="btn btn-secondary btn-sm" id="btn-jump-waste" type="button">View All (${totalRecsCount.toLocaleString()}) →</button>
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

    bindStorageHistoryInteractions(snap);
    document.getElementById("btn-jump-waste")?.addEventListener("click", () => {
      state.activeTab = "waste";
      render();
    });
    bindRecCardButtons(urgentRecs);
  }

  function renderTopicStorageBars(snap) {
    const topTopics = (snap.topTopicsBySize || snap.topics || []).slice(0, 7);
    const total = Math.max(1, snap.diskStats.totalUsedBytes || topTopics.reduce((a, t) => a + t.totalSizeBytes, 0));
    return topTopics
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
              const bHist = (snap.brokerHistory && snap.brokerHistory[b.id]) || [];
              let trendBadge = "";
              if (bHist.length >= 2) {
                const deltaBytes = bHist[bHist.length - 1].diskUsedBytes - bHist[0].diskUsedBytes;
                const sign = deltaBytes >= 0 ? "+" : "-";
                const cls = deltaBytes > 5 * 1024 * 1024 * 1024 ? "text-warn" : "muted";
                trendBadge = `<span class="mono ${cls}" style="font-size:11.5px">Trend: ${sign}${formatBytes(Math.abs(deltaBytes))}</span>`;
              }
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
                    <span>${b.partitionCount} replicas · ${b.leaderCount} leaders · ${b.logDirs.length} log dir(s) ${trendBadge ? "· " + trendBadge : ""}</span>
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

  // Tab 3: Topics, URP & AZ Audit (SQLite server-side paging in LIVE mode, debounced in-memory paging in DEMO mode)
  function renderTopicsTab(snap) {
    const mountKey = `${snap.summary.id}::${snap.summary.fetchedAt}`;
    if (els.workspace.dataset.topicsMountKey === mountKey && document.getElementById("topic-search-input")) {
      return;
    }
    els.workspace.dataset.topicsMountKey = mountKey;

    const localTopics = Array.isArray(snap.topics) ? snap.topics : null;
    const topicByName = new Map();

    // Use server-computed topicFacets when available (zero client scan on 5,000+ topics!), else compute in 1 pass
    let facets = snap.topicFacets;
    if (!facets && localTopics) {
      let urp = 0, az = 0, unused = 0, s30 = 0, s6m = 0, s1y = 0, waste = 0;
      for (let i = 0; i < localTopics.length; i++) {
        const t = localTopics[i];
        if (t._nameLower === undefined) t._nameLower = t.name.toLowerCase();
        topicByName.set(t.name, t);
        if (t.underReplicatedPartitions > 0 || t.offlinePartitions > 0) urp++;
        if (!t.isAzBalanced) az++;
        if (t.usageStatus !== "ACTIVE" || t.writeStalenessTag) unused++;
        if (t.daysSinceLastWrite != null && t.daysSinceLastWrite >= 30) s30++;
        if (t.daysSinceLastWrite != null && t.daysSinceLastWrite >= 180) s6m++;
        if (t.daysSinceLastWrite != null && t.daysSinceLastWrite >= 365) s1y++;
        if (t.wasteFlags.length > 0) waste++;
      }
      facets = { total: localTopics.length, urpOrOffline: urp, azImbalanced: az, unusedOrStale: unused, stale30d: s30, stale6m: s6m, stale1y: s1y, hasWasteFlags: waste };
    } else if (localTopics) {
      for (let i = 0; i < localTopics.length; i++) {
        const t = localTopics[i];
        if (t._nameLower === undefined) t._nameLower = t.name.toLowerCase();
        topicByName.set(t.name, t);
      }
    }
    facets = facets || { total: snap.summary.topicCount || 0, urpOrOffline: 0, azImbalanced: 0, unusedOrStale: 0, stale30d: 0, stale6m: 0, stale1y: 0, hasWasteFlags: 0 };

    els.workspace.innerHTML = `
      <div class="panel">
        <div class="toolbar">
          <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
            <input id="topic-search-input" class="search-input" type="search" placeholder="Filter ${facets.total.toLocaleString()} topics by name…" value="${esc(state.topicSearch)}" autocomplete="off" />
            <span id="topic-search-status" class="muted mono" style="font-size:11.5px"></span>
          </div>
          <div class="filter-chips" id="topic-filter-chips">
            ${[
              ["all", `All (${facets.total.toLocaleString()})`],
              ["urp", `URP / Offline (${facets.urpOrOffline.toLocaleString()})`],
              ["az", `AZ Imbalanced (${facets.azImbalanced.toLocaleString()})`],
              ["unused", `Unused / Stale (${facets.unusedOrStale.toLocaleString()})`],
              ["stale30d", `No Writes 30d+ (${facets.stale30d.toLocaleString()})`],
              ["stale6m", `No Writes 6m+ (${facets.stale6m.toLocaleString()})`],
              ["stale1y", `No Writes 1y+ (${facets.stale1y.toLocaleString()})`],
              ["waste", `Has Waste Flags (${facets.hasWasteFlags.toLocaleString()})`]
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
                <th>Last Written</th>
                <th>Parts / RF</th>
                <th>URP / Off</th>
                <th>AZ Spread</th>
                <th>Disk Size</th>
                <th>Retention</th>
                <th>Cost / Mo</th>
                <th>Tags / Waste Flags</th>
              </tr>
            </thead>
            <tbody id="topics-tbody"></tbody>
          </table>
        </div>
        <div id="topics-pagination" class="pagination-bar"></div>
      </div>
    `;

    const tbody = document.getElementById("topics-tbody");
    const paginationEl = document.getElementById("topics-pagination");
    const statusEl = document.getElementById("topic-search-status");
    const searchInput = document.getElementById("topic-search-input");
    const chipsWrap = document.getElementById("topic-filter-chips");
    let querySeq = 0;

    function renderTopicsPageData(pageSlice, total, page, pageSize, totalPages, needle) {
      statusEl.textContent = needle ? `${total.toLocaleString()} match${total === 1 ? "" : "es"}` : "";
      const startIdx = (page - 1) * pageSize;
      const endIdx = Math.min(total, startIdx + pageSize);

      if (pageSlice.length === 0) {
        tbody.innerHTML = `<tr><td colspan="10" class="muted" style="text-align:center;padding:24px">No topics match the current filter.</td></tr>`;
      } else {
        const rows = new Array(pageSlice.length);
        for (let i = 0; i < pageSlice.length; i++) {
          const t = pageSlice[i];
          topicByName.set(t.name, t);
          const usageCls = t.usageStatus === "ACTIVE" ? "pill-ok" : t.usageStatus === "EMPTY" ? "pill-neutral" : "pill-warn";
          const lw = formatLastWritten(t.lastWrittenAt, t.daysSinceLastWrite);
          const lwColor =
            t.writeStalenessTag === "STALE_1Y"
              ? "text-crit"
              : t.writeStalenessTag === "STALE_6M"
              ? "text-warn"
              : t.writeStalenessTag === "STALE_30D"
              ? "text-accent"
              : "";
          const azBadges = [
            ...t.azSpread.map((z) => `<span class="pill pill-ok" style="font-size:10px">${esc(z.split("-").pop())}</span>`),
            ...t.missingAzs.map((z) => `<span class="pill pill-az-missing" style="font-size:10px" title="Missing AZ ${esc(z)}">✕ ${esc(z.split("-").pop())}</span>`)
          ].join(" ");
          rows[i] = `
            <tr class="clickable-row" data-topic-name="${esc(t.name)}">
              <td>
                <div class="mono" style="font-weight:700">${esc(t.name)}</div>
                <div class="muted" style="font-size:11px">${t.activeConsumerGroups} active / ${t.totalConsumerGroups} total groups · ${esc(t.compressionType)}</div>
              </td>
              <td><span class="pill ${usageCls}">${esc(t.usageStatus)}</span></td>
              <td>
                <div class="mono ${lwColor}" style="font-weight:600;white-space:nowrap">${esc(lw.date)}</div>
                <div class="muted" style="font-size:11px;white-space:nowrap">${esc(lw.age)}</div>
              </td>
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
                  ${t.wasteFlags.length ? t.wasteFlags.map((f) => renderTopicTagPill(f)).join("") : `<span class="muted">—</span>`}
                </div>
              </td>
            </tr>
          `;
        }
        tbody.innerHTML = rows.join("");
      }

      if (total <= pageSize && total <= 50) {
        paginationEl.innerHTML = `<span class="mono">Showing ${total.toLocaleString()} topic${total === 1 ? "" : "s"}</span>`;
      } else {
        paginationEl.innerHTML = `
          <span class="mono">Showing ${(startIdx + 1).toLocaleString()}–${endIdx.toLocaleString()} of ${total.toLocaleString()} topic${total === 1 ? "" : "s"}</span>
          <div class="pagination-controls">
            <label class="muted" style="font-size:12px">Rows:
              <select id="topic-page-size" class="page-size-select">
                ${[50, 100, 250].map((sz) => `<option value="${sz}" ${sz === pageSize ? "selected" : ""}>${sz}</option>`).join("")}
              </select>
            </label>
            <button id="topic-page-prev" class="btn btn-secondary btn-sm" type="button" ${page <= 1 ? "disabled" : ""}>← Prev</button>
            <span class="mono">Page ${page} / ${totalPages}</span>
            <button id="topic-page-next" class="btn btn-secondary btn-sm" type="button" ${page >= totalPages ? "disabled" : ""}>Next →</button>
          </div>
        `;
        document.getElementById("topic-page-prev")?.addEventListener("click", () => {
          if (state.topicPage > 1) { state.topicPage--; updateTopicsTable(); }
        });
        document.getElementById("topic-page-next")?.addEventListener("click", () => {
          if (state.topicPage < totalPages) { state.topicPage++; updateTopicsTable(); }
        });
        document.getElementById("topic-page-size")?.addEventListener("change", (e) => {
          state.topicPageSize = Number(e.target.value) || 100;
          state.topicPage = 1;
          updateTopicsTable();
        });
      }
    }

    async function updateTopicsTable() {
      const needle = state.topicSearch.trim();
      const filter = state.topicFilter;

      if (state.mode === "LIVE" && !localTopics) {
        const mySeq = ++querySeq;
        statusEl.textContent = "querying…";
        const params = new URLSearchParams();
        params.set("page", String(state.topicPage));
        params.set("pageSize", String(state.topicPageSize));
        if (needle) params.set("search", needle);
        if (filter === "urp") params.set("urpOnly", "true");
        if (filter === "az") params.set("azIssue", "true");
        if (filter === "unused") params.set("unusedOrStale", "true");
        if (filter === "stale30d") params.set("stale", "30d");
        if (filter === "stale6m") params.set("stale", "6m");
        if (filter === "stale1y") params.set("stale", "1y");
        if (filter === "waste") params.set("wasteOnly", "true");

        try {
          const res = await fetch(`/api/clusters/${encodeURIComponent(snap.summary.id)}/topics?${params.toString()}`, { cache: "no-store" });
          if (!res.ok || mySeq !== querySeq) return;
          const pageData = await res.json();
          state.topicPage = pageData.page;
          renderTopicsPageData(pageData.items, pageData.total, pageData.page, pageData.pageSize, pageData.totalPages, needle);
        } catch {
          statusEl.textContent = "query error";
        }
        return;
      }

      // Standalone DEMO mode in-memory paginated path
      const lowerNeedle = needle.toLowerCase();
      const filtered = [];
      for (let i = 0; i < (localTopics || []).length; i++) {
        const t = localTopics[i];
        if (filter === "urp" && t.underReplicatedPartitions <= 0 && t.offlinePartitions <= 0) continue;
        if (filter === "az" && t.isAzBalanced) continue;
        if (filter === "unused" && t.usageStatus === "ACTIVE" && !t.writeStalenessTag) continue;
        if (filter === "stale30d" && (t.daysSinceLastWrite == null || t.daysSinceLastWrite < 30)) continue;
        if (filter === "stale6m" && (t.daysSinceLastWrite == null || t.daysSinceLastWrite < 180)) continue;
        if (filter === "stale1y" && (t.daysSinceLastWrite == null || t.daysSinceLastWrite < 365)) continue;
        if (filter === "waste" && t.wasteFlags.length === 0) continue;
        if (lowerNeedle && !t._nameLower.includes(lowerNeedle)) continue;
        filtered.push(t);
      }

      const total = filtered.length;
      const pageSize = state.topicPageSize;
      const totalPages = Math.max(1, Math.ceil(total / pageSize));
      if (state.topicPage > totalPages) state.topicPage = totalPages;
      if (state.topicPage < 1) state.topicPage = 1;
      const startIdx = (state.topicPage - 1) * pageSize;
      renderTopicsPageData(filtered.slice(startIdx, startIdx + pageSize), total, state.topicPage, pageSize, totalPages, needle);
    }

    // Single delegated click listener on tbody — lazily fetches full partition details in LIVE mode
    tbody.addEventListener("click", async (e) => {
      const row = e.target.closest("tr[data-topic-name]");
      if (!row) return;
      const topicName = row.dataset.topicName;
      const cached = topicByName.get(topicName);
      if (state.mode === "LIVE" && (!cached || !cached.partitions || cached.partitions.length === 0)) {
        openDrawer(`TOPIC AUDIT · ${snap.summary.name}`, topicName, `<div class="loading-state-panel"><span class="spinner"></span><div class="muted">Loading partition placement from SQLite…</div></div>`);
        try {
          const res = await fetch(`/api/clusters/${encodeURIComponent(snap.summary.id)}/topics/${encodeURIComponent(topicName)}`, { cache: "no-store" });
          if (res.ok) {
            const fullTopic = await res.json();
            topicByName.set(topicName, fullTopic);
            openTopicDrawer(snap, fullTopic);
            return;
          }
        } catch {
          // fall back to cached summary
        }
      }
      if (cached) openTopicDrawer(snap, cached);
    });

    // 300ms debounce so typing multi-character topic names stays instant even at 5,000+ topics
    searchInput.addEventListener("input", (e) => {
      const nextVal = e.target.value;
      if (state.topicSearchTimer) clearTimeout(state.topicSearchTimer);
      if (nextVal === "") {
        state.topicSearch = "";
        state.topicPage = 1;
        updateTopicsTable();
        return;
      }
      statusEl.textContent = "filtering…";
      state.topicSearchTimer = setTimeout(() => {
        state.topicSearch = nextVal;
        state.topicPage = 1;
        updateTopicsTable();
      }, 300);
    });

    searchInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        if (state.topicSearchTimer) clearTimeout(state.topicSearchTimer);
        state.topicSearch = searchInput.value;
        state.topicPage = 1;
        updateTopicsTable();
      }
    });

    chipsWrap.addEventListener("click", (e) => {
      const btn = e.target.closest("button[data-tfilter]");
      if (!btn) return;
      state.topicFilter = btn.dataset.tfilter;
      state.topicPage = 1;
      chipsWrap.querySelectorAll(".chip").forEach((c) => c.classList.toggle("active", c === btn));
      updateTopicsTable();
    });

    updateTopicsTable();
  }

  // Tab 4: Waste & Optimization Advisor (SQLite server-side paging in LIVE mode, paginated in DEMO mode)
  function renderWasteTab(snap) {
    delete els.workspace.dataset.topicsMountKey;
    const s = snap.summary;
    const totalAllRecs = s.recommendationCount ?? (snap.recommendations ? snap.recommendations.length : 0);

    const categories = [
      ["all", `All (${totalAllRecs.toLocaleString()})`],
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
          <div class="filter-chips" id="rec-filter-chips">
            ${categories
              .map(([k, label]) => `<button class="chip ${state.recFilter === k ? "active" : ""}" data-rfilter="${k}" type="button">${label}</button>`)
              .join("")}
          </div>
        </div>

        <div id="rec-list-container" class="rec-list"></div>
        <div id="rec-pagination-bar"></div>
      </div>
    `;

    const listEl = document.getElementById("rec-list-container");
    const pagEl = document.getElementById("rec-pagination-bar");
    const chipsEl = document.getElementById("rec-filter-chips");

    function renderRecsPage(pageSlice, total, page, pageSize, totalPages) {
      const startIdx = (page - 1) * pageSize;
      const endIdx = Math.min(total, startIdx + pageSize);
      listEl.innerHTML = pageSlice.length
        ? pageSlice.map((r) => renderRecCardHtml(r, false)).join("")
        : `<div class="muted" style="text-align:center;padding:24px">No recommendations in this category.</div>`;
      bindRecCardButtons(pageSlice);

      pagEl.innerHTML =
        total > pageSize
          ? `<div class="pagination-bar">
               <span class="mono">Showing ${(startIdx + 1).toLocaleString()}–${endIdx.toLocaleString()} of ${total.toLocaleString()} recommendations</span>
               <div class="pagination-controls">
                 <button id="rec-page-prev" class="btn btn-secondary btn-sm" type="button" ${page <= 1 ? "disabled" : ""}>← Prev</button>
                 <span class="mono">Page ${page} / ${totalPages}</span>
                 <button id="rec-page-next" class="btn btn-secondary btn-sm" type="button" ${page >= totalPages ? "disabled" : ""}>Next →</button>
               </div>
             </div>`
          : "";

      document.getElementById("rec-page-prev")?.addEventListener("click", () => {
        if (state.recPage > 1) { state.recPage--; loadRecs(); }
      });
      document.getElementById("rec-page-next")?.addEventListener("click", () => {
        if (state.recPage < totalPages) { state.recPage++; loadRecs(); }
      });
    }

    async function loadRecs() {
      if (state.mode === "LIVE" && !Array.isArray(snap.recommendations)) {
        listEl.innerHTML = `<div class="muted" style="text-align:center;padding:20px">Loading recommendations…</div>`;
        const params = new URLSearchParams();
        params.set("page", String(state.recPage));
        params.set("pageSize", String(state.recPageSize));
        if (state.recFilter !== "all") params.set("category", state.recFilter);
        try {
          const res = await fetch(`/api/clusters/${encodeURIComponent(s.id)}/recommendations?${params.toString()}`, { cache: "no-store" });
          if (res.ok) {
            const p = await res.json();
            state.recPage = p.page;
            renderRecsPage(p.items, p.total, p.page, p.pageSize, p.totalPages);
          }
        } catch {
          listEl.innerHTML = `<div class="muted" style="text-align:center;padding:20px">Failed loading recommendations.</div>`;
        }
        return;
      }

      const localRecs = snap.recommendations || [];
      const filtered = localRecs.filter((r) => state.recFilter === "all" || r.category === state.recFilter);
      const total = filtered.length;
      const pageSize = state.recPageSize;
      const totalPages = Math.max(1, Math.ceil(total / pageSize));
      if (state.recPage > totalPages) state.recPage = totalPages;
      if (state.recPage < 1) state.recPage = 1;
      const startIdx = (state.recPage - 1) * pageSize;
      renderRecsPage(filtered.slice(startIdx, startIdx + pageSize), total, state.recPage, pageSize, totalPages);
    }

    chipsEl.addEventListener("click", (e) => {
      const btn = e.target.closest("button[data-rfilter]");
      if (!btn) return;
      state.recFilter = btn.dataset.rfilter;
      state.recPage = 1;
      chipsEl.querySelectorAll(".chip").forEach((c) => c.classList.toggle("active", c === btn));
      loadRecs();
    });

    loadRecs();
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

    const lw = formatLastWritten(topic.lastWrittenAt, topic.daysSinceLastWrite);

    openDrawer(
      `TOPIC AUDIT · ${snap.summary.name}`,
      topic.name,
      `
        <div class="kv-grid">
          <div class="kv-box"><div class="kv-box-label">Usage Status</div><div class="kv-box-val">${esc(topic.usageStatus)}</div></div>
          <div class="kv-box"><div class="kv-box-label">Last Written (Max)</div><div class="kv-box-val">${esc(lw.date)} <span class="muted" style="font-size:11px">${esc(lw.age)}</span></div></div>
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
              <tr><th>Part</th><th>Leader</th><th>Replicas</th><th>ISR</th><th>AZ Spread</th><th>Status</th><th>Last Written</th><th>Size</th></tr>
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
                  const partDate = p.lastWrittenAt ? String(p.lastWrittenAt).slice(0, 10) : "Never";
                  return `<tr>
                    <td class="mono">${p.partition}</td>
                    <td class="mono">${p.leaderId ?? "NONE"}</td>
                    <td class="mono">[${p.replicas.join(", ")}]</td>
                    <td class="mono ${p.isUnderReplicated ? "text-crit" : ""}">[${p.isr.join(", ")}]</td>
                    <td class="mono" style="font-size:11px">${p.distinctRacks.map((r) => r.split("-").pop()).join(", ")}</td>
                    <td>${status}</td>
                    <td class="mono" style="font-size:11.5px;white-space:nowrap">${esc(partDate)}</td>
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

  async function openBrokerDrawer(snap, broker) {
    const fileName = `rebalance-disk-broker-${broker.id}.json`;
    const bs = snap.summary.bootstrapServers.split(",")[0];
    let planJson = null;
    let projectedLine = "";

    if (Array.isArray(snap.topics) && snap.topics.length > 0) {
      const plan = window.QuorumLensMock.planDiskRebalance(broker, snap.brokers, snap.topics);
      planJson = plan.json;
      const projectedPct = ((plan.projectedBytesByBroker[broker.id] / Math.max(1, broker.diskCapacityBytes)) * 100).toFixed(1);
      projectedLine = `${projectedPct}% (-${formatBytes(plan.bytesMoved)})`;
    } else if (state.mode === "LIVE") {
      try {
        const res = await fetch(`/api/clusters/${encodeURIComponent(snap.summary.id)}/reassignment-plan?type=disk-balance&brokerId=${broker.id}`, { cache: "no-store" });
        if (res.ok) {
          const data = await res.json();
          planJson = data.planJson;
        }
      } catch {
        planJson = null;
      }
      projectedLine = "Computed from SQLite";
    }

    openDrawer(
      `BROKER DISK INSPECTOR · ${snap.summary.name}`,
      `Broker-${broker.id} (${broker.rack})`,
      `
        <div class="kv-grid">
          <div class="kv-box"><div class="kv-box-label">Disk Used</div><div class="kv-box-val">${formatBytes(broker.diskUsedBytes)} (${broker.diskUsagePct}%)</div></div>
          <div class="kv-box"><div class="kv-box-label">Skew vs Mean</div><div class="kv-box-val">${broker.skewRatioVsMean}x</div></div>
          <div class="kv-box"><div class="kv-box-label">Replicas / Leaders</div><div class="kv-box-val">${broker.partitionCount} / ${broker.leaderCount}</div></div>
          <div class="kv-box"><div class="kv-box-label">Rebalance Plan</div><div class="kv-box-val text-ok">${esc(projectedLine || "Ready")}</div></div>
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

        ${
          planJson
            ? `
          <div class="drawer-section-title">AZ-Safe Disk Rebalance Plan (${esc(fileName)})</div>
          <div class="code-block-wrap">
            <div class="code-block-header">
              <span class="mono">${esc(fileName)}</span>
              <div style="display:flex;gap:6px">
                <button class="btn btn-secondary btn-sm" id="copy-broker-plan" type="button">Copy JSON</button>
                <button class="btn btn-primary btn-sm" id="dl-broker-plan" type="button">Download .json</button>
              </div>
            </div>
            <pre class="code-block">${esc(planJson)}</pre>
          </div>
          <div class="code-block-wrap">
            <div class="code-block-header"><span>Throttled CLI Execution</span></div>
            <pre class="code-block">kafka-reassign-partitions.sh --bootstrap-server ${esc(bs)} --reassignment-json-file ${esc(fileName)} --throttle 50000000 --execute</pre>
          </div>
        `
            : `<div class="muted">No rebalance moves needed for this broker.</div>`
        }
      `
    );

    if (planJson) {
      document.getElementById("copy-broker-plan")?.addEventListener("click", () => copyText(planJson, "Copied disk rebalance JSON"));
      document.getElementById("dl-broker-plan")?.addEventListener("click", () => downloadFile(fileName, planJson));
    }
  }

  // Event Bindings
  els.navFleetBtn.addEventListener("click", () => {
    delete els.workspace.dataset.topicsMountKey;
    state.activeView = "fleet";
    render();
  });

  els.clusterFilterInput.addEventListener("input", (e) => {
    const val = e.target.value;
    if (state.clusterFilterTimer) clearTimeout(state.clusterFilterTimer);
    if (val === "") {
      state.clusterFilter = "";
      renderSidebar();
      if (state.activeView === "fleet") renderFleetView();
      return;
    }
    state.clusterFilterTimer = setTimeout(() => {
      state.clusterFilter = val;
      renderSidebar();
      if (state.activeView === "fleet") renderFleetView();
    }, 150);
  });

  els.clusterTabs.querySelectorAll(".tab").forEach((tab) => {
    tab.addEventListener("click", () => {
      delete els.workspace.dataset.topicsMountKey;
      state.activeTab = tab.dataset.tab;
      render();
    });
  });

  els.inputCostRate.addEventListener("input", () => {
    const val = parseFloat(els.inputCostRate.value);
    if (!isNaN(val) && val > 0) {
      state.costRate = val;
      if (state.mode === "DEMO") {
        rebuildDemoImmediate();
      }
    }
  });

  els.inputHotPct.addEventListener("input", () => {
    state.hotDiskPct = Number(els.inputHotPct.value);
    els.labelHotPct.textContent = state.hotDiskPct;
    if (state.mode === "DEMO") {
      rebuildDemoImmediate();
    }
  });

  els.btnRefresh.addEventListener("click", async () => {
    if (state.mode === "LIVE") {
      if (state.activeView === "fleet") {
        await fetchOverviewFromBackend(true);
      } else {
        await fetchClusterDetailFromBackend(state.activeView, true);
        await fetchOverviewFromBackend(false);
      }
    } else {
      startDemoProgressiveLoad();
    }
    showToast("Refresh started in background");
  });

  els.btnExportReport.addEventListener("click", async () => {
    if (state.activeView === "fleet") {
      downloadFile("quorumlens-fleet-report.json", JSON.stringify(state.overview, null, 2));
      return;
    }
    let payload = state.snapshots[state.activeView];
    if (state.mode === "LIVE") {
      try {
        const res = await fetch(`/api/clusters/${encodeURIComponent(state.activeView)}`, { cache: "no-store" });
        if (res.ok) payload = await res.json();
      } catch {
        // fall back to detail view
      }
    }
    downloadFile(`quorumlens-${state.activeView}.json`, JSON.stringify(payload, null, 2));
  });

  els.drawerClose.addEventListener("click", closeDrawer);
  els.drawerBackdrop.addEventListener("click", closeDrawer);
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") closeDrawer();
  });

  // Boot
  initData();
})();
