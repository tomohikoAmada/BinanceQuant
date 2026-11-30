import "./styles.css";
import {
  getAlignedCapabilities,
  getInitialConfig,
  inspectDataRoot,
  inspectResearchWorkspace,
  isTauriRuntime,
  mcpCallTool,
  pickFolderDialog,
  queryChartWindow,
  rebuildTickIndex,
  runPerfBenchmark1m,
} from "./api";
import { renderReplayCanvas } from "./canvas_chart";
import type {
  AlignedCapabilityManifest,
  ChartWindowResponse,
  ClockMode,
  DataRootInspection,
  PageId,
  PerfBenchmarkReport,
  ResearchWorkspaceInspection,
  TimezoneMode,
  WorkbenchConfig,
} from "./types";
import { formatBytes, formatNsTimestamp } from "./types";

interface AppState {
  cfg: WorkbenchConfig | null;
  caps: AlignedCapabilityManifest | null;
  page: PageId;
  dataRoot: string;
  workspaceRoot: string;
  market: string;
  symbol: string;
  compareSymbol: string;
  clockMode: ClockMode;
  timezone: TimezoneMode;
  offline: boolean;
  dataInsp: DataRootInspection | null;
  wsInsp: ResearchWorkspaceInspection | null;
  chartData: ChartWindowResponse | null;
  compareData: ChartWindowResponse | null;
  hoverIndex: number | null;
  selectedRunId: string | null;
  compareRunIds: [string, string];
  compareOutput: Record<string, unknown> | null;
  artifactPage: Record<string, unknown> | null;
  lastMcpResult: Record<string, unknown> | null;
  perfReport: PerfBenchmarkReport | null;
  showCapModal: boolean;
  capFilter: string;
  selectedEndpointId: string;
  endpointParamsJson: string;
  statusBanner: string;
  playTimer: number | null;
}

const state: AppState = {
  cfg: null,
  caps: null,
  page: "data_catalog",
  dataRoot: "",
  workspaceRoot: "",
  market: "SPOT",
  symbol: "BTCUSDT",
  compareSymbol: "",
  clockMode: "strategy_visible",
  timezone: "UTC",
  offline: true,
  dataInsp: null,
  wsInsp: null,
  chartData: null,
  compareData: null,
  hoverIndex: null,
  selectedRunId: null,
  compareRunIds: ["", ""],
  compareOutput: null,
  artifactPage: null,
  lastMcpResult: null,
  perfReport: null,
  showCapModal: false,
  capFilter: "",
  selectedEndpointId: "spot.exchange_info",
  endpointParamsJson: '{"symbol":"BTCUSDT"}',
  statusBanner: "Ready",
  playTimer: null,
};

function esc(v: unknown): string {
  return String(v ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function statusBadge(st: string): string {
  const u = st.toUpperCase();
  if (u === "OK" || u === "PASSED" || u === "FROZEN" || u === "VERIFIED_READY" || u === "SELECTED") {
    return `<span class="badge badge-ok">● ${esc(st)}</span>`;
  }
  if (u === "BLOCKED" || u === "FAILED" || u === "CONFLICT" || u === "GAP") {
    return `<span class="badge badge-bad">▲ ${esc(st)}</span>`;
  }
  if (u.includes("INSUFFICIENT") || u === "PROXY" || u === "ASSUMED" || u === "NOT_TESTED" || u === "LEGACY") {
    return `<span class="badge badge-warn">◆ ${esc(st)}</span>`;
  }
  return `<span class="badge badge-info">○ ${esc(st)}</span>`;
}

async function refreshAllDirectories(): Promise<void> {
  state.statusBanner = "Scanning Data Root & Research Workspace...";
  render();
  try {
    const [di, wi] = await Promise.all([
      inspectDataRoot(state.dataRoot, state.offline),
      inspectResearchWorkspace(state.workspaceRoot),
    ]);
    state.dataInsp = di;
    state.wsInsp = wi;
    if (!state.selectedRunId && wi.runs.length > 0) {
      state.selectedRunId = String(wi.runs[0].run_id ?? "");
    }
    state.statusBanner = `Loaded data=${di.source_kind} (${di.verified_chunks_total}/${di.indexed_chunks_total} verified), workspace runs=${wi.runs_count}`;
  } catch (err) {
    state.statusBanner = `Inspect error: ${String(err)}`;
  }
  render();
}

async function loadChart(startNs?: string, endNs?: string): Promise<void> {
  try {
    state.chartData = await queryChartWindow(state.workspaceRoot, state.market, state.symbol, startNs, endNs, 480);
    if (state.compareSymbol) {
      state.compareData = await queryChartWindow(state.workspaceRoot, state.market, state.compareSymbol, startNs, endNs, 480);
    } else {
      state.compareData = null;
    }
  } catch (err) {
    state.statusBanner = `Chart query error: ${String(err)}`;
  }
  render();
}

async function runTool(server: "recorder" | "research", toolName: string, args: Record<string, unknown>): Promise<Record<string, unknown> | null> {
  if (!state.cfg) return null;
  if (state.offline && server === "recorder" && toolName === "query_public_endpoint") {
    state.statusBanner = "Blocked: Offline mode forbids online public endpoint calls (set Offline=false or serve cached files).";
    render();
    return null;
  }
  state.statusBanner = `Calling ${server}.${toolName}...`;
  render();
  try {
    const res = await mcpCallTool({
      server,
      cfg: state.cfg,
      dataRoot: state.dataRoot,
      workspaceRoot: state.workspaceRoot,
      toolName,
      arguments: args,
    });
    state.lastMcpResult = { server, tool: toolName, response: res };
    state.statusBanner = `${server}.${toolName} -> ${String(res.status ?? "OK")}`;
    await refreshAllDirectories();
    return res;
  } catch (err) {
    state.lastMcpResult = { server, tool: toolName, error: String(err) };
    state.statusBanner = `Error (${toolName}): ${String(err)}`;
    render();
    return null;
  }
}

function renderDataCatalogPage(): string {
  const d = state.dataInsp;
  if (!d) return `<div class="card">No data directory loaded.</div>`;
  const recCaps = state.caps?.endpoints_catalog ?? [];
  const filteredEps = recCaps
    .filter((ep) => {
      if (!state.capFilter) return true;
      const q = state.capFilter.toLowerCase();
      return ep.endpoint_id.toLowerCase().includes(q) || ep.path.toLowerCase().includes(q) || ep.market.toLowerCase().includes(q);
    })
    .slice(0, 30);

  return `
    <div class="grid-4">
      <div class="kpi-box"><div class="kpi-label">Format / Source</div><div class="kpi-val">${esc(d.source_kind)}</div><div class="kpi-label">${d.manifest_sha_verified ? "SHA Verified" : "Unverified"} · Rev ${esc(d.revision_id ?? "—")}</div></div>
      <div class="kpi-box"><div class="kpi-label">Partitions / Indexed Chunks</div><div class="kpi-val">${d.partitions_total} / ${d.indexed_chunks_total}</div><div class="kpi-label">Denominator 1 (Catalog)</div></div>
      <div class="kpi-box"><div class="kpi-label">On Disk / SHA Verified</div><div class="kpi-val">${d.locally_cached_raw_total} / ${d.verified_chunks_total}</div><div class="kpi-label">Missing: ${d.missing_chunks_total} · Corrupted: ${d.corrupted_chunks_total}</div></div>
      <div class="kpi-box"><div class="kpi-label">Disk Usage (.partial ignored: ${d.partial_files_ignored})</div><div class="kpi-val">${formatBytes(d.disk_usage.recorder_bytes + d.disk_usage.vision_bytes + d.disk_usage.rest_cache_bytes + d.disk_usage.results_bytes)}</div><div class="kpi-label">Offline remote paths blocked: ${d.remote_paths_blocked_offline}</div></div>
    </div>

    <div class="notice-bar">Next Action: ${esc(d.next_action)}</div>

    <div class="grid-2">
      <div class="card">
        <h3>Partitions & Coverage Denominators <span>${statusBadge(d.status)}</span></h3>
        <div class="scroll-table">
          <table>
            <thead><tr><th>Partition</th><th>Market</th><th>Symbol</th><th>Stream</th><th>Indexed</th><th>Cached</th><th>Verified</th><th>Gaps</th><th>Missing</th><th>Layout</th></tr></thead>
            <tbody>
              ${d.partitions.map((p) => `<tr><td>${esc(p.partition_id)}</td><td>${esc(p.market)}</td><td>${esc(p.symbol)}</td><td>${esc(p.stream)}</td><td>${p.indexed_chunks}</td><td>${p.cached_chunks}</td><td>${p.verified_chunks}</td><td>${p.gap_chunks}</td><td>${p.missing_chunks}</td><td>${esc(p.resolution_mode)}</td></tr>`).join("") || `<tr><td colspan="10">No partitions in index</td></tr>`}
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3>Recorder MCP Actions (query_market_overview / manage_local_cache / inspect_datasets)</h3>
        <div class="row-flex" style="margin-bottom:8px;">
          <button class="btn" id="btn-rec-overview">Recorder Overview</button>
          <button class="btn" id="btn-rec-cache-status">Cache Status</button>
          <button class="btn" id="btn-rec-cache-estimate">Estimate Window</button>
          <button class="btn btn-primary" id="btn-rec-prefetch">Bounded Prefetch</button>
          <button class="btn" id="btn-rec-jobs">Download Jobs</button>
          <button class="btn" id="btn-res-inspect">Research inspect_datasets</button>
        </div>
        <div class="scroll-table">
          <table>
            <thead><tr><th>Chunk ID</th><th>Stream</th><th>Bytes</th><th>Gap</th><th>Sidecar</th><th>Status</th></tr></thead>
            <tbody>
              ${d.chunks_sample.slice(0, 40).map((c) => `<tr><td>${esc(c.chunk_id.slice(0, 14))}…</td><td>${esc(c.stream)}</td><td>${formatBytes(c.stored_bytes)}</td><td>${c.gap ? "GAP" : "OK"}</td><td>${c.local_sidecar_exists ? "✓" : "—"}</td><td>${statusBadge(c.status)}</td></tr>`).join("") || `<tr><td colspan="6">No sampled chunks</td></tr>`}
            </tbody>
          </table>
        </div>
      </div>
    </div>

    <div class="card">
      <h3>Recorder 124-Endpoint Capabilities Directory (${recCaps.length} endpoints) <input class="input" id="cap-search" placeholder="Filter endpoint / path / market…" value="${esc(state.capFilter)}" style="width:240px;" /></h3>
      <div class="scroll-table">
        <table>
          <thead><tr><th>Endpoint ID</th><th>Market</th><th>Transport</th><th>Path</th><th>Weight</th><th>Status</th><th>Action</th></tr></thead>
          <tbody>
            ${filteredEps.map((e) => `<tr><td>${esc(e.endpoint_id)}</td><td>${esc(e.market)}</td><td>${esc(e.transport)}</td><td>${esc(e.path)}</td><td>${esc(e.weight)}</td><td>${statusBadge(e.status)}</td><td><button class="btn btn-pick-ep" data-ep="${esc(e.endpoint_id)}">Load Form</button></td></tr>`).join("") || `<tr><td colspan="7">No endpoints matching filter</td></tr>`}
          </tbody>
        </table>
      </div>
    </div>
  `;
}

function renderMarketReplayPage(): string {
  const c = state.chartData;
  const pts = c?.points ?? [];
  const last = pts.length > 0 ? pts[pts.length - 1] : null;
  const firstNs = c?.t0_ns ?? "0";
  const lastNs = c?.t1_ns ?? "0";

  return `
    <div class="card">
      <div class="row-flex" style="justify-content:space-between;">
        <div class="row-flex">
          <button class="btn btn-primary" id="btn-rebuild-idx">Rebuild Index (50k ticks)</button>
          <button class="btn" id="btn-zoom-in">Zoom In (50%)</button>
          <button class="btn" id="btn-zoom-reset">Reset Window</button>
          <button class="btn" id="btn-next-gap">Next GAP</button>
          <button class="btn" id="btn-step-play">${state.playTimer ? "Pause Replay" : "Step / Play"}</button>
          <label class="mono" style="font-size:11px;">Compare Sym:
            <select id="sel-compare-sym">
              <option value="">(none)</option>
              <option value="ETHUSDT" ${state.compareSymbol === "ETHUSDT" ? "selected" : ""}>ETHUSDT</option>
              <option value="SOLUSDT" ${state.compareSymbol === "SOLUSDT" ? "selected" : ""}>SOLUSDT</option>
              <option value="BTCUSDT" ${state.compareSymbol === "BTCUSDT" ? "selected" : ""}>BTCUSDT</option>
            </select>
          </label>
        </div>
        <div class="row-flex">
          <button class="btn btn-primary" id="btn-freeze-window">Freeze Window → Research Dataset</button>
        </div>
      </div>
    </div>

    <div class="grid-2" style="grid-template-columns: minmax(0, 1fr) 320px;">
      <div class="card">
        <h3>Synced Replay Chart · [${formatNsTimestamp(firstNs, state.timezone)} → ${formatNsTimestamp(lastNs, state.timezone)}]</h3>
        <canvas id="replay-canvas" class="replay-canvas"></canvas>
      </div>
      <div class="card">
        <h3>Top-K Book & Derivatives Attribution</h3>
        <div class="kpi-box" style="margin-bottom:8px;">
          <div class="kpi-label">Latest Visible Quote (${esc(state.clockMode)})</div>
          <div class="kpi-val">${last ? `${last.bid.toFixed(2)} / ${last.ask.toFixed(2)}` : "—"}</div>
          <div class="kpi-label">Liquidations: ${statusBadge("采样 Sampled")} · Gaps in view: ${c?.gap_segments.length ?? 0}</div>
        </div>
        <div class="row-flex" style="margin-bottom:8px;">
          <button class="btn" id="btn-q-klines">query_klines</button>
          <button class="btn" id="btn-q-ob">query_orderbook</button>
          <button class="btn" id="btn-q-trades">query_trades_and_liquidations</button>
          <button class="btn" id="btn-q-deriv">query_derivatives_metrics</button>
        </div>
        <div class="card" style="background:#0f1622; padding:8px;">
          <h4>query_public_endpoint (${esc(state.selectedEndpointId)})</h4>
          <input class="input" id="ep-id-input" value="${esc(state.selectedEndpointId)}" style="width:100%; margin-bottom:6px;" />
          <textarea class="input" id="ep-params-input" rows="2" style="width:100%; margin-bottom:6px;">${esc(state.endpointParamsJson)}</textarea>
          <button class="btn" id="btn-q-public">Execute Public Endpoint</button>
        </div>
      </div>
    </div>
  `;
}

function renderResearchWorkspacePage(): string {
  const ws = state.wsInsp;
  if (!ws) return `<div class="card">No research workspace inspected.</div>`;
  const activeId = ws.active_experiment_id;
  const activeExp = ws.experiments.find((e) => String(e.experiment_id) === activeId) ?? ws.experiments[0] ?? null;

  return `
    <div class="grid-3">
      <div class="card">
        <h3>Experiments (${ws.experiments_count}) · Rev ${ws.active_revision}</h3>
        <div class="scroll-table" style="max-height:460px;">
          ${ws.experiments
            .map((e) => {
              const eid = String(e.experiment_id);
              const isAct = eid === activeId;
              return `<div class="kpi-box" style="margin-bottom:6px; border-color:${isAct ? "var(--accent)" : "var(--border)"};">
                <div class="mono" style="font-weight:700;">${esc(eid)} ${isAct ? statusBadge("SELECTED") : ""}</div>
                <div style="font-size:11px; color:var(--muted);">${esc(e.candidate_name ?? e.candidate_id)} · Parent: ${esc(e.parent_experiment_id ?? "root")}</div>
                <div class="row-flex" style="margin-top:4px;">
                  <button class="btn btn-select-exp" data-eid="${esc(eid)}">Select Active (rev=${ws.active_revision})</button>
                </div>
              </div>`;
            })
            .join("") || `<div style="color:var(--muted);">No experiments registered yet.</div>`}
        </div>
      </div>

      <div class="card">
        <h3>Current Research Spec & Validation Gates</h3>
        <div class="row-flex" style="margin-bottom:10px;">
          <button class="btn" id="btn-res-reg">Register Neutral Exp</button>
          <button class="btn" id="btn-res-feat">Export Features</button>
          <button class="btn" id="btn-res-train">Train Walk-Forward Model</button>
          <button class="btn" id="btn-res-val">validate_strategy</button>
          <button class="btn btn-primary" id="btn-res-backtest">Run Nautilus Backtest</button>
        </div>
        <div class="kpi-box" style="margin-bottom:8px;">
          <div class="kpi-label">Scenario Profile & Evidence Labels (scenario-20261130-v1)</div>
          <div class="row-flex" style="margin-top:4px;">
            ${statusBadge("PROXY: light BBO 6ms")} ${statusBadge("ASSUMED: submit/report 20ms")} ${statusBadge("ASSUMED: Spot 10bps / USDM 2-5bps")}
          </div>
        </div>
        <pre class="json-box">${esc(JSON.stringify(activeExp ?? { datasets_in_ws: ws.datasets.map((d) => d.dataset_id) }, null, 2))}</pre>
      </div>

      <div class="card">
        <h3>Job Center (${ws.jobs_count} · Interrupted: ${ws.interrupted_jobs_count})</h3>
        <div class="scroll-table" style="max-height:460px;">
          ${ws.jobs
            .map((j) => {
              const jid = String(j.job_id);
              const jst = String(j.status ?? "unknown");
              return `<div class="kpi-box" style="margin-bottom:6px;">
                <div class="mono">${esc(jid)} ${statusBadge(jst)}</div>
                <div style="font-size:11px; color:var(--muted);">${esc(j.tool_name)} · stage=${esc(j.stage)}</div>
                <div class="row-flex" style="margin-top:4px;">
                  <button class="btn btn-poll-job" data-jid="${esc(jid)}">get_job</button>
                  <button class="btn btn-danger btn-cancel-job" data-jid="${esc(jid)}">cancel_job</button>
                </div>
              </div>`;
            })
            .join("") || `<div style="color:var(--muted);">No jobs recorded yet.</div>`}
        </div>
      </div>
    </div>
  `;
}

function renderHistoryComparePage(): string {
  const ws = state.wsInsp;
  const runs = ws?.runs ?? [];
  const selected = runs.find((r) => String(r.run_id) === state.selectedRunId) ?? runs[0] ?? null;
  const perf = state.perfReport;

  return `
    <div class="card">
      <div class="row-flex" style="justify-content:space-between;">
        <div class="row-flex">
          <button class="btn btn-primary" id="btn-perf-1m">Benchmark 1,000,000 Ticks (Cold Index + 20 Zooms)</button>
          ${perf ? `<span>${statusBadge(perf.within_budget ? "PASSED" : "WARN")} Cold=${perf.cold_index_ms.toFixed(1)}ms (&lt;=3000ms) | Zoom p95=${perf.zoom_p95_ms.toFixed(1)}ms (&lt;=300ms)</span>` : `<span style="color:var(--muted);">Target budget: cold &lt;=3s, zoom p95 &lt;=300ms on 1M rows</span>`}
        </div>
        <div class="row-flex">
          <button class="btn" id="btn-compare-runs">Compare Selected Two Runs</button>
        </div>
      </div>
    </div>

    <div class="grid-2">
      <div class="card">
        <h3>Runs History (${runs.length})</h3>
        <div class="scroll-table">
          <table>
            <thead><tr><th>Run ID</th><th>Engine</th><th>Market/Sym</th><th>Status</th><th>Trades</th><th>PnL USDT</th><th>Actions</th></tr></thead>
            <tbody>
              ${runs
                .map((r) => {
                  const rid = String(r.run_id);
                  const m = (r.metrics ?? {}) as Record<string, unknown>;
                  return `<tr>
                    <td>${esc(rid)}</td>
                    <td>${esc(r.engine ?? "nautilus")}</td>
                    <td>${esc(r.market)}/${esc(r.symbol)}</td>
                    <td>${statusBadge(String(r.status ?? "OK"))}</td>
                    <td>${esc(m.trades_count ?? "—")}</td>
                    <td>${esc(m.pnl_usdt ?? "—")}</td>
                    <td>
                      <button class="btn btn-view-run" data-rid="${esc(rid)}">Inspect</button>
                      <button class="btn btn-set-cmp-a" data-rid="${esc(rid)}">A</button>
                      <button class="btn btn-set-cmp-b" data-rid="${esc(rid)}">B</button>
                    </td>
                  </tr>`;
                })
                .join("") || `<tr><td colspan="7">No runs found in workspace.</td></tr>`}
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3>Run Detail & Artifact Pagination (${esc(selected?.run_id ?? "none")})</h3>
        <div class="row-flex" style="margin-bottom:8px;">
          <button class="btn btn-read-art" data-kind="decisions">decisions.parquet</button>
          <button class="btn btn-read-art" data-kind="orders">orders.parquet</button>
          <button class="btn btn-read-art" data-kind="fills">fills.parquet</button>
          <button class="btn btn-read-art" data-kind="ledger">ledger.parquet</button>
          <button class="btn btn-read-art" data-kind="metrics">metrics.json</button>
        </div>
        <pre class="json-box">${esc(JSON.stringify(state.artifactPage ?? state.compareOutput ?? selected ?? {}, null, 2))}</pre>
      </div>
    </div>
  `;
}

function renderCapModal(): string {
  if (!state.showCapModal || !state.caps) return "";
  return `
    <div style="position:fixed; inset:0; background:rgba(0,0,0,0.75); z-index:50; display:flex; align-items:center; justify-content:center; padding:24px;">
      <div class="card" style="width:920px; max-height:86vh; display:flex; flex-direction:column;">
        <h3>Dual-MCP Capability Alignment Matrix (${state.caps.total_tools_aligned} tools · ${state.caps.recorder_endpoints_count} endpoints · digest=${esc(state.caps.aligned_digest.slice(0, 12))})
          <button class="btn" id="btn-close-caps">Close</button>
        </h3>
        <div class="scroll-table" style="max-height:70vh;">
          <table>
            <thead><tr><th>Server</th><th>Tool</th><th>Page</th><th>UI Entrypoint</th><th>Modes</th></tr></thead>
            <tbody>
              ${state.caps.tools.map((t) => `<tr><td>${esc(t.server)}</td><td>${esc(t.tool)}</td><td>${esc(t.page)}</td><td>${esc(t.ui_entrypoint)}</td><td>${esc(t.execution_modes.join(", "))}</td></tr>`).join("")}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  `;
}

function render(): void {
  const rootEl = document.getElementById("app");
  if (!rootEl) return;

  const pageHtml =
    state.page === "data_catalog"
      ? renderDataCatalogPage()
      : state.page === "market_replay"
      ? renderMarketReplayPage()
      : state.page === "research_workspace"
      ? renderResearchWorkspacePage()
      : renderHistoryComparePage();

  rootEl.innerHTML = `
    <div class="app-shell">
      <div class="topbar">
        <span class="brand">BinanceResearchWorkbench</span>
        <span class="badge badge-neutral">${isTauriRuntime() ? "Tauri Desktop" : "Web Preview"}</span>
        <label class="mono" style="font-size:11px;">Data Root: <input class="input" id="inp-data-root" value="${esc(state.dataRoot)}" style="width:200px;" /></label>
        <button class="btn" id="btn-pick-data">Browse</button>
        <label class="mono" style="font-size:11px;">Workspace: <input class="input" id="inp-ws-root" value="${esc(state.workspaceRoot)}" style="width:200px;" /></label>
        <button class="btn" id="btn-pick-ws">Browse</button>
        <select id="sel-market">
          <option value="SPOT" ${state.market === "SPOT" ? "selected" : ""}>SPOT</option>
          <option value="USD_M_PERPETUAL" ${state.market === "USD_M_PERPETUAL" ? "selected" : ""}>USD-M</option>
        </select>
        <input class="input" id="inp-symbol" value="${esc(state.symbol)}" style="width:92px;" />
        <button class="btn" id="btn-toggle-clock">${state.clockMode === "strategy_visible" ? "Visible Clock" : "Exchange Clock"}</button>
        <button class="btn" id="btn-toggle-tz">${state.timezone}</button>
        <button class="btn" id="btn-toggle-offline">${state.offline ? "Offline Only" : "Online Allowed"}</button>
        <button class="btn" id="btn-refresh">Refresh</button>
        <button class="btn" id="btn-open-caps">Capabilities (${state.caps?.total_tools_aligned ?? 23})</button>
      </div>

      <div class="nav-tabs">
        <button class="nav-tab ${state.page === "data_catalog" ? "active" : ""}" data-page="data_catalog">1. 数据与下载 Data & Cache</button>
        <button class="nav-tab ${state.page === "market_replay" ? "active" : ""}" data-page="market_replay">2. 行情回放 Replay</button>
        <button class="nav-tab ${state.page === "research_workspace" ? "active" : ""}" data-page="research_workspace">3. 当前研究与作业 Research</button>
        <button class="nav-tab ${state.page === "history_compare" ? "active" : ""}" data-page="history_compare">4. 历史与对比 History & Diff</button>
      </div>

      <div class="workspace-body">
        <div class="notice-bar mono">${esc(state.statusBanner)}</div>
        ${pageHtml}
        ${state.lastMcpResult ? `<div class="card"><h4>Last MCP Tool Response</h4><pre class="json-box">${esc(JSON.stringify(state.lastMcpResult, null, 2))}</pre></div>` : ""}
      </div>
      ${renderCapModal()}
    </div>
  `;

  bindEvents();
  const canvas = document.getElementById("replay-canvas") as HTMLCanvasElement | null;
  if (canvas && state.chartData) {
    renderReplayCanvas(canvas, {
      data: state.chartData,
      clockMode: state.clockMode,
      timezone: state.timezone,
      hoverIndex: state.hoverIndex,
      compareData: state.compareData,
    });
  }
}

function bindEvents(): void {
  document.querySelectorAll<HTMLElement>(".nav-tab").forEach((el) => {
    el.onclick = () => {
      state.page = (el.dataset.page as PageId) || "data_catalog";
      render();
      if (state.page === "market_replay" && !state.chartData) {
        void loadChart();
      }
    };
  });

  const inpData = document.getElementById("inp-data-root") as HTMLInputElement | null;
  if (inpData) inpData.onchange = () => { state.dataRoot = inpData.value; };
  const inpWs = document.getElementById("inp-ws-root") as HTMLInputElement | null;
  if (inpWs) inpWs.onchange = () => { state.workspaceRoot = inpWs.value; };
  const selMkt = document.getElementById("sel-market") as HTMLSelectElement | null;
  if (selMkt) selMkt.onchange = () => { state.market = selMkt.value; };
  const inpSym = document.getElementById("inp-symbol") as HTMLInputElement | null;
  if (inpSym) inpSym.onchange = () => { state.symbol = inpSym.value.toUpperCase(); };

  document.getElementById("btn-pick-data")?.addEventListener("click", async () => {
    const chosen = await pickFolderDialog("Select Recorder / BINANCE_MCP_DATA_DIR", state.dataRoot);
    if (chosen) {
      state.dataRoot = chosen;
      await refreshAllDirectories();
    }
  });
  document.getElementById("btn-pick-ws")?.addEventListener("click", async () => {
    const chosen = await pickFolderDialog("Select Research Workspace Root", state.workspaceRoot);
    if (chosen) {
      state.workspaceRoot = chosen;
      await refreshAllDirectories();
    }
  });
  document.getElementById("btn-toggle-clock")?.addEventListener("click", () => {
    state.clockMode = state.clockMode === "strategy_visible" ? "exchange_diagnostic" : "strategy_visible";
    render();
  });
  document.getElementById("btn-toggle-tz")?.addEventListener("click", () => {
    state.timezone = state.timezone === "UTC" ? "Local" : "UTC";
    render();
  });
  document.getElementById("btn-toggle-offline")?.addEventListener("click", () => {
    state.offline = !state.offline;
    void refreshAllDirectories();
  });
  document.getElementById("btn-refresh")?.addEventListener("click", () => void refreshAllDirectories());
  document.getElementById("btn-open-caps")?.addEventListener("click", () => { state.showCapModal = true; render(); });
  document.getElementById("btn-close-caps")?.addEventListener("click", () => { state.showCapModal = false; render(); });

  const capSearch = document.getElementById("cap-search") as HTMLInputElement | null;
  if (capSearch) {
    capSearch.oninput = () => {
      state.capFilter = capSearch.value;
      render();
      (document.getElementById("cap-search") as HTMLInputElement | null)?.focus();
    };
  }
  document.querySelectorAll<HTMLElement>(".btn-pick-ep").forEach((el) => {
    el.onclick = () => {
      state.selectedEndpointId = el.dataset.ep || "spot.exchange_info";
      state.page = "market_replay";
      render();
    };
  });

  // Page 1 Recorder & Research inspection actions
  document.getElementById("btn-rec-overview")?.addEventListener("click", () =>
    void runTool("recorder", "query_market_overview", { action: "overview", market: state.market === "SPOT" ? "spot" : "usdm", offline: state.offline }),
  );
  document.getElementById("btn-rec-cache-status")?.addEventListener("click", () =>
    void runTool("recorder", "manage_local_cache", { action: "status", offline: state.offline }),
  );
  document.getElementById("btn-rec-cache-estimate")?.addEventListener("click", () =>
    void runTool("recorder", "manage_local_cache", { action: "estimate", market: state.market === "SPOT" ? "spot" : "usdm", symbols: [state.symbol], offline: state.offline }),
  );
  document.getElementById("btn-rec-prefetch")?.addEventListener("click", () =>
    void runTool("recorder", "manage_local_cache", { action: "prefetch", market: state.market === "SPOT" ? "spot" : "usdm", symbols: [state.symbol], offline: state.offline }),
  );
  document.getElementById("btn-rec-jobs")?.addEventListener("click", () =>
    void runTool("recorder", "manage_local_cache", { action: "jobs", offline: state.offline }),
  );
  document.getElementById("btn-res-inspect")?.addEventListener("click", () =>
    void runTool("research", "inspect_datasets", { market: state.market, symbols: [state.symbol] }),
  );

  // Page 2 Chart & Replay controls
  document.getElementById("btn-rebuild-idx")?.addEventListener("click", async () => {
    await rebuildTickIndex(state.workspaceRoot, state.market, state.symbol, 50_000);
    await loadChart();
  });
  document.getElementById("btn-zoom-reset")?.addEventListener("click", () => void loadChart());
  document.getElementById("btn-zoom-in")?.addEventListener("click", () => {
    if (!state.chartData) return;
    const t0 = BigInt(state.chartData.t0_ns);
    const t1 = BigInt(state.chartData.t1_ns);
    const span = t1 - t0;
    if (span <= 1_000_000_000n) return;
    const lo = t0 + span / 4n;
    const hi = t1 - span / 4n;
    void loadChart(lo.toString(), hi.toString());
  });
  document.getElementById("btn-next-gap")?.addEventListener("click", () => {
    const gap = state.chartData?.gap_segments?.[0];
    if (gap) {
      const mid = (BigInt(gap[0]) + BigInt(gap[1])) / 2n;
      const halfWin = 5_000_000_000n;
      void loadChart((mid - halfWin).toString(), (mid + halfWin).toString());
    }
  });
  document.getElementById("btn-step-play")?.addEventListener("click", () => {
    if (state.playTimer) {
      window.clearInterval(state.playTimer);
      state.playTimer = null;
      render();
      return;
    }
    const pts = state.chartData?.points ?? [];
    if (!pts.length) return;
    let cur = state.hoverIndex ?? 0;
    state.playTimer = window.setInterval(() => {
      cur = (cur + 1) % pts.length;
      state.hoverIndex = cur;
      const cv = document.getElementById("replay-canvas") as HTMLCanvasElement | null;
      if (cv && state.chartData) {
        renderReplayCanvas(cv, { data: state.chartData, clockMode: state.clockMode, timezone: state.timezone, hoverIndex: cur, compareData: state.compareData });
      }
    }, 120);
    render();
  });
  const selCmpSym = document.getElementById("sel-compare-sym") as HTMLSelectElement | null;
  if (selCmpSym) {
    selCmpSym.onchange = () => {
      state.compareSymbol = selCmpSym.value;
      void loadChart();
    };
  }
  const canvas = document.getElementById("replay-canvas") as HTMLCanvasElement | null;
  if (canvas && state.chartData) {
    canvas.onmousemove = (ev) => {
      const rect = canvas.getBoundingClientRect();
      const relX = (ev.clientX - rect.left - 68) / Math.max(1, rect.width - 84);
      const pts = state.chartData?.points ?? [];
      if (pts.length > 0 && relX >= 0 && relX <= 1) {
        state.hoverIndex = Math.round(relX * (pts.length - 1));
        renderReplayCanvas(canvas, { data: state.chartData!, clockMode: state.clockMode, timezone: state.timezone, hoverIndex: state.hoverIndex, compareData: state.compareData });
      }
    };
  }
  document.getElementById("btn-freeze-window")?.addEventListener("click", () =>
    void runTool("research", "freeze_dataset", { market: state.market, symbols: [state.symbol] }),
  );
  document.getElementById("btn-q-klines")?.addEventListener("click", () =>
    void runTool("recorder", "query_klines", { market: state.market === "SPOT" ? "spot" : "usdm", symbol: state.symbol, interval: "1m", offline: state.offline }),
  );
  document.getElementById("btn-q-ob")?.addEventListener("click", () =>
    void runTool("recorder", "query_orderbook", { market: state.market === "SPOT" ? "spot" : "usdm", symbol: state.symbol, depth_levels: 5, offline: state.offline }),
  );
  document.getElementById("btn-q-trades")?.addEventListener("click", () =>
    void runTool("recorder", "query_trades_and_liquidations", { market: state.market === "SPOT" ? "spot" : "usdm", symbol: state.symbol, record_kind: "all", offline: state.offline }),
  );
  document.getElementById("btn-q-deriv")?.addEventListener("click", () =>
    void runTool("recorder", "query_derivatives_metrics", { market: "usdm", symbol: state.symbol, metric: "all", offline: state.offline }),
  );
  document.getElementById("btn-q-public")?.addEventListener("click", () => {
    const epInput = (document.getElementById("ep-id-input") as HTMLInputElement | null)?.value ?? state.selectedEndpointId;
    const rawParams = (document.getElementById("ep-params-input") as HTMLTextAreaElement | null)?.value ?? "{}";
    state.selectedEndpointId = epInput;
    state.endpointParamsJson = rawParams;
    let parsed: Record<string, string> = {};
    try { parsed = JSON.parse(rawParams); } catch { /* ignore */ }
    void runTool("recorder", "query_public_endpoint", { endpoint_id: epInput, params: parsed, offline: state.offline });
  });

  // Page 3 Research actions
  document.querySelectorAll<HTMLElement>(".btn-select-exp").forEach((el) => {
    el.onclick = () => void runTool("research", "select_experiment", { experiment_id: el.dataset.eid, expected_revision: state.wsInsp?.active_revision ?? 0 });
  });
  document.querySelectorAll<HTMLElement>(".btn-poll-job").forEach((el) => {
    el.onclick = () => void runTool("research", "get_job", { job_id: el.dataset.jid });
  });
  document.querySelectorAll<HTMLElement>(".btn-cancel-job").forEach((el) => {
    el.onclick = () => void runTool("research", "cancel_job", { job_id: el.dataset.jid });
  });
  document.getElementById("btn-res-reg")?.addEventListener("click", () =>
    void runTool("research", "register_experiment", { hypothesis: "Workbench neutral BBO imbalance candidate", candidate_name: "neutral_bbo_imbalance_v1", market: state.market, symbols: [state.symbol] }),
  );
  document.getElementById("btn-res-feat")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets?.[0]?.dataset_id ?? "");
    if (dsId) void runTool("research", "export_features", { dataset_id: dsId });
  });
  document.getElementById("btn-res-train")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets?.[0]?.dataset_id ?? "");
    const expId = state.wsInsp?.active_experiment_id ?? String(state.wsInsp?.experiments?.[0]?.experiment_id ?? "");
    if (dsId && expId) void runTool("research", "train_model", { dataset_id: dsId, experiment_id: expId });
  });
  document.getElementById("btn-res-val")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets?.[0]?.dataset_id ?? "");
    const expId = state.wsInsp?.active_experiment_id ?? String(state.wsInsp?.experiments?.[0]?.experiment_id ?? "");
    if (dsId) void runTool("research", "validate_strategy", { dataset_id: dsId, experiment_id: expId || undefined });
  });
  document.getElementById("btn-res-backtest")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets?.[0]?.dataset_id ?? "");
    const expId = state.wsInsp?.active_experiment_id ?? String(state.wsInsp?.experiments?.[0]?.experiment_id ?? "");
    if (dsId) void runTool("research", "run_backtest", { dataset_id: dsId, experiment_id: expId || undefined, sensitivity_sweep: true });
  });

  // Page 4 History & Compare + 1M Benchmark
  document.getElementById("btn-perf-1m")?.addEventListener("click", async () => {
    state.statusBanner = "Running 1,000,000-row cold SQLite index + 20x zoom benchmark...";
    render();
    state.perfReport = await runPerfBenchmark1m(state.workspaceRoot);
    state.statusBanner = `1M benchmark: cold=${state.perfReport.cold_index_ms.toFixed(1)}ms, zoom p95=${state.perfReport.zoom_p95_ms.toFixed(1)}ms (${state.perfReport.within_budget ? "WITHIN BUDGET" : "OVER BUDGET"})`;
    render();
  });
  document.querySelectorAll<HTMLElement>(".btn-view-run").forEach((el) => {
    el.onclick = () => {
      state.selectedRunId = el.dataset.rid || null;
      if (state.selectedRunId) void runTool("research", "get_run", { run_id: state.selectedRunId });
      else render();
    };
  });
  document.querySelectorAll<HTMLElement>(".btn-set-cmp-a").forEach((el) => {
    el.onclick = () => { state.compareRunIds[0] = el.dataset.rid || ""; state.statusBanner = `Compare A = ${state.compareRunIds[0]}`; render(); };
  });
  document.querySelectorAll<HTMLElement>(".btn-set-cmp-b").forEach((el) => {
    el.onclick = () => { state.compareRunIds[1] = el.dataset.rid || ""; state.statusBanner = `Compare B = ${state.compareRunIds[1]}`; render(); };
  });
  document.getElementById("btn-compare-runs")?.addEventListener("click", async () => {
    if (state.compareRunIds[0] && state.compareRunIds[1]) {
      const res = await runTool("research", "compare_runs", { run_ids: state.compareRunIds });
      if (res) { state.compareOutput = res; state.artifactPage = null; render(); }
    }
  });
  document.querySelectorAll<HTMLElement>(".btn-read-art").forEach((el) => {
    el.onclick = async () => {
      if (!state.selectedRunId) return;
      const res = await runTool("research", "read_artifact", { run_id: state.selectedRunId, kind: el.dataset.kind || "fills", limit: 30 });
      if (res) { state.artifactPage = res; render(); }
    };
  });
}

async function boot(): Promise<void> {
  const [cfg, caps] = await Promise.all([getInitialConfig(), getAlignedCapabilities()]);
  state.cfg = cfg;
  state.caps = caps;
  state.dataRoot = cfg.default_data_root;
  state.workspaceRoot = cfg.default_workspace_root;
  await refreshAllDirectories();
}

void boot();
