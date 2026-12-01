import "./styles.css";
import {
  diagnoseToolchain,
  getAlignedCapabilities,
  getInitialConfig,
  importLocalBrowserFiles,
  importRealFilesToIndex,
  inspectDataRoot,
  inspectIndexInventory,
  inspectResearchWorkspace,
  isTauriRuntime,
  listBenchmarkSuites,
  mcpCallTool,
  pickFilesDialog,
  pickFolderDialog,
  queryChartWindow,
  queryL2Frames,
  queryRecentTrades,
  queryTradeKlines,
  runIsolatedBenchmark,
} from "./api";
import { renderReplayCanvas } from "./canvas_chart";
import { ZH, zhLayer, zhStatus } from "./i18n";
import type {
  AlignedCapabilityManifest,
  BenchmarkReport,
  ChartWindowResponse,
  ClockMode,
  DataRootInspection,
  IndexInventory,
  L2FrameRecord,
  L2FramesResponse,
  PageId,
  RecentTradeRecord,
  ReplayTrackMode,
  ResearchWorkspaceInspection,
  SuiteCatalogEntry,
  TimezoneMode,
  ToolchainDiagnostics,
  TradeKlinesResponse,
  WorkbenchConfig,
} from "./types";
import { formatBytes, formatNsShortTime, formatNsTimestamp } from "./types";

interface DepthSelectionDetail {
  side: "ask" | "bid";
  level: number;
  price: number;
  qty: number;
  cumQty: number;
  notional: number;
}

interface AppState {
  cfg: WorkbenchConfig | null;
  caps: AlignedCapabilityManifest | null;
  page: PageId;
  sessionVersion: number;
  dataRoot: string;
  workspaceRoot: string;
  market: string;
  symbol: string;
  compareSymbol: string;
  trackMode: ReplayTrackMode;
  clockMode: ClockMode;
  timezone: TimezoneMode;
  offline: boolean;
  dataInsp: DataRootInspection | null;
  wsInsp: ResearchWorkspaceInspection | null;
  inventory: IndexInventory | null;
  // Replay data (full timeline for current window + prefix cursor T)
  quoteData: ChartWindowResponse | null;
  compareData: ChartWindowResponse | null;
  klineData: TradeKlinesResponse | null;
  l2Data: L2FramesResponse | null;
  recentTrades: RecentTradeRecord[];
  hoverXRatio: number | null;
  // Playback transport state
  timelineStepsNs: string[];
  cursorIndex: number;
  isPlaying: boolean;
  speedMultiplier: number;
  playTimer: number | null;
  selectedDepthRow: DepthSelectionDetail | null;
  freezeConfirmOpen: boolean;
  // Research & History state
  selectedRunId: string | null;
  compareRunIds: [string, string];
  compareOutput: Record<string, unknown> | null;
  artifactPage: Record<string, unknown> | null;
  lastMcpResult: Record<string, unknown> | null;
  // Separate status channels (scan banner NEVER overwrites action errors/feedback!)
  scanStatus: string;
  actionFeedback: { level: "ok" | "warn" | "err"; message: string } | null;
  // Modals (Capabilities, Isolated Benchmark Tool, Toolchain Diagnostics)
  showCapModal: boolean;
  showBenchModal: boolean;
  showDiagModal: boolean;
  capFilter: string;
  benchSuites: SuiteCatalogEntry[];
  benchReport: BenchmarkReport | null;
  benchRunning: boolean;
  diagReport: ToolchainDiagnostics | null;
  selectedEndpointId: string;
  endpointParamsJson: string;
}

const state: AppState = {
  cfg: null,
  caps: null,
  page: "data_catalog",
  sessionVersion: 1,
  dataRoot: "",
  workspaceRoot: "",
  market: "USD_M",
  symbol: "BTCUSDT",
  compareSymbol: "",
  trackMode: "l2_orderbook",
  clockMode: "strategy_visible",
  timezone: "UTC",
  offline: true,
  dataInsp: null,
  wsInsp: null,
  inventory: null,
  quoteData: null,
  compareData: null,
  klineData: null,
  l2Data: null,
  recentTrades: [],
  hoverXRatio: null,
  timelineStepsNs: [],
  cursorIndex: 0,
  isPlaying: false,
  speedMultiplier: 1,
  playTimer: null,
  selectedDepthRow: null,
  freezeConfirmOpen: false,
  selectedRunId: null,
  compareRunIds: ["", ""],
  compareOutput: null,
  artifactPage: null,
  lastMcpResult: null,
  scanStatus: "就绪",
  actionFeedback: null,
  showCapModal: false,
  showBenchModal: false,
  showDiagModal: false,
  capFilter: "",
  benchSuites: [],
  benchReport: null,
  benchRunning: false,
  diagReport: null,
  selectedEndpointId: "spot.exchange_info",
  endpointParamsJson: '{"symbol":"BTCUSDT"}',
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
  const label = zhStatus(st);
  if (["OK", "PASSED", "FROZEN", "VERIFIED_READY", "SELECTED", "LIVE"].includes(u)) {
    return `<span class="badge badge-ok">● ${esc(label)}</span>`;
  }
  if (["BLOCKED", "FAILED", "CONFLICT", "GAP", "CORRUPTED", "LEGACY_REBUILD_REQUIRED"].includes(u)) {
    return `<span class="badge badge-bad">▲ ${esc(label)}</span>`;
  }
  if (u.includes("INSUFFICIENT") || ["DEGRADED", "PROXY", "ASSUMED", "NOT_EVALUATED", "NOT_TESTED", "MISSING"].includes(u)) {
    return `<span class="badge badge-warn">◆ ${esc(label)}</span>`;
  }
  return `<span class="badge badge-info">○ ${esc(label)}</span>`;
}

function setActionFeedback(level: "ok" | "warn" | "err", message: string): void {
  state.actionFeedback = { level, message };
}

function stopPlayback(): void {
  if (state.playTimer !== null) {
    window.clearInterval(state.playTimer);
    state.playTimer = null;
  }
  state.isPlaying = false;
}

function bumpSessionAndClearStale(): number {
  stopPlayback();
  state.sessionVersion += 1;
  state.quoteData = null;
  state.compareData = null;
  state.klineData = null;
  state.l2Data = null;
  state.recentTrades = [];
  state.timelineStepsNs = [];
  state.cursorIndex = 0;
  state.hoverXRatio = null;
  state.selectedDepthRow = null;
  return state.sessionVersion;
}

function currentCutoffNs(): string | null {
  if (!state.timelineStepsNs.length) return null;
  const idx = Math.max(0, Math.min(state.cursorIndex, state.timelineStepsNs.length - 1));
  return state.timelineStepsNs[idx] ?? null;
}

function activeL2Frame(): L2FrameRecord | null {
  const frames = state.l2Data?.frames ?? [];
  if (!frames.length) return null;
  const cut = currentCutoffNs();
  if (!cut) return frames[frames.length - 1];
  const cutBig = BigInt(cut);
  let chosen: L2FrameRecord | null = null;
  for (const f of frames) {
    const fTs = BigInt(state.clockMode === "exchange_diagnostic" ? f.exch_ts_ns : f.ts_ns);
    if (fTs <= cutBig) chosen = f;
    else break;
  }
  return chosen ?? frames[0];
}

function rebuildTimelineSteps(): void {
  const stepSet = new Set<string>();
  if (state.trackMode === "l2_orderbook" && state.l2Data?.frames.length) {
    for (const f of state.l2Data.frames) {
      stepSet.add(state.clockMode === "exchange_diagnostic" ? f.exch_ts_ns : f.ts_ns);
    }
  } else if (state.trackMode === "trade_klines" && state.klineData?.bars.length) {
    for (const b of state.klineData.bars) {
      stepSet.add(b.open_ts_ns);
    }
  } else if (state.quoteData?.points.length) {
    for (const p of state.quoteData.points) {
      stepSet.add(p.ts_ns);
    }
  } else if (state.l2Data?.frames.length) {
    for (const f of state.l2Data.frames) {
      stepSet.add(state.clockMode === "exchange_diagnostic" ? f.exch_ts_ns : f.ts_ns);
    }
  }
  state.timelineStepsNs = Array.from(stepSet).sort((a, b) => {
    const ba = BigInt(a);
    const bb = BigInt(b);
    return ba < bb ? -1 : ba > bb ? 1 : 0;
  });
  state.cursorIndex = Math.max(0, state.timelineStepsNs.length - 1);
}

async function refreshRecentTradesAtCursor(ver: number): Promise<void> {
  const revId = state.dataInsp?.revision_id ?? null;
  const cut = currentCutoffNs();
  try {
    const res = await queryRecentTrades({
      dataRoot: state.dataRoot,
      revisionId: revId,
      market: state.market,
      symbol: state.symbol,
      clockMode: state.clockMode,
      visibleCutoffNs: cut,
      limit: 24,
    });
    if (ver !== state.sessionVersion) return;
    state.recentTrades = res.trades;
  } catch {
    if (ver !== state.sessionVersion) return;
    state.recentTrades = [];
  }
}

async function refreshAllDirectories(): Promise<void> {
  const ver = state.sessionVersion;
  state.scanStatus = "正在扫描本地行情目录与研究目录…";
  render();
  try {
    const [di, wi] = await Promise.all([
      inspectDataRoot(state.dataRoot, state.offline),
      inspectResearchWorkspace(state.workspaceRoot),
    ]);
    if (ver !== state.sessionVersion) return;
    state.dataInsp = di;
    state.wsInsp = wi;
    state.inventory = await inspectIndexInventory(state.dataRoot, di.revision_id);
    if (ver !== state.sessionVersion) return;
    if (state.inventory.markets.length && !state.inventory.markets.includes(state.market)) {
      state.market = state.inventory.markets[0];
    }
    if (state.inventory.symbols.length && !state.inventory.symbols.includes(state.symbol)) {
      state.symbol = state.inventory.symbols[0];
    }
    if (!state.selectedRunId && wi.runs.length > 0) {
      state.selectedRunId = String(wi.runs[0].run_id ?? "");
    }
    state.scanStatus = `目录扫描完成：${di.source_kind} · 已校验分块 ${di.verified_chunks_total}/${di.indexed_chunks_total} · 导出文件 ${di.exported_files.length} · 回测运行 ${wi.runs_count}`;
  } catch (err) {
    if (ver !== state.sessionVersion) return;
    state.scanStatus = `目录扫描失败：${String(err)}`;
  }
  render();
}

async function loadReplayData(preserveCursor = false): Promise<void> {
  const ver = state.sessionVersion;
  const revId = state.dataInsp?.revision_id ?? null;
  try {
    const [qd, kd, l2d, cmp] = await Promise.all([
      queryChartWindow({
        dataRoot: state.dataRoot,
        revisionId: revId,
        market: state.market,
        symbol: state.symbol,
        maxBuckets: 480,
        clockMode: state.clockMode,
      }),
      queryTradeKlines({
        dataRoot: state.dataRoot,
        revisionId: revId,
        market: state.market,
        symbol: state.symbol,
        intervalNs: "60000000000",
        clockMode: state.clockMode,
      }),
      queryL2Frames({
        dataRoot: state.dataRoot,
        revisionId: revId,
        market: state.market,
        symbol: state.symbol,
        clockMode: state.clockMode,
        limit: 2000,
      }),
      state.compareSymbol
        ? queryChartWindow({
            dataRoot: state.dataRoot,
            revisionId: revId,
            market: state.market,
            symbol: state.compareSymbol,
            maxBuckets: 480,
            clockMode: state.clockMode,
          })
        : Promise.resolve(null),
    ]);
    if (ver !== state.sessionVersion) return;
    state.quoteData = qd;
    state.klineData = kd;
    state.l2Data = l2d;
    state.compareData = cmp;

    // Auto-select the best available track when current mode has no rows
    if (!preserveCursor) {
      if (state.trackMode === "l2_orderbook" && !l2d.frames.length && kd.bars.length) {
        state.trackMode = "trade_klines";
      } else if (state.trackMode === "trade_klines" && !kd.bars.length && l2d.frames.length) {
        state.trackMode = "l2_orderbook";
      }
      rebuildTimelineSteps();
    }
    await refreshRecentTradesAtCursor(ver);
    if (ver !== state.sessionVersion) return;
  } catch (err) {
    if (ver !== state.sessionVersion) return;
    setActionFeedback("err", `行情查询失败：${String(err)}`);
  }
  render();
}

async function runTool(
  server: "recorder" | "research",
  toolName: string,
  args: Record<string, unknown>,
): Promise<Record<string, unknown> | null> {
  if (!state.cfg) return null;
  if (state.offline && server === "recorder" && toolName === "query_public_endpoint") {
    setActionFeedback("err", "已阻断：当前为离线模式，禁止调用在线公开接口（请关闭离线模式后重试）。");
    render();
    return null;
  }
  setActionFeedback("warn", `正在调用 ${server}.${toolName}…`);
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
    const st = String(res.status ?? "OK").toUpperCase();
    if (st === "BLOCKED" || st === "CONFLICT" || st === "FAILED") {
      setActionFeedback("err", `${server}.${toolName} 返回 ${zhStatus(st)}：${String(res.error ?? res.reason ?? res.next_action ?? "")}`);
    } else {
      setActionFeedback("ok", `${server}.${toolName} 执行完成（${zhStatus(st)}）`);
    }
    await refreshAllDirectories();
    return res;
  } catch (err) {
    state.lastMcpResult = { server, tool: toolName, error: String(err) };
    setActionFeedback("err", `调用 ${toolName} 失败：${String(err)}`);
    render();
    return null;
  }
}

function startPlayback(): void {
  if (!state.timelineStepsNs.length) return;
  if (state.cursorIndex >= state.timelineStepsNs.length - 1) {
    state.cursorIndex = 0;
  }
  state.isPlaying = true;
  const intervalMs = Math.max(40, Math.floor(420 / state.speedMultiplier));
  const ver = state.sessionVersion;
  state.playTimer = window.setInterval(() => {
    if (ver !== state.sessionVersion) {
      stopPlayback();
      return;
    }
    if (state.cursorIndex >= state.timelineStepsNs.length - 1) {
      stopPlayback();
      setActionFeedback("ok", "已回放至当前窗口末尾，点击“重播”可从头开始。");
      render();
      return;
    }
    state.cursorIndex += 1;
    void refreshRecentTradesAtCursor(ver).then(() => {
      if (ver === state.sessionVersion) render();
    });
    render();
  }, intervalMs);
  render();
}

function jumpToNextGap(): void {
  const gaps = state.quoteData?.gap_segments ?? [];
  const cur = currentCutoffNs();
  if (!gaps.length || !cur) {
    setActionFeedback("warn", "当前窗口未检测到数据缺口。");
    render();
    return;
  }
  const curBig = BigInt(cur);
  // Find FIRST gap strictly AFTER current playback cursor T!
  const nextGap = gaps.find(([gStart]) => BigInt(gStart) > curBig);
  if (!nextGap) {
    setActionFeedback("warn", "当前游标之后没有更多数据缺口。");
    render();
    return;
  }
  const targetBig = BigInt(nextGap[0]);
  const idx = state.timelineStepsNs.findIndex((s) => BigInt(s) >= targetBig);
  if (idx >= 0) {
    stopPlayback();
    state.cursorIndex = idx;
    setActionFeedback("ok", `已定位到下一个缺口起点：${formatNsTimestamp(nextGap[0], state.timezone)}`);
  } else {
    setActionFeedback("warn", "未能在时间步序列中找到对应缺口位置。");
  }
  render();
}

// ===========================================================================
// Page 1: 数据与下载 (Data Catalog & Exported Real Files)
// ===========================================================================
function renderDataCatalogPage(): string {
  const d = state.dataInsp;
  const inv = state.inventory;
  const recCaps = state.caps?.endpoints_catalog ?? [];
  const filteredEps = recCaps
    .filter((ep) => {
      if (!state.capFilter) return true;
      const q = state.capFilter.toLowerCase();
      return ep.endpoint_id.toLowerCase().includes(q) || ep.path.toLowerCase().includes(q) || ep.market.toLowerCase().includes(q);
    })
    .slice(0, 30);

  if (!d) return `<div class="card">尚未扫描数据目录。</div>`;

  const totalBytes =
    d.disk_usage.recorder_bytes +
    d.disk_usage.vision_bytes +
    d.disk_usage.rest_cache_bytes +
    d.disk_usage.results_bytes;

  return `
    <div class="grid-5">
      <div class="kpi-box">
        <div class="kpi-label">1. 目录索引分块</div>
        <div class="kpi-val">${d.indexed_chunks_total}</div>
        <div class="kpi-label">分区 ${d.partitions_total} · 版本 ${esc(d.revision_id ?? "无")}</div>
      </div>
      <div class="kpi-box">
        <div class="kpi-label">2. 本地已缓存原始块</div>
        <div class="kpi-val">${d.locally_cached_raw_total}</div>
        <div class="kpi-label">本地缺失 ${d.missing_chunks_total} · 忽略 .partial ${d.partial_files_ignored}</div>
      </div>
      <div class="kpi-box">
        <div class="kpi-label">3. 逐字节 SHA-256 校验通过</div>
        <div class="kpi-val">${d.verified_chunks_total}</div>
        <div class="kpi-label">损坏 ${d.corrupted_chunks_total} · 清单 SHA ${d.manifest_sha_verified ? "已验证" : "未验证"}</div>
      </div>
      <div class="kpi-box">
        <div class="kpi-label">4. 可解码压缩块</div>
        <div class="kpi-val">${d.decoded_chunks_total}</div>
        <div class="kpi-label">未知摘要 ${d.unknown_digest_chunks_total}</div>
      </div>
      <div class="kpi-box">
        <div class="kpi-label">5. 可重建盘口块</div>
        <div class="kpi-val">${d.book_bridgeable_chunks_total}</div>
        <div class="kpi-label">占用 ${formatBytes(totalBytes)} · 离线拦截远程 ${d.remote_paths_blocked_offline}</div>
      </div>
    </div>

    ${
      inv?.status === "LEGACY_REBUILD_REQUIRED" || state.wsInsp?.legacy_index_warning
        ? `<div class="warn-bar">⚠ ${esc(inv?.warning ?? state.wsInsp?.legacy_index_warning)}</div>`
        : ""
    }

    <div class="notice-bar">下一步建议：${esc(d.next_action)}</div>

    <div class="card">
      <h3>
        真实导出行情文件（${d.exported_files.length} 个）· 当前回放索引：L2 ${inv?.l2_frames_count ?? 0} 帧 / 成交 ${inv?.trades_count ?? 0} 笔 / 报价 ${inv?.quotes_count ?? 0} 条
        <span class="row-flex">
          <button class="btn btn-primary" id="btn-import-all-exported" ${d.exported_files.length === 0 ? "disabled" : ""}>导入全部已发现真实文件</button>
          <button class="btn" id="btn-pick-real-files">导入本地真实文件 (JSONL/CSV)</button>
        </span>
      </h3>
      <div class="scroll-table">
        <table>
          <thead><tr><th>文件名</th><th>格式</th><th>市场 / 交易对</th><th>数据层</th><th>体积</th><th>SHA-256</th><th>操作</th></tr></thead>
          <tbody>
            ${
              d.exported_files
                .map(
                  (f, idx) => `
                  <tr>
                    <td title="${esc(f.file_path)}">${esc(f.file_name)}</td>
                    <td>${esc(f.format.toUpperCase())}</td>
                    <td>${esc(f.market ?? "—")} / ${esc(f.symbol ?? "—")}</td>
                    <td>${f.available_layers.map((l) => `<span class="badge badge-info">${esc(zhLayer(l))}</span>`).join(" ") || "—"}</td>
                    <td>${formatBytes(f.size_bytes)}</td>
                    <td>${esc(f.sha256.slice(0, 12))}…</td>
                    <td>
                      <button class="btn btn-import-one" data-file-idx="${idx}" ${!isTauriRuntime() ? "disabled" : ""}>导入到回放索引</button>
                    </td>
                  </tr>`,
                )
                .join("") || `<tr><td colspan="7">未在目录中发现已导出的 JSONL/CSV 文件。点击右上角“导入本地真实文件”直接加载。</td></tr>`
            }
          </tbody>
        </table>
      </div>
    </div>

    <div class="grid-2">
      <div class="card">
        <h3>目录分区与五项覆盖率分母 <span>${statusBadge(d.status)}</span></h3>
        <div class="scroll-table">
          <table>
            <thead><tr><th>分区</th><th>市场/标的</th><th>数据流</th><th>索引</th><th>缓存</th><th>SHA校验</th><th>可解码</th><th>可建盘口</th><th>缺口</th><th>损坏</th></tr></thead>
            <tbody>
              ${
                d.partitions
                  .map(
                    (p) => `<tr>
                      <td>${esc(p.partition_id)}</td>
                      <td>${esc(p.market)}/${esc(p.symbol)}</td>
                      <td>${esc(p.stream)}</td>
                      <td>${p.indexed_chunks}</td>
                      <td>${p.cached_chunks}</td>
                      <td>${p.verified_chunks}</td>
                      <td>${p.decoded_chunks}</td>
                      <td>${p.book_bridgeable_chunks}</td>
                      <td>${p.gap_chunks}</td>
                      <td>${p.corrupted_chunks}</td>
                    </tr>`,
                  )
                  .join("") || `<tr><td colspan="10">当前目录无 Recorder 分区索引</td></tr>`
              }
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3>Recorder MCP 与研究目录操作</h3>
        <div class="row-flex" style="margin-bottom:8px;">
          <button class="btn" id="btn-rec-overview">市场概览</button>
          <button class="btn" id="btn-rec-cache-inspect">校验本地缓存 (inspect)</button>
          <button class="btn" id="btn-rec-cache-estimate">估算下载窗口</button>
          <button class="btn btn-primary" id="btn-rec-prefetch">有界预取下载</button>
          <button class="btn" id="btn-rec-jobs">下载任务列表</button>
          <button class="btn" id="btn-res-inspect">研究数据集核验</button>
        </div>
        <div class="row-flex" style="margin-bottom:8px;">
          <input class="input" id="cap-filter-input" style="flex:1;" placeholder="检索 124 个币安公开接口 (endpoint_id / path / market)…" value="${esc(state.capFilter)}" />
        </div>
        <div class="scroll-table" style="max-height:190px;">
          <table>
            <thead><tr><th>接口 ID</th><th>市场</th><th>传输</th><th>路径</th><th>状态</th></tr></thead>
            <tbody>
              ${filteredEps.map((e) => `<tr><td>${esc(e.endpoint_id)}</td><td>${esc(e.market)}</td><td>${esc(e.transport)}</td><td>${esc(e.path)}</td><td>${esc(e.status)}</td></tr>`).join("")}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  `;
}

// ===========================================================================
// Page 2: 行情回放 (Real L2 Orderbook + 1m Trade K-lines + Quote Mid Track)
// ===========================================================================
function renderOrderbookLadder(frame: L2FrameRecord | null): string {
  if (!frame) {
    return `<div class="muted" style="padding:12px 0;">当前交易对暂无真实 L2 十档盘口帧。请在“数据与下载”导入 <code>orderbook_recorder_*.jsonl</code>。</div>`;
  }
  const asks = frame.asks.slice(0, 10);
  const bids = frame.bids.slice(0, 10);

  // Compute cumulative depth for asks (from best ask outward) and bids (from best bid outward)
  let askCum = 0;
  const askRows = asks.map(([px, qty], i) => {
    askCum += qty;
    return { level: i + 1, price: px, qty, cumQty: askCum, notional: px * qty };
  });
  let bidCum = 0;
  const bidRows = bids.map(([px, qty], i) => {
    bidCum += qty;
    return { level: i + 1, price: px, qty, cumQty: bidCum, notional: px * qty };
  });
  const maxCum = Math.max(askCum, bidCum, 1e-9);

  // Display asks reversed (Ask 10 at top, Ask 1 right above mid)
  const askHtml = [...askRows]
    .reverse()
    .map((r) => {
      const pct = Math.min(100, (r.cumQty / maxCum) * 100);
      const isSel = state.selectedDepthRow?.side === "ask" && state.selectedDepthRow.level === r.level;
      return `
        <div class="depth-row ${isSel ? "selected" : ""}" data-depth-side="ask" data-depth-level="${r.level}" data-px="${r.price}" data-qty="${r.qty}" data-cum="${r.cumQty}">
          <div class="depth-bar depth-ask-bar" style="width:${pct.toFixed(1)}%;"></div>
          <span class="ask-px">${r.price.toFixed(2)}</span>
          <span style="text-align:right;">${r.qty.toFixed(3)}</span>
          <span style="text-align:right;color:var(--muted);">${r.cumQty.toFixed(3)}</span>
        </div>`;
    })
    .join("");

  const bidHtml = bidRows
    .map((r) => {
      const pct = Math.min(100, (r.cumQty / maxCum) * 100);
      const isSel = state.selectedDepthRow?.side === "bid" && state.selectedDepthRow.level === r.level;
      return `
        <div class="depth-row ${isSel ? "selected" : ""}" data-depth-side="bid" data-depth-level="${r.level}" data-px="${r.price}" data-qty="${r.qty}" data-cum="${r.cumQty}">
          <div class="depth-bar depth-bid-bar" style="width:${pct.toFixed(1)}%;"></div>
          <span class="bid-px">${r.price.toFixed(2)}</span>
          <span style="text-align:right;">${r.qty.toFixed(3)}</span>
          <span style="text-align:right;color:var(--muted);">${r.cumQty.toFixed(3)}</span>
        </div>`;
    })
    .join("");

  return `
    <div style="display:grid;grid-template-columns:1fr 1fr 1fr;font-size:11px;color:var(--muted);padding:0 6px 4px 6px;">
      <span>价格</span><span style="text-align:right;">数量</span><span style="text-align:right;">累计深度</span>
    </div>
    <div class="depth-ladder">${askHtml}</div>
    <div class="depth-mid-strip">
      <span>中价 <strong>${frame.mid.toFixed(2)}</strong></span>
      <span>价差 ${frame.spread.toFixed(2)}</span>
      <span>失衡(5) ${(frame.imb5 * 100).toFixed(1)}%</span>
    </div>
    <div class="depth-ladder">${bidHtml}</div>
    <div class="muted" style="margin-top:6px;font-family:var(--font-mono);font-size:11px;">
      UID: ${esc(frame.update_id)} · 分块: ${esc(frame.source_chunk_id || "—")} · 来源: ${esc(frame.source)}
    </div>
    ${
      state.selectedDepthRow
        ? `<div class="notice-bar" style="margin-top:6px;">
            选中档位：${state.selectedDepthRow.side === "ask" ? "卖" : "买"}${state.selectedDepthRow.level} · 价 ${state.selectedDepthRow.price.toFixed(2)} · 量 ${state.selectedDepthRow.qty.toFixed(4)} · 累计 ${state.selectedDepthRow.cumQty.toFixed(4)} · 名义价值 ${state.selectedDepthRow.notional.toFixed(2)}
          </div>`
        : ""
    }
  `;
}

function renderMarketReplayPage(): string {
  const frame = activeL2Frame();
  const totalSteps = state.timelineStepsNs.length;
  const curIdx = totalSteps ? Math.min(state.cursorIndex, totalSteps - 1) : 0;
  const curTs = currentCutoffNs();
  const atStart = curIdx <= 0;
  const atEnd = totalSteps === 0 || curIdx >= totalSteps - 1;
  const eps = state.caps?.endpoints_catalog ?? [];

  const availableMarkets = Array.from(new Set(["USD_M", "SPOT", "COIN_M", ...(state.inventory?.markets ?? [])]));
  const availableSymbols = Array.from(new Set(["BTCUSDT", "ETHUSDT", "SOLUSDT", ...(state.inventory?.symbols ?? [])]));

  return `
    <div class="card">
      <div class="row-flex" style="justify-content:space-between;">
        <div class="row-flex">
          <label class="muted">市场
            <select id="sel-market">
              ${availableMarkets.map((m) => `<option value="${esc(m)}" ${state.market === m ? "selected" : ""}>${esc(m)}</option>`).join("")}
            </select>
          </label>
          <label class="muted">交易对
            <select id="sel-symbol">
              ${availableSymbols.map((s) => `<option value="${esc(s)}" ${state.symbol === s ? "selected" : ""}>${esc(s)}</option>`).join("")}
            </select>
          </label>
          <label class="muted">对比标的
            <select id="sel-compare">
              <option value="">无对比</option>
              ${availableSymbols.filter((s) => s !== state.symbol).map((s) => `<option value="${esc(s)}" ${state.compareSymbol === s ? "selected" : ""}>${esc(s)}</option>`).join("")}
            </select>
          </label>
          <div class="row-flex" role="group" aria-label="行情视图模式">
            ${(["l2_orderbook", "trade_klines", "quote_mid"] as ReplayTrackMode[])
              .map(
                (tm) =>
                  `<button class="btn track-mode-btn" data-track-mode="${tm}" aria-pressed="${state.trackMode === tm ? "true" : "false"}">${esc(ZH.trackModes[tm])}</button>`,
              )
              .join("")}
          </div>
        </div>
        <div class="row-flex">
          <button class="btn" id="btn-clock-toggle" aria-pressed="${state.clockMode === "exchange_diagnostic" ? "true" : "false"}">
            ${esc(ZH.clock[state.clockMode])}
          </button>
          <button class="btn" id="btn-tz-toggle" aria-pressed="${state.timezone === "Local" ? "true" : "false"}">
            时区：${state.timezone === "UTC" ? "UTC" : "本地"}
          </button>
          <button class="btn" id="btn-query-orderbook-reconstruct">重建历史盘口 (MCP)</button>
          <button class="btn btn-primary" id="btn-open-freeze-confirm">冻结选区</button>
        </div>
      </div>
    </div>

    ${
      state.freezeConfirmOpen
        ? `<div class="card" style="border-color:var(--accent);">
            <h3>确认冻结数据集选区 <span>${statusBadge("FROZEN")}</span></h3>
            <div class="muted" style="margin-bottom:8px;">
              市场：<strong>${esc(state.market)}</strong> · 交易对：<strong>${esc(state.symbol)}</strong> · 时钟策略：<strong>${esc(state.clockMode === "strategy_visible" ? "recorder_receive_utc_ns" : "exchange_event_utc_ns")}</strong> · Revision：<strong>${esc(state.dataInsp?.revision_id ?? "无")}</strong><br/>
              窗口起点：<code>${esc(state.timelineStepsNs[0] ?? "0")}</code> (${esc(formatNsTimestamp(state.timelineStepsNs[0], state.timezone))})<br/>
              当前回放截止游标 T：<code>${esc(curTs ?? "0")}</code> (${esc(formatNsTimestamp(curTs, state.timezone))})
            </div>
            <div class="row-flex">
              <button class="btn btn-primary" id="btn-confirm-freeze">确认调用 freeze_dataset</button>
              <button class="btn" id="btn-cancel-freeze">取消</button>
            </div>
          </div>`
        : ""
    }

    <div class="grid-replay">
      <div class="card">
        <h3>
          真实行情画布 · ${esc(ZH.trackModes[state.trackMode])}
          <span class="muted">游标 T：${esc(formatNsTimestamp(curTs, state.timezone))}</span>
        </h3>
        <div class="canvas-wrap">
          <canvas id="replay-canvas"></canvas>
        </div>
        <div class="row-flex" style="margin-top:8px;justify-content:space-between;">
          <span class="muted">
            ${
              state.trackMode === "trade_klines"
                ? `1 分钟成交 K 线：共 ${state.klineData?.returned_bars ?? 0} 根 · 累计成交 ${state.klineData?.total_trades_in_window ?? 0} 笔 · 成交量 ${(state.klineData?.total_volume ?? 0).toFixed(3)}`
                : `报价/盘口轨：原始记录 ${state.quoteData?.total_rows_in_window ?? 0} 条 · 缺口 ${state.quoteData?.gap_segments.length ?? 0} 处 · L2 帧 ${state.l2Data?.total_frames_in_window ?? 0}`
            }
          </span>
          <span class="muted">快捷键：空格 播放/暂停 · ←/→ 逐帧步进</span>
        </div>
      </div>

      <div style="display:flex;flex-direction:column;gap:12px;">
        <div class="card">
          <h3>十档盘口深度 <span>${frame ? statusBadge(frame.health === 1 ? "LIVE" : "GAP") : statusBadge("EMPTY")}</span></h3>
          ${renderOrderbookLadder(frame)}
        </div>
        <div class="card">
          <h3>最近逐笔成交（≤ T）<span class="muted">${state.recentTrades.length} 笔</span></h3>
          <div class="scroll-table" style="max-height:175px;">
            <table>
              <thead><tr><th>时间</th><th>价格</th><th>数量</th><th>方向</th></tr></thead>
              <tbody>
                ${
                  state.recentTrades
                    .map(
                      (tr) => `<tr>
                        <td>${esc(formatNsShortTime(state.clockMode === "exchange_diagnostic" ? tr.exch_ts_ns : tr.ts_ns, state.timezone))}</td>
                        <td class="${tr.buyer_is_maker ? "ask-px" : "bid-px"}">${tr.price.toFixed(2)}</td>
                        <td>${tr.qty.toFixed(4)}</td>
                        <td>${tr.buyer_is_maker ? "主动卖" : "主动买"}</td>
                      </tr>`,
                    )
                    .join("") || `<tr><td colspan="4">当前游标前暂无逐笔成交</td></tr>`
                }
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>

    <div class="transport-bar" aria-label="回放控制栏">
      <button class="btn btn-primary" id="btn-play-toggle" aria-pressed="${state.isPlaying ? "true" : "false"}" ${totalSteps === 0 ? "disabled" : ""}>
        ${state.isPlaying ? "暂停" : atEnd && totalSteps > 0 ? "重播" : "播放"}
      </button>
      <button class="btn" id="btn-step-prev" ${atStart ? "disabled" : ""}>上一步</button>
      <button class="btn" id="btn-step-next" ${atEnd ? "disabled" : ""}>下一步</button>
      <label class="muted">倍速
        <select id="sel-speed">
          ${[1, 4, 16, 60].map((sp) => `<option value="${sp}" ${state.speedMultiplier === sp ? "selected" : ""}>${sp}×</option>`).join("")}
        </select>
      </label>
      <input
        class="transport-slider"
        id="replay-slider"
        type="range"
        min="0"
        max="${Math.max(0, totalSteps - 1)}"
        value="${curIdx}"
        ${totalSteps <= 1 ? "disabled" : ""}
        aria-label="回放时间进度"
      />
      <button class="btn" id="btn-next-gap" ${totalSteps === 0 ? "disabled" : ""}>下一缺口</button>
      <span class="muted" role="status" aria-live="polite" style="font-family:var(--font-mono);">
        ${totalSteps > 0 ? `第 ${curIdx + 1}/${totalSteps} 步 · ${formatNsShortTime(curTs, state.timezone)}${frame ? ` · 买一 ${frame.best_bid.toFixed(2)} / 卖一 ${frame.best_ask.toFixed(2)}` : ""}` : "未加载可回放数据"}
      </span>
    </div>

    <details class="card">
      <summary style="cursor:pointer;font-weight:600;">高级 Recorder MCP 查询（K 线 / 成交强平 / 合约指标 / 124 公开接口）</summary>
      <div class="grid-2" style="margin-top:10px;">
        <div>
          <div class="row-flex" style="margin-bottom:8px;">
            <button class="btn" id="btn-mcp-klines">查询 K 线 (query_klines)</button>
            <button class="btn" id="btn-mcp-trades">查询成交/强平</button>
            <button class="btn" id="btn-mcp-derivs">合约指标（资金费率/OI）</button>
          </div>
          <div class="muted">离线模式下仅允许读取本地缓存；若需历史盘口重建请使用上方“重建历史盘口 (MCP)”按钮。</div>
        </div>
        <div>
          <div class="row-flex" style="margin-bottom:6px;">
            <select id="sel-endpoint" style="flex:1;">
              ${eps.map((e) => `<option value="${esc(e.endpoint_id)}" ${state.selectedEndpointId === e.endpoint_id ? "selected" : ""}>${esc(e.endpoint_id)} (${esc(e.market)})</option>`).join("")}
            </select>
            <button class="btn" id="btn-call-endpoint" ${state.offline ? "disabled" : ""}>执行公开接口</button>
          </div>
          <textarea id="endpoint-params" rows="2" style="width:100%;">${esc(state.endpointParamsJson)}</textarea>
        </div>
      </div>
    </details>
  `;
}

// ===========================================================================
// Page 3: 当前研究与作业 (Research Workspace & Jobs)
// ===========================================================================
function renderResearchWorkspacePage(): string {
  const ws = state.wsInsp;
  if (!ws) return `<div class="card">尚未加载研究工作空间。</div>`;

  const dsId = String(ws.datasets[0]?.dataset_id ?? "");
  const expId = ws.active_experiment_id ?? String(ws.experiments[0]?.experiment_id ?? "");
  const latestRun = ws.runs[0] as Record<string, unknown> | undefined;

  return `
    ${ws.legacy_index_warning ? `<div class="warn-bar">⚠ ${esc(ws.legacy_index_warning)}</div>` : ""}

    <div class="card">
      <h3>
        当前研究流（按顺序推进：选择数据集 → 验证候选 → 运行回测）
        <span class="row-flex">
          ${ws.active_experiment_id ? `<span class="badge badge-ok">当前实验：${esc(ws.active_experiment_id)} (rev ${ws.active_revision})</span>` : `<span class="badge badge-warn">尚未设置当前实验</span>`}
        </span>
      </h3>
      <div class="row-flex" style="margin-bottom:8px;">
        <button class="btn btn-primary" id="btn-step1-register">① 注册/选择实验</button>
        <button class="btn btn-primary" id="btn-step2-validate" ${!dsId || !expId ? "disabled" : ""}>② 验证候选（含正例对照）</button>
        <button class="btn btn-primary" id="btn-step3-backtest" ${!dsId || !expId ? "disabled" : ""}>③ 运行 Nautilus 回测</button>
        <button class="btn" id="btn-res-export-feat" ${!dsId ? "disabled" : ""}>导出因果特征</button>
        <button class="btn" id="btn-res-train" ${!dsId || !expId ? "disabled" : ""}>Purged Walk-Forward 训练</button>
      </div>
      <div class="muted">
        当前默认数据集：<code>${esc(dsId || "无（请先在“行情回放”冻结选区）")}</code> · 乐观锁版本：<code>expected_revision = ${ws.active_revision}</code>
      </div>
    </div>

    <div class="grid-3">
      <div class="card">
        <h3>实验列表与谱系 (${ws.experiments_count})</h3>
        <div class="scroll-table">
          <table>
            <thead><tr><th>实验 ID</th><th>候选策略</th><th>操作</th></tr></thead>
            <tbody>
              ${
                ws.experiments
                  .map((e) => {
                    const id = String(e.experiment_id ?? "");
                    const active = id === ws.active_experiment_id;
                    return `<tr>
                      <td>${esc(id)} ${active ? `<span class="badge badge-ok">当前</span>` : ""}</td>
                      <td>${esc(e.candidate_name ?? e.candidate_id ?? "—")}</td>
                      <td><button class="btn btn-select-exp" data-exp-id="${esc(id)}">设为当前</button></td>
                    </tr>`;
                  })
                  .join("") || `<tr><td colspan="3">暂无已注册实验</td></tr>`
              }
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3>已冻结数据集 (${ws.datasets_count}) 与最近验证状态</h3>
        <div class="scroll-table" style="margin-bottom:10px;max-height:150px;">
          <table>
            <thead><tr><th>数据集 ID</th><th>市场</th><th>时钟策略</th><th>事件数</th></tr></thead>
            <tbody>
              ${
                ws.datasets
                  .map(
                    (ds) => `<tr>
                      <td>${esc(ds.dataset_id)}</td>
                      <td>${esc(ds.market ?? "—")}</td>
                      <td>${esc(ds.clock_policy ?? "—")}</td>
                      <td>${esc(ds.event_count ?? "—")}</td>
                    </tr>`,
                  )
                  .join("") || `<tr><td colspan="4">暂无已冻结数据集</td></tr>`
              }
            </tbody>
          </table>
        </div>
        ${
          latestRun
            ? `<div class="notice-bar">
                最近运行：<code>${esc(latestRun.run_id)}</code> · 状态 ${statusBadge(String(latestRun.status ?? "OK"))}
                ${latestRun.provenance_warning ? ` · <span class="badge badge-warn">${esc(latestRun.provenance_warning)}</span>` : ""}
              </div>`
            : `<div class="muted">尚未执行回测运行。</div>`
        }
      </div>

      <div class="card">
        <h3>后台作业 (${ws.jobs_count} · 中断 ${ws.interrupted_jobs_count})</h3>
        <div class="row-flex" style="margin-bottom:6px;">
          <button class="btn" id="btn-jobs-refresh">刷新作业状态</button>
        </div>
        <div class="scroll-table">
          <table>
            <thead><tr><th>作业 ID</th><th>类型</th><th>状态</th><th>操作</th></tr></thead>
            <tbody>
              ${
                ws.jobs
                  .map((j) => {
                    const jid = String(j.job_id ?? "");
                    const st = String(j.status ?? "");
                    return `<tr>
                      <td>${esc(jid.slice(0, 14))}</td>
                      <td>${esc(j.kind ?? "—")}</td>
                      <td>${statusBadge(st)}</td>
                      <td>${st === "RUNNING" ? `<button class="btn btn-danger btn-cancel-job" data-job-id="${esc(jid)}">取消</button>` : "—"}</td>
                    </tr>`;
                  })
                  .join("") || `<tr><td colspan="4">暂无后台作业</td></tr>`
              }
            </tbody>
          </table>
        </div>
      </div>
    </div>
  `;
}

// ===========================================================================
// Page 4: 历史与对比 (History & Runs Comparison — ZERO benchmark buttons here!)
// ===========================================================================
function renderHistoryComparePage(): string {
  const ws = state.wsInsp;
  if (!ws) return `<div class="card">尚未加载研究历史。</div>`;

  const runs = ws.runs;
  const sel = runs.find((r) => String(r.run_id) === state.selectedRunId) ?? runs[0];
  const metrics = (sel?.metrics as Record<string, unknown> | undefined) ?? {};
  const valuation = (sel?.valuation as Record<string, unknown> | undefined) ?? {};
  const tradeCount = Number(metrics.trade_count ?? sel?.trade_count ?? 0);
  const coverageOk = metrics.coverage_ok !== false && String(sel?.status ?? "OK") !== "INSUFFICIENT_COVERAGE";
  const tradeSemanticBadge =
    tradeCount === 0
      ? coverageOk
        ? statusBadge("HEALTHY_ZERO_TRADE")
        : statusBadge("INSUFFICIENT_COVERAGE")
      : `<span class="badge badge-info">成交 ${tradeCount} 笔</span>`;

  const sensStatus = String((sel?.sensitivity as Record<string, unknown> | undefined)?.status ?? "NOT_EVALUATED");

  return `
    <div class="grid-2">
      <div class="card">
        <h3>历史回测列表 (${runs.length})</h3>
        <div class="scroll-table">
          <table>
            <thead><tr><th>运行 ID</th><th>状态</th><th>版本标注</th><th>操作</th></tr></thead>
            <tbody>
              ${
                runs
                  .map((r) => {
                    const rid = String(r.run_id ?? "");
                    return `<tr>
                      <td>${esc(rid)}</td>
                      <td>${statusBadge(String(r.status ?? "OK"))}</td>
                      <td>${r.provenance_warning ? `<span class="badge badge-warn">${esc(r.provenance_warning)}</span>` : `<span class="badge badge-ok">v2 核验</span>`}</td>
                      <td>
                        <button class="btn btn-pick-run" data-run-id="${esc(rid)}">查看</button>
                      </td>
                    </tr>`;
                  })
                  .join("") || `<tr><td colspan="4">暂无回测运行记录</td></tr>`
              }
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3>
          运行详情与估值拆解
          <span class="row-flex">
            ${tradeSemanticBadge}
            <span class="badge badge-warn">敏感性：${esc(zhStatus(sensStatus))}</span>
          </span>
        </h3>
        ${
          sel
            ? `<div class="grid-2" style="margin-bottom:8px;">
                <div class="kpi-box"><div class="kpi-label">毛权益 / 净权益</div><div class="kpi-val">${esc(metrics.gross_equity ?? "—")} / ${esc(metrics.net_equity ?? "—")}</div></div>
                <div class="kpi-box"><div class="kpi-label">已实现 / 未实现盈亏</div><div class="kpi-val">${esc(metrics.realized_pnl ?? "—")} / ${esc(metrics.unrealized_pnl ?? "—")}</div></div>
                <div class="kpi-box"><div class="kpi-label">手续费 / 资金费</div><div class="kpi-val">${esc(metrics.fees_paid ?? "—")} / ${esc(metrics.funding_paid ?? "—")}</div></div>
                <div class="kpi-box"><div class="kpi-label">估值来源 / 缺口</div><div class="kpi-val" style="font-size:12px;">${esc(valuation.valuation_source ?? metrics.valuation_source ?? "—")} · 缺口 ${esc(valuation.valuation_gap_count ?? 0)}</div></div>
              </div>
              <div class="row-flex">
                <button class="btn" id="btn-read-artifact" data-run-id="${esc(sel.run_id)}">分页查看产物 (read_artifact)</button>
              </div>`
            : `<div class="muted">请选择一条历史回测记录查看详情。</div>`
        }
      </div>
    </div>

    <div class="card">
      <h3>两次运行对比（先看配置差异，再看四级结果差异）</h3>
      <div class="row-flex" style="margin-bottom:8px;">
        <select id="cmp-run-a">
          <option value="">选择基准运行 A</option>
          ${runs.map((r) => `<option value="${esc(r.run_id)}" ${state.compareRunIds[0] === String(r.run_id) ? "selected" : ""}>${esc(r.run_id)}</option>`).join("")}
        </select>
        <select id="cmp-run-b">
          <option value="">选择对比运行 B</option>
          ${runs.map((r) => `<option value="${esc(r.run_id)}" ${state.compareRunIds[1] === String(r.run_id) ? "selected" : ""}>${esc(r.run_id)}</option>`).join("")}
        </select>
        <button class="btn btn-primary" id="btn-compare-runs" ${!state.compareRunIds[0] || !state.compareRunIds[1] ? "disabled" : ""}>执行四级对比 (compare_runs)</button>
      </div>
      ${state.compareOutput ? `<div class="json-box">${esc(JSON.stringify(state.compareOutput, null, 2))}</div>` : `<div class="muted">选择两条运行记录后点击对比；输出将优先展示配置差异，再展示四级指标差异。</div>`}
      ${state.artifactPage ? `<div class="json-box" style="margin-top:8px;">${esc(JSON.stringify(state.artifactPage, null, 2))}</div>` : ""}
    </div>
  `;
}

// ===========================================================================
// Modals: Capabilities, Isolated Benchmark Tool, Toolchain Diagnostics
// ===========================================================================
function renderModals(): string {
  let html = "";

  if (state.showBenchModal) {
    html += `
      <div class="modal-backdrop" id="modal-bench">
        <div class="modal-card">
          <h3 style="display:flex;justify-content:space-between;align-items:center;">
            工具 · 独立性能测试（workbench-bench 隔离模式）
            <button class="btn" id="btn-close-bench">关闭</button>
          </h3>
          <div class="notice-bar" style="margin-bottom:10px;">
            严格隔离保证：所有基准临时数据库与报告仅写入 <code>${esc(state.cfg?.benchmarks_dir ?? "<OS Cache>/BinanceResearchWorkbench/benchmarks")}</code>，
            <strong>绝不写入</strong>行情数据目录或研究工作空间，不污染任何业务记录。合成基准均显式标注 <code>SYNTHETIC_BENCHMARK</code>，并先做语义真值校验再算性能。
          </div>
          <div class="scroll-table" style="max-height:260px;margin-bottom:10px;">
            <table>
              <thead><tr><th>套件 ID</th><th>数据来源</th><th>说明</th><th>操作</th></tr></thead>
              <tbody>
                ${state.benchSuites
                  .map(
                    (s) => `<tr>
                      <td>${esc(s.id)}</td>
                      <td><span class="badge ${s.data_origin === "REAL_FILE_READONLY" ? "badge-ok" : "badge-warn"}">${esc(s.data_origin)}</span></td>
                      <td style="font-family:inherit;">${esc(s.description)}<br/><code class="muted">${esc(s.command_hint)}</code></td>
                      <td>
                        ${
                          s.runner === "workbench-bench"
                            ? `<button class="btn btn-run-bench" data-suite="${esc(s.id)}" ${state.benchRunning ? "disabled" : ""}>${state.benchRunning ? "运行中…" : "隔离运行"}</button>`
                            : `<span class="muted">命令行执行</span>`
                        }
                      </td>
                    </tr>`,
                  )
                  .join("")}
              </tbody>
            </table>
          </div>
          ${
            state.benchReport
              ? `<div class="card">
                  <h4>最近独立基准报告：${esc(state.benchReport.suite)} <span>${statusBadge(state.benchReport.semantic_verified && state.benchReport.within_budget ? "PASSED" : "FAILED")}</span></h4>
                  <div class="muted" style="margin-bottom:6px;">
                    隔离目录：<code>${esc(state.benchReport.isolation_dir)}</code> · 语义校验：<strong>${state.benchReport.semantic_verified ? "全部通过" : "失败"}</strong> ·
                    冷构建：<strong>${state.benchReport.cold_build_ms.toFixed(1)}ms</strong> · p50：${state.benchReport.query_stats.p50_ms.toFixed(2)}ms · p95 (${esc(state.benchReport.query_stats.percentile_method)})：<strong>${state.benchReport.query_stats.p95_ms.toFixed(2)}ms</strong>
                  </div>
                  <div class="json-box">${esc(JSON.stringify(state.benchReport, null, 2))}</div>
                </div>`
              : ""
          }
        </div>
      </div>`;
  }

  if (state.showDiagModal) {
    html += `
      <div class="modal-backdrop" id="modal-diag">
        <div class="modal-card">
          <h3 style="display:flex;justify-content:space-between;align-items:center;">
            工具 · 运行时与工具链诊断
            <button class="btn" id="btn-close-diag">关闭</button>
          </h3>
          ${
            state.diagReport
              ? `<table>
                  <thead><tr><th>组件</th><th>状态</th><th>解析路径</th><th>来源</th><th>详情与修复建议</th></tr></thead>
                  <tbody>
                    ${state.diagReport.items
                      .map(
                        (it) => `<tr>
                          <td>${esc(it.name)}</td>
                          <td>${statusBadge(it.ok ? "OK" : "BLOCKED")}</td>
                          <td>${esc(it.resolved_path)}</td>
                          <td>${esc(it.resolved_from)}</td>
                          <td style="font-family:inherit;">${esc(it.detail)}${it.remediation ? `<br/><span style="color:#fde68a;">建议：${esc(it.remediation)}</span>` : ""}</td>
                        </tr>`,
                      )
                      .join("")}
                  </tbody>
                </table>`
              : `<div class="muted">正在检测工具链…</div>`
          }
        </div>
      </div>`;
  }

  if (state.showCapModal) {
    const tools = state.caps?.tools ?? [];
    html += `
      <div class="modal-backdrop" id="modal-cap">
        <div class="modal-card">
          <h3 style="display:flex;justify-content:space-between;align-items:center;">
            MCP 能力对齐清单（Recorder ${state.caps?.recorder_tools_count ?? 7} + Research ${state.caps?.research_tools_count ?? 16} = ${state.caps?.total_tools_aligned ?? 23} 工具）
            <button class="btn" id="btn-close-cap">关闭</button>
          </h3>
          <div class="scroll-table" style="max-height:65vh;">
            <table>
              <thead><tr><th>服务</th><th>工具名</th><th>页面</th><th>子动作</th><th>界面入口</th></tr></thead>
              <tbody>
                ${tools
                  .map(
                    (t) => `<tr>
                      <td>${esc(t.server)}</td>
                      <td>${esc(t.tool)}</td>
                      <td>${esc(ZH.pages[t.page] ?? t.page)}</td>
                      <td>${esc(t.sub_actions.join(", "))}</td>
                      <td style="font-family:inherit;">${esc(t.ui_entrypoint)}</td>
                    </tr>`,
                  )
                  .join("")}
              </tbody>
            </table>
          </div>
        </div>
      </div>`;
  }

  return html;
}

function render(): void {
  const app = document.getElementById("app");
  if (!app) return;

  const pageBody =
    state.page === "data_catalog"
      ? renderDataCatalogPage()
      : state.page === "market_replay"
        ? renderMarketReplayPage()
        : state.page === "research_workspace"
          ? renderResearchWorkspacePage()
          : renderHistoryComparePage();

  const fbClass =
    state.actionFeedback?.level === "err"
      ? "feedback-err"
      : state.actionFeedback?.level === "warn"
        ? "feedback-warn"
        : "feedback-ok";

  app.innerHTML = `
    <div class="app-shell">
      <header class="topbar">
        <span class="brand">${esc(ZH.appTitle)}</span>
        <input class="input" id="input-data-root" style="width:210px;" value="${esc(state.dataRoot)}" placeholder="本地行情目录 (binance-mcp-data)" aria-label="行情目录路径" />
        <button class="btn" id="btn-pick-data">打开行情目录</button>
        <input class="input" id="input-ws-root" style="width:210px;" value="${esc(state.workspaceRoot)}" placeholder="本地研究目录" aria-label="研究目录路径" />
        <button class="btn" id="btn-pick-ws">打开研究目录</button>
        <button class="btn" id="btn-refresh">刷新目录</button>
        <button class="btn" id="btn-offline-toggle" aria-pressed="${state.offline ? "true" : "false"}">
          离线模式：${state.offline ? "开启" : "关闭"}
        </button>
        <button class="btn" id="btn-open-bench">工具 · 性能测试</button>
        <button class="btn" id="btn-open-diag">工具链诊断</button>
        <button class="btn" id="btn-open-cap">能力矩阵</button>
        <input type="file" id="browser-file-input" multiple accept=".jsonl,.ndjson,.csv" style="display:none;" />
      </header>

      <nav class="nav-tabs" role="tablist" aria-label="主功能导航">
        ${(["data_catalog", "market_replay", "research_workspace", "history_compare"] as PageId[])
          .map(
            (pid) => `
            <button
              class="nav-tab ${state.page === pid ? "active" : ""}"
              role="tab"
              aria-selected="${state.page === pid ? "true" : "false"}"
              aria-current="${state.page === pid ? "page" : "false"}"
              data-page="${pid}"
            >${esc(ZH.pages[pid])}</button>`,
          )
          .join("")}
      </nav>

      <div class="status-strip">
        <div class="status-pill" id="scan-status-banner">目录状态：${esc(state.scanStatus)}</div>
        ${
          state.actionFeedback
            ? `<div class="status-pill ${fbClass}" id="action-feedback-banner" role="alert">操作反馈：${esc(state.actionFeedback.message)}</div>`
            : ""
        }
      </div>

      <main class="workspace-body">
        ${pageBody}
        ${
          state.lastMcpResult
            ? `<details class="card"><summary style="cursor:pointer;font-weight:600;">最近一次 MCP 调用返回</summary><div class="json-box" style="margin-top:6px;">${esc(JSON.stringify(state.lastMcpResult, null, 2))}</div></details>`
            : ""
        }
      </main>
    </div>
    ${renderModals()}
  `;

  bindEvents();
  drawCanvasIfVisible();
}

function drawCanvasIfVisible(): void {
  const canvas = document.getElementById("replay-canvas") as HTMLCanvasElement | null;
  if (!canvas) return;
  renderReplayCanvas(canvas, {
    trackMode: state.trackMode,
    quoteData: state.quoteData,
    klineData: state.klineData,
    compareData: state.compareData,
    clockMode: state.clockMode,
    timezone: state.timezone,
    hoverXRatio: state.hoverXRatio,
    playbackCutoffNs: currentCutoffNs(),
  });
}

function bindEvents(): void {
  // Navigation tabs
  document.querySelectorAll<HTMLButtonElement>(".nav-tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      const target = btn.dataset.page as PageId;
      if (target && target !== state.page) {
        stopPlayback();
        state.page = target;
        render();
        if (target === "market_replay") {
          void loadReplayData(state.timelineStepsNs.length > 0);
        }
      }
    });
  });

  // Topbar controls
  document.getElementById("btn-pick-data")?.addEventListener("click", async () => {
    const picked = await pickFolderDialog("选择行情数据目录", state.dataRoot);
    if (picked) {
      state.dataRoot = picked;
      bumpSessionAndClearStale();
      await refreshAllDirectories();
      if (state.page === "market_replay") await loadReplayData();
    }
  });
  document.getElementById("btn-pick-ws")?.addEventListener("click", async () => {
    const picked = await pickFolderDialog("选择研究工作空间目录", state.workspaceRoot);
    if (picked) {
      state.workspaceRoot = picked;
      bumpSessionAndClearStale();
      await refreshAllDirectories();
    }
  });
  document.getElementById("btn-refresh")?.addEventListener("click", async () => {
    const dInput = document.getElementById("input-data-root") as HTMLInputElement | null;
    const wInput = document.getElementById("input-ws-root") as HTMLInputElement | null;
    if (dInput && dInput.value !== state.dataRoot) {
      state.dataRoot = dInput.value.trim();
      bumpSessionAndClearStale();
    }
    if (wInput) state.workspaceRoot = wInput.value.trim();
    await refreshAllDirectories();
    if (state.page === "market_replay") await loadReplayData();
  });
  document.getElementById("btn-offline-toggle")?.addEventListener("click", () => {
    state.offline = !state.offline;
    setActionFeedback("ok", state.offline ? "已开启离线模式（仅读取本地已校验数据）。" : "已关闭离线模式（允许调用在线公开接口）。");
    render();
  });

  // Browser hidden real file picker
  const browserFileInput = document.getElementById("browser-file-input") as HTMLInputElement | null;
  browserFileInput?.addEventListener("change", async () => {
    const fl = browserFileInput.files;
    if (!fl || !fl.length) return;
    try {
      const summary = await importLocalBrowserFiles(fl, true);
      bumpSessionAndClearStale();
      if (summary.markets.length) state.market = summary.markets[0];
      if (summary.symbols.length) state.symbol = summary.symbols[0];
      setActionFeedback(
        "ok",
        `已导入真实文件：L2 ${summary.l2_frames_inserted} 帧 / 成交 ${summary.trades_inserted} 笔（去重 ${summary.trades_deduplicated}）/ 报价 ${summary.quotes_inserted} 条`,
      );
      await refreshAllDirectories();
      state.page = "market_replay";
      await loadReplayData();
    } catch (err) {
      setActionFeedback("err", `导入真实文件失败：${String(err)}`);
      render();
    }
  });

  // Modals
  document.getElementById("btn-open-cap")?.addEventListener("click", () => {
    state.showCapModal = true;
    render();
  });
  document.getElementById("btn-close-cap")?.addEventListener("click", () => {
    state.showCapModal = false;
    render();
  });
  document.getElementById("btn-open-bench")?.addEventListener("click", async () => {
    state.showBenchModal = true;
    state.benchSuites = await listBenchmarkSuites();
    render();
  });
  document.getElementById("btn-close-bench")?.addEventListener("click", () => {
    state.showBenchModal = false;
    render();
  });
  document.getElementById("btn-open-diag")?.addEventListener("click", async () => {
    state.showDiagModal = true;
    render();
    state.diagReport = await diagnoseToolchain(
      state.cfg?.default_python_bin,
      state.cfg?.default_recorder_bin,
      state.cfg?.default_research_script,
    );
    render();
  });
  document.getElementById("btn-close-diag")?.addEventListener("click", () => {
    state.showDiagModal = false;
    render();
  });

  document.querySelectorAll<HTMLButtonElement>(".btn-run-bench").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const suite = btn.dataset.suite;
      if (!suite) return;
      state.benchRunning = true;
      render();
      try {
        state.benchReport = await runIsolatedBenchmark({ suite });
        setActionFeedback("ok", `独立基准 ${suite} 完成（隔离目录，未触碰任何业务文件）`);
      } catch (err) {
        setActionFeedback("err", String(err));
      } finally {
        state.benchRunning = false;
        render();
      }
    });
  });

  // Page 1: Data Catalog handlers
  document.getElementById("cap-filter-input")?.addEventListener("input", (ev) => {
    state.capFilter = (ev.target as HTMLInputElement).value;
    render();
  });
  document.getElementById("btn-pick-real-files")?.addEventListener("click", async () => {
    if (!isTauriRuntime()) {
      browserFileInput?.click();
      return;
    }
    const picked = await pickFilesDialog("选择真实行情导出文件 (JSONL / CSV)", state.dataRoot);
    if (!picked.length) return;
    try {
      const sum = await importRealFilesToIndex({
        dataRoot: state.dataRoot,
        revisionId: state.dataInsp?.revision_id ?? null,
        filePaths: picked,
        appendExisting: true,
      });
      bumpSessionAndClearStale();
      if (sum.markets.length) state.market = sum.markets[0];
      if (sum.symbols.length) state.symbol = sum.symbols[0];
      setActionFeedback(
        "ok",
        `已导入 ${picked.length} 个文件到隔离 SQLite 索引（L2 ${sum.l2_frames_inserted} 帧，成交 ${sum.trades_inserted} 笔，耗时 ${sum.elapsed_ms.toFixed(0)}ms）`,
      );
      await refreshAllDirectories();
      state.page = "market_replay";
      await loadReplayData();
    } catch (err) {
      setActionFeedback("err", `导入失败：${String(err)}`);
      render();
    }
  });
  document.getElementById("btn-import-all-exported")?.addEventListener("click", async () => {
    const files = state.dataInsp?.exported_files ?? [];
    if (!files.length) return;
    if (!isTauriRuntime()) {
      browserFileInput?.click();
      return;
    }
    try {
      const sum = await importRealFilesToIndex({
        dataRoot: state.dataRoot,
        revisionId: state.dataInsp?.revision_id ?? null,
        filePaths: files.map((f) => f.file_path),
        appendExisting: false,
      });
      bumpSessionAndClearStale();
      if (sum.markets.length) state.market = sum.markets[0];
      if (sum.symbols.length) state.symbol = sum.symbols[0];
      setActionFeedback("ok", `已构建真实索引：L2 ${sum.l2_frames_inserted} 帧 / 成交 ${sum.trades_inserted} 笔 / 报价 ${sum.quotes_inserted} 条`);
      await refreshAllDirectories();
      state.page = "market_replay";
      await loadReplayData();
    } catch (err) {
      setActionFeedback("err", `构建真实索引失败：${String(err)}`);
      render();
    }
  });
  document.querySelectorAll<HTMLButtonElement>(".btn-import-one").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const idx = Number(btn.dataset.fileIdx ?? -1);
      const file = state.dataInsp?.exported_files[idx];
      if (!file) return;
      try {
        const sum = await importRealFilesToIndex({
          dataRoot: state.dataRoot,
          revisionId: state.dataInsp?.revision_id ?? null,
          filePaths: [file.file_path],
          appendExisting: true,
        });
        bumpSessionAndClearStale();
        if (sum.markets.length) state.market = sum.markets[0];
        if (sum.symbols.length) state.symbol = sum.symbols[0];
        setActionFeedback("ok", `已导入 ${file.file_name}（L2 ${sum.l2_frames_inserted} / 成交 ${sum.trades_inserted}）`);
        await refreshAllDirectories();
        state.page = "market_replay";
        await loadReplayData();
      } catch (err) {
        setActionFeedback("err", `导入失败：${String(err)}`);
        render();
      }
    });
  });

  // Recorder MCP actions (FIXED: manage_local_cache uses action="inspect", verify=true!)
  document.getElementById("btn-rec-overview")?.addEventListener("click", () =>
    void runTool("recorder", "query_market_overview", { market: state.market.toLowerCase(), symbol: state.symbol }),
  );
  document.getElementById("btn-rec-cache-inspect")?.addEventListener("click", () =>
    void runTool("recorder", "manage_local_cache", { action: "inspect", verify: true }),
  );
  document.getElementById("btn-rec-cache-estimate")?.addEventListener("click", () =>
    void runTool("recorder", "manage_local_cache", {
      action: "estimate",
      market: state.market.toLowerCase(),
      symbols: [state.symbol],
    }),
  );
  document.getElementById("btn-rec-prefetch")?.addEventListener("click", () =>
    void runTool("recorder", "manage_local_cache", {
      action: "prefetch",
      market: state.market.toLowerCase(),
      symbols: [state.symbol],
    }),
  );
  document.getElementById("btn-rec-jobs")?.addEventListener("click", () =>
    void runTool("recorder", "manage_local_cache", { action: "jobs" }),
  );
  document.getElementById("btn-res-inspect")?.addEventListener("click", () =>
    void runTool("research", "inspect_datasets", {}),
  );

  // Page 2: Market Replay handlers
  document.getElementById("sel-market")?.addEventListener("change", (ev) => {
    state.market = (ev.target as HTMLSelectElement).value;
    bumpSessionAndClearStale();
    void loadReplayData();
  });
  document.getElementById("sel-symbol")?.addEventListener("change", (ev) => {
    state.symbol = (ev.target as HTMLSelectElement).value;
    bumpSessionAndClearStale();
    void loadReplayData();
  });
  document.getElementById("sel-compare")?.addEventListener("change", (ev) => {
    state.compareSymbol = (ev.target as HTMLSelectElement).value;
    void loadReplayData(true);
  });
  document.querySelectorAll<HTMLButtonElement>(".track-mode-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const m = btn.dataset.trackMode as ReplayTrackMode;
      if (m && m !== state.trackMode) {
        stopPlayback();
        state.trackMode = m;
        rebuildTimelineSteps();
        void refreshRecentTradesAtCursor(state.sessionVersion).then(() => render());
        render();
      }
    });
  });
  document.getElementById("btn-clock-toggle")?.addEventListener("click", () => {
    state.clockMode = state.clockMode === "strategy_visible" ? "exchange_diagnostic" : "strategy_visible";
    bumpSessionAndClearStale();
    setActionFeedback("ok", `已切换至${ZH.clock[state.clockMode]}，正在按新时钟重新查询…`);
    void loadReplayData();
  });
  document.getElementById("btn-tz-toggle")?.addEventListener("click", () => {
    state.timezone = state.timezone === "UTC" ? "Local" : "UTC";
    render();
  });

  // FIXED: query_orderbook explicitly passes mode="reconstruct", start_utc_ns, end_utc_ns, revision_id!
  document.getElementById("btn-query-orderbook-reconstruct")?.addEventListener("click", () => {
    const startNs = state.timelineStepsNs[0] ?? undefined;
    const endNs = currentCutoffNs() ?? state.timelineStepsNs[state.timelineStepsNs.length - 1] ?? undefined;
    const args: Record<string, unknown> = {
      mode: "reconstruct",
      market: state.market === "USD_M" ? "um_perpetual" : state.market.toLowerCase(),
      symbol: state.symbol,
      top_k: 10,
    };
    if (startNs) args.start_utc_ns = startNs;
    if (endNs) args.end_utc_ns = endNs;
    if (state.dataInsp?.revision_id) args.revision_id = state.dataInsp.revision_id;
    void runTool("recorder", "query_orderbook", args);
  });

  document.getElementById("btn-open-freeze-confirm")?.addEventListener("click", () => {
    state.freezeConfirmOpen = true;
    render();
  });
  document.getElementById("btn-cancel-freeze")?.addEventListener("click", () => {
    state.freezeConfirmOpen = false;
    render();
  });
  document.getElementById("btn-confirm-freeze")?.addEventListener("click", async () => {
    state.freezeConfirmOpen = false;
    const startNs = state.timelineStepsNs[0];
    const endNs = currentCutoffNs();
    const args: Record<string, unknown> = {
      market: state.market === "SPOT" ? "SPOT" : "USD_M_PERPETUAL",
      symbols: [state.symbol],
      streams: state.trackMode === "trade_klines" ? ["agg_trade"] : ["book_ticker", "diff_depth"],
      clock_policy: state.clockMode === "strategy_visible" ? "recorder_receive_utc_ns" : "exchange_event_utc_ns",
    };
    if (startNs) args.start_utc_ns = startNs;
    if (endNs) args.end_utc_ns = endNs;
    if (state.dataInsp?.revision_id) args.revision_id = state.dataInsp.revision_id;
    await runTool("research", "freeze_dataset", args);
  });

  // Playback transport controls
  document.getElementById("btn-play-toggle")?.addEventListener("click", () => {
    if (state.isPlaying) {
      stopPlayback();
      render();
    } else {
      startPlayback();
    }
  });
  document.getElementById("btn-step-prev")?.addEventListener("click", () => {
    stopPlayback();
    if (state.cursorIndex > 0) {
      state.cursorIndex -= 1;
      void refreshRecentTradesAtCursor(state.sessionVersion).then(() => render());
      render();
    }
  });
  document.getElementById("btn-step-next")?.addEventListener("click", () => {
    stopPlayback();
    if (state.cursorIndex < state.timelineStepsNs.length - 1) {
      state.cursorIndex += 1;
      void refreshRecentTradesAtCursor(state.sessionVersion).then(() => render());
      render();
    }
  });
  document.getElementById("sel-speed")?.addEventListener("change", (ev) => {
    state.speedMultiplier = Number((ev.target as HTMLSelectElement).value) || 1;
    if (state.isPlaying) {
      stopPlayback();
      startPlayback();
    } else {
      render();
    }
  });
  document.getElementById("replay-slider")?.addEventListener("input", (ev) => {
    stopPlayback();
    state.cursorIndex = Number((ev.target as HTMLInputElement).value) || 0;
    void refreshRecentTradesAtCursor(state.sessionVersion).then(() => render());
    render();
  });
  document.getElementById("btn-next-gap")?.addEventListener("click", jumpToNextGap);

  // Depth row click details
  document.querySelectorAll<HTMLElement>(".depth-row").forEach((row) => {
    row.addEventListener("click", () => {
      const side = row.dataset.depthSide as "ask" | "bid";
      const level = Number(row.dataset.depthLevel ?? 0);
      const price = Number(row.dataset.px ?? 0);
      const qty = Number(row.dataset.qty ?? 0);
      const cumQty = Number(row.dataset.cum ?? 0);
      state.selectedDepthRow = { side, level, price, qty, cumQty, notional: price * qty };
      render();
    });
  });

  // Canvas hover crosshair
  const canvas = document.getElementById("replay-canvas") as HTMLCanvasElement | null;
  if (canvas) {
    canvas.addEventListener("mousemove", (ev) => {
      const rect = canvas.getBoundingClientRect();
      const padL = 74;
      const padR = 54;
      const ratio = (ev.clientX - rect.left - padL) / Math.max(1, rect.width - padL - padR);
      state.hoverXRatio = Math.max(0, Math.min(1, ratio));
      drawCanvasIfVisible();
    });
    canvas.addEventListener("mouseleave", () => {
      state.hoverXRatio = null;
      drawCanvasIfVisible();
    });
  }

  // Advanced Recorder MCP buttons
  document.getElementById("btn-mcp-klines")?.addEventListener("click", () =>
    void runTool("recorder", "query_klines", {
      market: state.market === "USD_M" ? "um_perpetual" : state.market.toLowerCase(),
      symbol: state.symbol,
      interval: "1m",
    }),
  );
  document.getElementById("btn-mcp-trades")?.addEventListener("click", () =>
    void runTool("recorder", "query_trades_and_liquidations", {
      market: state.market === "USD_M" ? "um_perpetual" : state.market.toLowerCase(),
      symbol: state.symbol,
    }),
  );
  document.getElementById("btn-mcp-derivs")?.addEventListener("click", () =>
    void runTool("recorder", "query_derivatives_metrics", {
      market: "um_perpetual",
      symbol: state.symbol,
    }),
  );
  document.getElementById("sel-endpoint")?.addEventListener("change", (ev) => {
    state.selectedEndpointId = (ev.target as HTMLSelectElement).value;
  });
  document.getElementById("endpoint-params")?.addEventListener("input", (ev) => {
    state.endpointParamsJson = (ev.target as HTMLTextAreaElement).value;
  });
  document.getElementById("btn-call-endpoint")?.addEventListener("click", () => {
    try {
      const parsed = JSON.parse(state.endpointParamsJson || "{}") as Record<string, unknown>;
      void runTool("recorder", "query_public_endpoint", {
        endpoint_id: state.selectedEndpointId,
        params: parsed,
      });
    } catch (err) {
      setActionFeedback("err", `公开接口 JSON 参数格式错误：${String(err)}`);
      render();
    }
  });

  // Page 3: Research Workspace handlers
  document.getElementById("btn-step1-register")?.addEventListener("click", () =>
    void runTool("research", "register_experiment", {
      hypothesis: `真实盘口失衡微结构验证 (${state.symbol})`,
      candidate_name: "neutral_bbo_imbalance_v1",
      market: state.market === "SPOT" ? "SPOT" : "USD_M_PERPETUAL",
      symbols: [state.symbol],
    }),
  );
  document.querySelectorAll<HTMLButtonElement>(".btn-select-exp").forEach((btn) => {
    btn.addEventListener("click", () => {
      const expId = btn.dataset.expId;
      if (!expId) return;
      void runTool("research", "select_experiment", {
        experiment_id: expId,
        expected_revision: state.wsInsp?.active_revision ?? 0,
      });
    });
  });
  document.getElementById("btn-step2-validate")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets[0]?.dataset_id ?? "");
    const expId = state.wsInsp?.active_experiment_id ?? String(state.wsInsp?.experiments[0]?.experiment_id ?? "");
    void runTool("research", "validate_strategy", { dataset_id: dsId, experiment_id: expId });
  });
  document.getElementById("btn-step3-backtest")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets[0]?.dataset_id ?? "");
    const expId = state.wsInsp?.active_experiment_id ?? String(state.wsInsp?.experiments[0]?.experiment_id ?? "");
    void runTool("research", "run_backtest", { dataset_id: dsId, experiment_id: expId });
  });
  document.getElementById("btn-res-export-feat")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets[0]?.dataset_id ?? "");
    void runTool("research", "export_features", { dataset_id: dsId });
  });
  document.getElementById("btn-res-train")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets[0]?.dataset_id ?? "");
    const expId = state.wsInsp?.active_experiment_id ?? String(state.wsInsp?.experiments[0]?.experiment_id ?? "");
    void runTool("research", "train_model", { dataset_id: dsId, experiment_id: expId });
  });
  document.getElementById("btn-jobs-refresh")?.addEventListener("click", () =>
    void runTool("research", "list_jobs", {}),
  );
  document.querySelectorAll<HTMLButtonElement>(".btn-cancel-job").forEach((btn) => {
    btn.addEventListener("click", () => {
      const jid = btn.dataset.jobId;
      if (jid) void runTool("research", "cancel_job", { job_id: jid });
    });
  });

  // Page 4: History & Compare handlers
  document.querySelectorAll<HTMLButtonElement>(".btn-pick-run").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.selectedRunId = btn.dataset.runId ?? null;
      render();
    });
  });
  document.getElementById("btn-read-artifact")?.addEventListener("click", async (ev) => {
    const rid = (ev.target as HTMLElement).dataset.runId;
    if (!rid) return;
    const res = await runTool("research", "read_artifact", { run_id: rid, cursor: 0, limit: 50 });
    if (res) {
      state.artifactPage = res;
      render();
    }
  });
  document.getElementById("cmp-run-a")?.addEventListener("change", (ev) => {
    state.compareRunIds[0] = (ev.target as HTMLSelectElement).value;
    render();
  });
  document.getElementById("cmp-run-b")?.addEventListener("change", (ev) => {
    state.compareRunIds[1] = (ev.target as HTMLSelectElement).value;
    render();
  });
  document.getElementById("btn-compare-runs")?.addEventListener("click", async () => {
    const res = await runTool("research", "compare_runs", {
      run_id_a: state.compareRunIds[0],
      run_id_b: state.compareRunIds[1],
    });
    if (res) {
      state.compareOutput = res;
      render();
    }
  });
}

// Global keyboard shortcuts for Market Replay (strictly ignored when focus is in input/select/textarea!)
window.addEventListener("keydown", (ev) => {
  if (state.page !== "market_replay") return;
  const tag = (ev.target as HTMLElement | null)?.tagName?.toUpperCase() ?? "";
  if (["INPUT", "TEXTAREA", "SELECT", "BUTTON"].includes(tag)) return;
  if (ev.code === "Space") {
    ev.preventDefault();
    if (state.isPlaying) {
      stopPlayback();
      render();
    } else {
      startPlayback();
    }
  } else if (ev.code === "ArrowLeft") {
    ev.preventDefault();
    stopPlayback();
    if (state.cursorIndex > 0) {
      state.cursorIndex -= 1;
      void refreshRecentTradesAtCursor(state.sessionVersion).then(() => render());
      render();
    }
  } else if (ev.code === "ArrowRight") {
    ev.preventDefault();
    stopPlayback();
    if (state.cursorIndex < state.timelineStepsNs.length - 1) {
      state.cursorIndex += 1;
      void refreshRecentTradesAtCursor(state.sessionVersion).then(() => render());
      render();
    }
  }
});

async function bootstrap(): Promise<void> {
  state.cfg = await getInitialConfig();
  state.caps = await getAlignedCapabilities();
  state.dataRoot = state.cfg.default_data_root;
  state.workspaceRoot = state.cfg.default_workspace_root;
  await refreshAllDirectories();
}

void bootstrap();
