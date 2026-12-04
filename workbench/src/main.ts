import "./styles.css";

import {
  cancelBackgroundTask,
  diagnoseToolchain,
  getAlignedCapabilities,
  getBackgroundTasks,
  getInitialConfig,
  importLocalBrowserFiles,
  inspectDataRoot,
  inspectIndexInventory,
  inspectResearchWorkspace,
  isTauriRuntime,
  listBenchmarkSuites,
  mcpCallTool,
  mcpDisconnect,
  pickFilesDialog,
  pickFolderDialog,
  queryChartWindow,
  queryL2AsOf,
  queryL2Frames,
  queryLiquidations,
  queryRecentTrades,
  queryTradeAnalytics,
  queryTradeKlines,
  runIsolatedBenchmark,
  startArchiveIndexTask,
  startBrowserImportTask,
  startImportTask,
} from "./api";
import { ZH, zhStatus } from "./i18n";
import {
  WorkbenchChartController,
  renderBigTradesScatter,
  type MainChartHoverInfo,
} from "./lwc_chart";
import { getThemeState, initThemeManager, onThemeChange, setThemePreference } from "./theme";
import {
  formatBytes,
  formatNsShortTime,
  formatNsTimestamp,
  formatUsdt,
  toRecorderMarket,
  toResearchMarket,
  type AlignedCapabilityManifest,
  type BackgroundTaskSnapshot,
  type BenchmarkReport,
  type ChartWindowResponse,
  type ClockMode,
  type DataRootInspection,
  type DownloadPlanPreview,
  type IndexInventory,
  type L2AsOfResponse,
  type L2FramesResponse,
  type LiquidationsResponse,
  type PageId,
  type RecentTradeRecord,
  type ReplayTrackMode,
  type ResearchWorkspaceInspection,
  type ResolvedTheme,
  type SuiteCatalogEntry,
  type ThemePreference,
  type TimezoneMode,
  type ToolchainDiagnostics,
  type TradeAnalyticsResponse,
  type TradeKlinesResponse,
  type ViewMode,
  type WorkbenchConfig,
} from "./types";

function esc(v: unknown): string {
  return String(v ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function isoToNs(isoLocal: string): string | null {
  if (!isoLocal || !isoLocal.trim()) return null;
  const s = isoLocal.trim().endsWith("Z") ? isoLocal.trim() : `${isoLocal.trim()}:00Z`;
  const ms = Date.parse(s);
  if (Number.isNaN(ms)) return null;
  return (BigInt(ms) * 1_000_000n).toString();
}

function nsToInputUtc(nsStr: string | null | undefined, fallback: string): string {
  if (!nsStr || nsStr === "0") return fallback;
  try {
    const ms = Number(BigInt(nsStr) / 1_000_000n);
    const d = new Date(ms);
    if (Number.isNaN(d.getTime())) return fallback;
    return d.toISOString().slice(0, 16);
  } catch {
    return fallback;
  }
}

function sanitizeDownloadError(raw: string): { summary: string; detail: string } {
  const cleaned = raw
    .replace(/<!doctype[^>]*>/gi, " ")
    .replace(/<style[\s\S]*?<\/style>/gi, " ")
    .replace(/<script[\s\S]*?<\/script>/gi, " ")
    .replace(/<[^>]+>/g, " ")
    .replace(/\?[^\s"')]+/g, "")
    .replace(/\s+/g, " ")
    .trim();
  const detail = cleaned.length > 400 ? `${cleaned.slice(0, 400)}…` : cleaned;
  const lower = cleaned.toLowerCase();
  if (lower.includes("403") || lower.includes("forbidden")) {
    return {
      summary: "读取远端分区索引失败（HTTP 403 权限拒绝），未创建下载任务。",
      detail,
    };
  }
  if (lower.includes("404") || lower.includes("not found")) {
    return {
      summary: "目标修订或分区清单不存在（HTTP 404），未创建下载任务。",
      detail,
    };
  }
  if (lower.includes("timeout") || lower.includes("deadline") || lower.includes("connect")) {
    return {
      summary: "连接远端 Recorder 归档源超时或网络不可达，未创建下载任务。",
      detail,
    };
  }
  return {
    summary: `下载预览或提交失败：${detail.slice(0, 140) || "未知错误"}`,
    detail,
  };
}

async function sha256Hex(text: string): Promise<string> {
  try {
    if (typeof crypto !== "undefined" && crypto.subtle) {
      const data = new TextEncoder().encode(text);
      const digest = await crypto.subtle.digest("SHA-256", data);
      return Array.from(new Uint8Array(digest))
        .map((b) => b.toString(16).padStart(2, "0"))
        .join("");
    }
  } catch {
    // fallback below
  }
  let h = 2166136261;
  for (let i = 0; i < text.length; i += 1) {
    h ^= text.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return `fnv_${(h >>> 0).toString(16).padStart(8, "0")}`;
}

function deriveArchiveExportScript(researchScript: string): string {
  const sep = researchScript.includes("\\") ? "\\" : "/";
  const idx = researchScript.lastIndexOf(sep);
  if (idx >= 0) {
    return `${researchScript.slice(0, idx + 1)}bq_export_archive_jsonl.py`;
  }
  return "scripts/bq_export_archive_jsonl.py";
}

interface RecorderJobMeta {
  market: string;
  symbol: string;
  streams: string[];
  start_utc_ns: string | null;
  end_utc_ns: string | null;
  revision_id: string | null;
}

interface AppState {
  cfg: WorkbenchConfig | null;
  diag: ToolchainDiagnostics | null;
  caps: AlignedCapabilityManifest | null;
  page: PageId;
  dataRoot: string;
  workspaceRoot: string;
  offline: boolean;
  clockMode: ClockMode;
  viewMode: ViewMode;
  timezone: TimezoneMode;
  trackMode: ReplayTrackMode;
  market: string;
  symbol: string;
  compareSymbol: string;
  showVwap: boolean;
  largeThresholdUsdt: number;
  liqSymbolFilter: string;
  themePref: ThemePreference;
  themeResolved: ResolvedTheme;

  dataInsp: DataRootInspection | null;
  wsInsp: ResearchWorkspaceInspection | null;
  inventory: IndexInventory | null;
  scanStatus: string;

  // Replay & Overview synchronized cursor state
  sessionVersion: number;
  cursorRequestSeq: number;
  fullTimelineStepsNs: string[];
  l2TotalFrames: number;
  l2PageOffset: number;
  cursorIndex: number;
  isPlaying: boolean;
  playbackMode: "market_time" | "event_step";
  speedMultiplier: number;
  playTimer: number | null;
  pausedByModal: boolean;

  quoteData: ChartWindowResponse | null;
  compareData: ChartWindowResponse | null;
  klineData: TradeKlinesResponse | null;
  analyticsData: TradeAnalyticsResponse | null;
  liqData: LiquidationsResponse | null;
  l2Data: L2FramesResponse | null;
  l2AsOf: L2AsOfResponse | null;
  recentTrades: RecentTradeRecord[];
  hoverInfo: MainChartHoverInfo | null;
  selectedDepthRow: { side: "ask" | "bid"; level: number; price: number; qty: number; cumQty: number; notional: number } | null;

  // Background tasks & modal download state
  tasks: BackgroundTaskSnapshot[];
  remoteRecorderJobs: Array<Record<string, unknown>>;
  recorderJobMeta: Record<string, RecorderJobMeta>;
  taskPollTimer: number | null;
  downloadModalOpen: boolean;
  tasksModalOpen: boolean;
  downloadMode: "manual" | "smart_backfill";
  dlMarket: "spot" | "usdm";
  dlSymbol: string;
  dlStreams: Set<string>;
  dlStartUtc: string;
  dlEndUtc: string;
  dlPreview: DownloadPlanPreview | null;
  previewRequestSeq: number;
  dlPreviewLoading: boolean;
  dlSubmitting: boolean;
  lastFocusTriggerId: string | null;

  // Research & Benchmark state
  freezeConfirmOpen: boolean;
  selectedEndpointId: string;
  endpointParamsJson: string;
  selectedRunId: string | null;
  artifactKind: string;
  artifactPage: Record<string, unknown> | null;
  compareRunIds: [string, string];
  compareResult: Record<string, unknown> | null;
  benchSuites: SuiteCatalogEntry[];
  benchSelectedSuite: string;
  benchReadonlyInput: string;
  benchRunning: boolean;
  benchReport: BenchmarkReport | null;

  lastMcpResult: Record<string, unknown> | null;
  actionFeedback: { level: "ok" | "warn" | "err"; message: string } | null;
}

const initTheme = initThemeManager();

const state: AppState = {
  cfg: null,
  diag: null,
  caps: null,
  page: "market_overview",
  dataRoot: "",
  workspaceRoot: "",
  offline: true,
  clockMode: "strategy_visible",
  viewMode: "historical_full_window",
  timezone: "UTC",
  trackMode: "trade_klines",
  market: "USD_M",
  symbol: "BTCUSDT",
  compareSymbol: "",
  showVwap: true,
  largeThresholdUsdt: 100_000,
  liqSymbolFilter: "CURRENT",
  themePref: initTheme.pref,
  themeResolved: initTheme.resolved,

  dataInsp: null,
  wsInsp: null,
  inventory: null,
  scanStatus: "就绪：可打开本地真实数据目录、导入 JSONL/CSV，或点击右上角“下载数据”。",

  sessionVersion: 0,
  cursorRequestSeq: 0,
  fullTimelineStepsNs: [],
  l2TotalFrames: 0,
  l2PageOffset: 0,
  cursorIndex: 0,
  isPlaying: false,
  playbackMode: "event_step",
  speedMultiplier: 1,
  playTimer: null,
  pausedByModal: false,

  quoteData: null,
  compareData: null,
  klineData: null,
  analyticsData: null,
  liqData: null,
  l2Data: null,
  l2AsOf: null,
  recentTrades: [],
  hoverInfo: null,
  selectedDepthRow: null,

  tasks: [],
  remoteRecorderJobs: [],
  recorderJobMeta: {},
  taskPollTimer: null,
  downloadModalOpen: false,
  tasksModalOpen: false,
  downloadMode: "manual",
  dlMarket: "usdm",
  dlSymbol: "BTCUSDT",
  dlStreams: new Set(["agg_trade", "book_ticker"]),
  dlStartUtc: "2026-11-15T14:24",
  dlEndUtc: "2026-11-15T15:24",
  dlPreview: null,
  previewRequestSeq: 0,
  dlPreviewLoading: false,
  dlSubmitting: false,
  lastFocusTriggerId: null,

  freezeConfirmOpen: false,
  selectedEndpointId: "",
  endpointParamsJson: "{}",
  selectedRunId: null,
  artifactKind: "fills",
  artifactPage: null,
  compareRunIds: ["", ""],
  compareResult: null,
  benchSuites: [],
  benchSelectedSuite: "synthetic_1m_quote_rollup",
  benchReadonlyInput: "",
  benchRunning: false,
  benchReport: null,

  lastMcpResult: null,
  actionFeedback: null,
};

const chartCtrl = new WorkbenchChartController();

function setFeedback(level: "ok" | "warn" | "err", message: string): void {
  state.actionFeedback = { level, message };
}

function stopPlayback(): void {
  if (state.playTimer !== null) {
    window.clearTimeout(state.playTimer);
    state.playTimer = null;
  }
  state.isPlaying = false;
}

function activeCutoffNs(): string | null {
  if (state.viewMode !== "causal_replay") return null;
  if (!state.fullTimelineStepsNs.length) return null;
  const idx = Math.max(0, Math.min(state.cursorIndex, state.fullTimelineStepsNs.length - 1));
  return state.fullTimelineStepsNs[idx] ?? null;
}

function bumpSession(): number {
  stopPlayback();
  state.sessionVersion += 1;
  state.cursorRequestSeq += 1;
  state.quoteData = null;
  state.compareData = null;
  state.klineData = null;
  state.analyticsData = null;
  state.liqData = null;
  state.l2Data = null;
  state.l2AsOf = null;
  state.recentTrades = [];
  state.fullTimelineStepsNs = [];
  state.l2TotalFrames = 0;
  state.l2PageOffset = 0;
  state.cursorIndex = 0;
  state.hoverInfo = null;
  state.selectedDepthRow = null;
  return state.sessionVersion;
}

function isRecorderJobActive(job: Record<string, unknown>): boolean {
  const st = String(job.status ?? job.state ?? "").toLowerCase();
  return st === "queued" || st === "running" || st === "in_progress";
}

async function pollTasksOnce(): Promise<void> {
  try {
    state.tasks = await getBackgroundTasks();
    const hasActiveRecorder = state.remoteRecorderJobs.some(isRecorderJobActive);
    if (isTauriRuntime() && state.cfg && (hasActiveRecorder || state.tasksModalOpen)) {
      await refreshRemoteRecorderJobs(false);
    }
    const localActive = state.tasks.some((t) => ["queued", "running", "cancel_requested"].includes(t.state));
    const remoteActive = state.remoteRecorderJobs.some(isRecorderJobActive);
    if (!localActive && !remoteActive && state.taskPollTimer !== null) {
      window.clearInterval(state.taskPollTimer);
      state.taskPollTimer = null;
    }
    updateTopbarTaskBadge();
    if (state.tasksModalOpen) renderTasksDialogBody();
  } catch {
    // ignore transient poll errors
  }
}

function ensureTaskPolling(): void {
  if (state.taskPollTimer === null) {
    state.taskPollTimer = window.setInterval(() => {
      void pollTasksOnce();
    }, 800);
  }
}

function updateTopbarTaskBadge(): void {
  const btn = document.getElementById("btn-open-tasks");
  if (!btn) return;
  const localRunning = state.tasks.filter((t) =>
    ["queued", "running", "cancel_requested"].includes(t.state),
  ).length;
  const remoteRunning = state.remoteRecorderJobs.filter(isRecorderJobActive).length;
  const runningCount = localRunning + remoteRunning;
  const localFailed = state.tasks.filter((t) => t.state === "failed").length;
  const remoteFailed = state.remoteRecorderJobs.filter(
    (j) => String(j.status ?? j.state ?? "").toLowerCase() === "failed",
  ).length;
  const failedCount = localFailed + remoteFailed;
  const label = runningCount > 0 ? `任务 (${runningCount} 运行中)` : failedCount > 0 ? `任务 (${failedCount} 失败)` : "任务";
  btn.textContent = label;
  btn.classList.toggle("danger", failedCount > 0 && runningCount === 0);
}

async function refreshAllDirectories(): Promise<void> {
  const ver = state.sessionVersion;
  state.scanStatus = "正在扫描并校验本地数据目录与研究工作区…";
  renderPage();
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
      const preferred = state.inventory.markets.find((m) => m !== "UNKNOWN") ?? state.inventory.markets[0];
      state.market = preferred;
    }
    if (state.inventory.symbols.length && !state.inventory.symbols.includes(state.symbol)) {
      const preferred = state.inventory.symbols.find((s) => s !== "UNKNOWN") ?? state.inventory.symbols[0];
      state.symbol = preferred;
    }
    if (!state.selectedRunId && wi.runs.length > 0) {
      state.selectedRunId = String(wi.runs[0].run_id ?? "");
    }
    state.scanStatus = `目录核验完成（${di.source_kind}）：已校验 ${di.verified_chunks_total}/${di.indexed_chunks_total} · 解码 ${di.decoded_chunks_total} · 盘口可接桥 ${di.book_bridgeable_chunks_total} · 导出文件 ${di.exported_files.length}`;
  } catch (err) {
    if (ver !== state.sessionVersion) return;
    state.scanStatus = `目录扫描失败：${String(err)}`;
  }
  renderPage();
}

/**
 * Rebuilds the full timeline step list for the selected track without leaking future values into rendered charts.
 * Includes the natural minute open BEFORE the first received trade so dragging to step 0 strictly proves 0 trades!
 */
async function buildTimelineStepsForCurrentTrack(ver: number): Promise<void> {
  const revId = state.dataInsp?.revision_id ?? null;
  const [fullKlines, fullL2, fullQuotes] = await Promise.all([
    queryTradeKlines({
      dataRoot: state.dataRoot,
      revisionId: revId,
      market: state.market,
      symbol: state.symbol,
      intervalNs: "60000000000",
      clockMode: state.clockMode,
      visibleCutoffNs: null,
    }),
    queryL2Frames({
      dataRoot: state.dataRoot,
      revisionId: revId,
      market: state.market,
      symbol: state.symbol,
      clockMode: state.clockMode,
      visibleCutoffNs: null,
      limit: 5000,
    }),
    queryChartWindow({
      dataRoot: state.dataRoot,
      revisionId: revId,
      market: state.market,
      symbol: state.symbol,
      maxBuckets: 480,
      clockMode: state.clockMode,
      visibleCutoffNs: null,
    }),
  ]);
  if (ver !== state.sessionVersion) return;

  // Auto-select available track if current track is empty
  if (state.trackMode === "trade_klines" && !fullKlines.bars.length && fullL2.frames.length) {
    state.trackMode = "l2_orderbook";
  } else if (state.trackMode === "l2_orderbook" && !fullL2.frames.length && fullKlines.bars.length) {
    state.trackMode = "trade_klines";
  }

  state.l2TotalFrames = fullL2.total_frames_in_window;
  const steps = new Set<string>();
  if (state.trackMode === "l2_orderbook" && fullL2.total_frames_in_window > 0) {
    const pushL2Steps = (frames: L2FramesResponse["frames"]) => {
      for (const f of frames) {
        const ts = state.clockMode === "exchange_diagnostic" ? f.exch_ts_ns : f.ts_ns;
        if (ts) steps.add(ts);
      }
    };
    pushL2Steps(fullL2.frames);
    const total = fullL2.total_frames_in_window;
    const pageSize = 5000;
    if (total > fullL2.frames.length) {
      if (total <= 100_000) {
        // Exact frame-by-frame pagination all the way to the true long-window tail (e.g., 7,012 frames).
        for (let offset = fullL2.frames.length; offset < total; offset += pageSize) {
          const nextPage = await queryL2Frames({
            dataRoot: state.dataRoot,
            revisionId: revId,
            market: state.market,
            symbol: state.symbol,
            clockMode: state.clockMode,
            visibleCutoffNs: null,
            limit: pageSize,
            offset,
          });
          if (ver !== state.sessionVersion) return;
          if (!nextPage.frames.length) break;
          pushL2Steps(nextPage.frames);
        }
      } else {
        // Very long window (>100k frames): sample evenly spaced pages + always include exact tail page.
        const maxExtraPages = 19;
        const stride = Math.max(pageSize, Math.floor((total - pageSize) / maxExtraPages));
        const offsets = new Set<number>();
        for (let off = pageSize; off < total - pageSize; off += stride) {
          offsets.add(off);
        }
        offsets.add(Math.max(0, total - pageSize));
        for (const offset of Array.from(offsets).sort((a, b) => a - b)) {
          const nextPage = await queryL2Frames({
            dataRoot: state.dataRoot,
            revisionId: revId,
            market: state.market,
            symbol: state.symbol,
            clockMode: state.clockMode,
            visibleCutoffNs: null,
            limit: pageSize,
            offset,
          });
          if (ver !== state.sessionVersion) return;
          pushL2Steps(nextPage.frames);
        }
      }
    }
    if (fullL2.t1_ns && fullL2.t1_ns !== "0") {
      steps.add(fullL2.t1_ns);
    }
  } else if (state.trackMode === "trade_klines" && fullKlines.bars.length) {
    // Include each minute open AND each minute close (plus first trade receive time if available)
    // so step 0 at minute open (e.g. 14:24:00.000 UTC) occurs BEFORE the first received trade!
    for (const b of fullKlines.bars) {
      steps.add(b.open_ts_ns);
      // Mid-minute sample step + close step so users can watch forming bars grow trade-by-trade!
      const openBig = BigInt(b.open_ts_ns);
      const closeBig = BigInt(b.close_ts_ns);
      steps.add((openBig + (closeBig - openBig) / 2n).toString());
      steps.add((closeBig - 1n).toString());
    }
    if (fullKlines.t1_ns && fullKlines.t1_ns !== "0") {
      steps.add(fullKlines.t1_ns);
    }
  } else if (fullQuotes.points.length) {
    for (const p of fullQuotes.points) {
      steps.add(p.last_ts_ns || p.ts_ns);
    }
  }

  state.fullTimelineStepsNs = Array.from(steps).sort((a, b) => {
    const ba = BigInt(a);
    const bb = BigInt(b);
    return ba < bb ? -1 : ba > bb ? 1 : 0;
  });
  state.cursorIndex = Math.max(0, state.fullTimelineStepsNs.length - 1);

  // Pre-fill download window bounds from real loaded data
  if (state.fullTimelineStepsNs.length > 0) {
    state.dlStartUtc = nsToInputUtc(state.fullTimelineStepsNs[0], state.dlStartUtc);
    state.dlEndUtc = nsToInputUtc(
      state.fullTimelineStepsNs[state.fullTimelineStepsNs.length - 1],
      state.dlEndUtc,
    );
  }
}

/**
 * Fetches ALL visible slices for the EXACT SAME `(selection, viewMode, visibleAt)` snapshot.
 * Protected by monotonic `cursorRequestSeq` so out-of-order/stale async responses are dropped!
 */
async function refreshVisibleSnapshot(fitContent = false): Promise<void> {
  const ver = state.sessionVersion;
  state.cursorRequestSeq += 1;
  const reqSeq = state.cursorRequestSeq;
  const revId = state.dataInsp?.revision_id ?? null;
  const cutNs = activeCutoffNs();
  const l2Cursor =
    cutNs ??
    (state.fullTimelineStepsNs.length
      ? state.fullTimelineStepsNs[state.fullTimelineStepsNs.length - 1]
      : null);
  const l2PageLimit = 2000;
  let l2Offset = 0;
  if (state.trackMode === "l2_orderbook" && state.l2TotalFrames > l2PageLimit) {
    if (state.viewMode === "causal_replay") {
      const approxIdx = Math.min(state.cursorIndex, Math.max(0, state.l2TotalFrames - 1));
      l2Offset = Math.max(0, approxIdx - (l2PageLimit - 1));
    } else {
      // Historical full window: show tail page reaching the final frame of the long window
      l2Offset = Math.max(0, state.l2TotalFrames - l2PageLimit);
    }
  }
  state.l2PageOffset = l2Offset;

  try {
    const [qd, kd, analytics, liq, l2List, recent, l2AsOf, cmp] = await Promise.all([
      queryChartWindow({
        dataRoot: state.dataRoot,
        revisionId: revId,
        market: state.market,
        symbol: state.symbol,
        maxBuckets: 480,
        clockMode: state.clockMode,
        visibleCutoffNs: cutNs,
      }),
      queryTradeKlines({
        dataRoot: state.dataRoot,
        revisionId: revId,
        market: state.market,
        symbol: state.symbol,
        intervalNs: "60000000000",
        clockMode: state.clockMode,
        visibleCutoffNs: cutNs,
      }),
      queryTradeAnalytics({
        dataRoot: state.dataRoot,
        revisionId: revId,
        market: state.market,
        symbol: state.symbol,
        clockMode: state.clockMode,
        visibleCutoffNs: cutNs,
        minBigNotionalUsdt: state.largeThresholdUsdt,
      }),
      queryLiquidations({
        dataRoot: state.dataRoot,
        revisionId: revId,
        market: state.market,
        symbol: state.liqSymbolFilter === "ALL" ? null : state.symbol,
        clockMode: state.clockMode,
        visibleCutoffNs: cutNs,
        limit: 20,
      }),
      queryL2Frames({
        dataRoot: state.dataRoot,
        revisionId: revId,
        market: state.market,
        symbol: state.symbol,
        clockMode: state.clockMode,
        visibleCutoffNs: cutNs,
        limit: l2PageLimit,
        offset: l2Offset,
      }),
      queryRecentTrades({
        dataRoot: state.dataRoot,
        revisionId: revId,
        market: state.market,
        symbol: state.symbol,
        clockMode: state.clockMode,
        visibleCutoffNs: cutNs,
        limit: 25,
      }),
      l2Cursor
        ? queryL2AsOf({
            dataRoot: state.dataRoot,
            revisionId: revId,
            market: state.market,
            symbol: state.symbol,
            clockMode: state.clockMode,
            cursorTsNs: l2Cursor,
            maxAgeNs: "30000000000",
          })
        : Promise.resolve(null),
      state.compareSymbol
        ? queryChartWindow({
            dataRoot: state.dataRoot,
            revisionId: revId,
            market: state.market,
            symbol: state.compareSymbol,
            maxBuckets: 480,
            clockMode: state.clockMode,
            visibleCutoffNs: cutNs,
          })
        : Promise.resolve(null),
    ]);

    // Drop stale response if user scrubbed, switched symbol, or changed clock while request was in flight!
    if (ver !== state.sessionVersion || reqSeq !== state.cursorRequestSeq) return;

    state.quoteData = qd;
    state.klineData = kd;
    state.analyticsData = analytics;
    state.liqData = liq;
    state.l2Data = l2List;
    state.recentTrades = recent.trades;
    state.l2AsOf = l2AsOf;
    state.compareData = cmp;

    renderPage(fitContent);
  } catch (err) {
    if (ver !== state.sessionVersion || reqSeq !== state.cursorRequestSeq) return;
    setFeedback("err", `行情查询失败：${String(err)}`);
    renderPage();
  }
}

async function loadFullMarketData(): Promise<void> {
  const ver = state.sessionVersion;
  await buildTimelineStepsForCurrentTrack(ver);
  if (ver !== state.sessionVersion) return;
  await refreshVisibleSnapshot(true);
}

function scheduleNextPlayStep(ver: number): void {
  if (!state.isPlaying || ver !== state.sessionVersion) return;
  if (state.cursorIndex >= state.fullTimelineStepsNs.length - 1) {
    stopPlayback();
    setFeedback("ok", "已回放至当前窗口末尾。");
    renderPage();
    return;
  }

  let delayMs = Math.max(40, Math.floor(380 / state.speedMultiplier));
  if (state.playbackMode === "market_time" && state.cursorIndex + 1 < state.fullTimelineStepsNs.length) {
    try {
      const tCur = BigInt(state.fullTimelineStepsNs[state.cursorIndex]);
      const tNext = BigInt(state.fullTimelineStepsNs[state.cursorIndex + 1]);
      const deltaMs = Number((tNext - tCur) / 1_000_000n);
      delayMs = Math.max(40, Math.min(2000, Math.floor(deltaMs / state.speedMultiplier)));
    } catch {
      // fallback to default step interval
    }
  }

  state.playTimer = window.setTimeout(() => {
    if (!state.isPlaying || ver !== state.sessionVersion) return;
    state.cursorIndex = Math.min(state.fullTimelineStepsNs.length - 1, state.cursorIndex + 1);
    void refreshVisibleSnapshot(false).then(() => {
      scheduleNextPlayStep(ver);
    });
  }, delayMs);
}

function startPlayback(): void {
  if (!state.fullTimelineStepsNs.length) return;
  state.viewMode = "causal_replay";
  state.pausedByModal = false;
  if (state.cursorIndex >= state.fullTimelineStepsNs.length - 1) {
    state.cursorIndex = 0;
  }
  state.isPlaying = true;
  const ver = state.sessionVersion;
  void refreshVisibleSnapshot(false).then(() => scheduleNextPlayStep(ver));
}

async function runMcpTool(
  server: "recorder" | "research",
  toolName: string,
  args: Record<string, unknown>,
  refreshDir = true,
): Promise<Record<string, unknown> | null> {
  if (!state.cfg) return null;
  if (state.offline && server === "recorder" && toolName === "query_public_endpoint") {
    setFeedback("err", "已阻断：当前为离线模式，禁止访问在线公开接口。");
    renderPage();
    return null;
  }
  setFeedback("warn", `正在调用 ${server}.${toolName}…`);
  renderPage();
  try {
    const res = await mcpCallTool({
      server,
      cfg: state.cfg,
      dataRoot: state.dataRoot,
      workspaceRoot: state.workspaceRoot,
      toolName,
      arguments: args,
    });
    state.lastMcpResult = { server, tool: toolName, arguments: args, response: res };
    const st = String(res.status ?? "OK").toUpperCase();
    if (st === "BLOCKED" || st === "CONFLICT" || st === "FAILED" || st === "ERROR") {
      setFeedback("err", `${server}.${toolName} 返回 ${zhStatus(st)}：${String(res.error ?? res.reason ?? res.next_action ?? "")}`);
    } else {
      setFeedback("ok", `${server}.${toolName} 执行完成（${zhStatus(st)}）`);
    }
    if (refreshDir) {
      await refreshAllDirectories();
    } else {
      renderPage();
    }
    return res;
  } catch (err) {
    state.lastMcpResult = { server, tool: toolName, arguments: args, error: String(err) };
    setFeedback("err", `调用 ${server}.${toolName} 失败：${String(err)}`);
    renderPage();
    return null;
  }
}

// ---------------------------------------------------------------------------
// Same-Window <dialog> Download & Smart Backfill Workflow (Phase 2)
// ---------------------------------------------------------------------------
function openDownloadModal(triggerId: string): void {
  state.lastFocusTriggerId = triggerId;
  if (state.isPlaying) {
    stopPlayback();
    state.pausedByModal = true;
  }
  const recMkt = toRecorderMarket(state.market);
  if (recMkt) state.dlMarket = recMkt;
  if (state.symbol && state.symbol !== "UNKNOWN") state.dlSymbol = state.symbol;
  state.downloadModalOpen = true;
  renderDownloadDialogBody();
  const dlg = document.getElementById("download-dialog") as HTMLDialogElement | null;
  if (dlg && !dlg.open) {
    dlg.showModal();
  }
}

function invalidateDownloadPreview(): void {
  state.previewRequestSeq += 1;
  state.dlPreviewLoading = false;
  state.dlPreview = null;
  const submitBtn = document.getElementById("btn-dl-submit") as HTMLButtonElement | null;
  if (submitBtn) submitBtn.disabled = true;
}

function closeDownloadModal(): void {
  state.downloadModalOpen = false;
  state.previewRequestSeq += 1;
  state.dlPreviewLoading = false;
  const dlg = document.getElementById("download-dialog") as HTMLDialogElement | null;
  if (dlg?.open) dlg.close();
  if (state.pausedByModal) {
    setFeedback("warn", "回放已在打开下载面板时自动暂停，收起后保持暂停状态。");
    renderPage();
  }
  if (state.lastFocusTriggerId) {
    document.getElementById(state.lastFocusTriggerId)?.focus();
  }
}

function openTasksModal(triggerId: string): void {
  state.lastFocusTriggerId = triggerId;
  state.tasksModalOpen = true;
  void pollTasksOnce();
  renderTasksDialogBody();
  const dlg = document.getElementById("tasks-dialog") as HTMLDialogElement | null;
  if (dlg && !dlg.open) dlg.showModal();
}

function closeTasksModal(): void {
  state.tasksModalOpen = false;
  const dlg = document.getElementById("tasks-dialog") as HTMLDialogElement | null;
  if (dlg?.open) dlg.close();
  if (state.lastFocusTriggerId) {
    document.getElementById(state.lastFocusTriggerId)?.focus();
  }
}

async function computeDownloadPreview(): Promise<void> {
  state.previewRequestSeq += 1;
  const reqSeq = state.previewRequestSeq;
  const asOfNow = new Date().toISOString();
  const sym = state.dlSymbol.trim().toUpperCase();
  const streams = Array.from(state.dlStreams).filter((s) => !(state.dlMarket === "spot" && s === "liquidation"));
  if (!streams.length) {
    state.dlPreviewLoading = false;
    state.dlPreview = {
      mode: state.downloadMode,
      as_of_now_utc: asOfNow,
      market: state.dlMarket,
      symbol: sym,
      streams: [],
      include_baseline: false,
      start_utc_ns: "0",
      end_utc_ns: "0",
      revision_id: state.dataInsp?.revision_id ?? null,
      offline: state.offline,
      request_arguments: {},
      estimate_response: null,
      plan_digest: "",
      summary_text: "",
      error: "请至少选择一条数据流。",
    };
    renderDownloadDialogBody();
    return;
  }

  const startNs = isoToNs(state.dlStartUtc);
  const endNs =
    state.downloadMode === "smart_backfill"
      ? (BigInt(Date.now()) * 1_000_000n).toString()
      : isoToNs(state.dlEndUtc);

  if (!startNs || !endNs || BigInt(endNs) <= BigInt(startNs)) {
    state.dlPreviewLoading = false;
    state.dlPreview = {
      mode: state.downloadMode,
      as_of_now_utc: asOfNow,
      market: state.dlMarket,
      symbol: sym,
      streams,
      include_baseline: streams.includes("diff_depth"),
      start_utc_ns: startNs ?? "0",
      end_utc_ns: endNs ?? "0",
      revision_id: state.dataInsp?.revision_id ?? null,
      offline: state.offline,
      request_arguments: {},
      estimate_response: null,
      plan_digest: "",
      summary_text: "",
      error: "时间范围无效：终点 UTC 必须严格晚于起点 UTC。",
    };
    renderDownloadDialogBody();
    return;
  }

  const includeBaseline = streams.includes("diff_depth");
  const reqArgs: Record<string, unknown> = {
    action: "estimate",
    market: state.dlMarket,
    symbols: [sym],
    streams,
    start_utc_ns: startNs,
    end_utc_ns: endNs,
    include_baseline: includeBaseline,
    offline: state.offline,
  };
  // In offline mode, bind local revision_id if present; in online mode, let Recorder resolve the latest immutable revision
  // and then strictly lock that resolved revision_id onto the preview & subsequent prefetch submission!
  if (state.offline && state.dataInsp?.revision_id) {
    reqArgs.revision_id = state.dataInsp.revision_id;
  }

  state.dlPreviewLoading = true;
  state.dlPreview = null;
  renderDownloadDialogBody();

  let estResp: Record<string, unknown> | null = null;
  let estErr: string | null = null;
  let estErrDetail: string | null = null;
  if (isTauriRuntime() && state.cfg) {
    try {
      estResp = await mcpCallTool({
        server: "recorder",
        cfg: state.cfg,
        dataRoot: state.dataRoot,
        workspaceRoot: state.workspaceRoot,
        toolName: "manage_local_cache",
        arguments: reqArgs,
      });
    } catch (e) {
      const sanitized = sanitizeDownloadError(String(e));
      estErr = sanitized.summary;
      estErrDetail = sanitized.detail;
    }
  }

  // Drop stale async response if user changed any parameter, toggled offline, closed modal, or clicked preview again!
  if (reqSeq !== state.previewRequestSeq) return;
  state.dlPreviewLoading = false;

  if (estResp && !estErr) {
    const respStatus = String(estResp.status ?? "").toUpperCase();
    if (respStatus === "ERROR" || respStatus === "BLOCKED" || respStatus === "FAILED") {
      const sanitized = sanitizeDownloadError(String(estResp.error ?? estResp.reason ?? estResp.message ?? respStatus));
      estErr = sanitized.summary;
      estErrDetail = sanitized.detail;
    }
  }

  const nestedEst =
    estResp && typeof estResp.estimate === "object" && estResp.estimate !== null
      ? (estResp.estimate as Record<string, unknown>)
      : null;

  const numOrNull = (v: unknown): number | null => {
    if (typeof v === "number" && Number.isFinite(v)) return v;
    if (typeof v === "string" && v.trim() !== "" && Number.isFinite(Number(v))) return Number(v);
    return null;
  };

  const resolvedRevisionId =
    String(nestedEst?.revision_id ?? estResp?.revision_id ?? (state.offline ? state.dataInsp?.revision_id ?? "" : "")).trim() ||
    null;

  // Strictly lock the immutable previewed revision_id into request_arguments so submitDownloadPlan uses the exact same revision!
  const lockedArgs: Record<string, unknown> = { ...reqArgs };
  if (resolvedRevisionId) {
    lockedArgs.revision_id = resolvedRevisionId;
  }

  const downloadChunks = numOrNull(nestedEst?.download_chunks ?? estResp?.missing_chunks ?? estResp?.chunks_to_download);
  const totalJobItems = numOrNull(nestedEst?.total_job_items);
  const alreadyCached = numOrNull(nestedEst?.already_cached_chunks);
  const estDlBytes = numOrNull(nestedEst?.estimated_download_bytes ?? estResp?.estimated_bytes);
  const estRawBytes = numOrNull(nestedEst?.estimated_raw_bytes);
  const estCatBytes = numOrNull(nestedEst?.estimated_catalog_bytes);
  const estManBytes = numOrNull(nestedEst?.estimated_manifest_bytes);
  const unknownSizeCount = numOrNull(nestedEst?.unknown_size_manifest_count);
  const partialCoverage = Boolean(nestedEst?.partial_coverage);
  const pendingOmitted = numOrNull(nestedEst?.pending_omitted_count);
  const gapCount = numOrNull(nestedEst?.gap_count);
  const warmupNote = typeof nestedEst?.warmup_note === "string" ? nestedEst.warmup_note : null;

  const digestFull = await sha256Hex(JSON.stringify(lockedArgs));
  if (reqSeq !== state.previewRequestSeq) return;
  const planDigest = `sha256:${digestFull.slice(0, 12)}`;

  let summaryText: string;
  if (estResp && !estErr) {
    const chunksPart =
      downloadChunks !== null
        ? `待下载分块 ${downloadChunks.toLocaleString()}${alreadyCached !== null ? `（已缓存 ${alreadyCached.toLocaleString()}）` : ""}${totalJobItems !== null ? ` · 总任务项 ${totalJobItems.toLocaleString()}` : ""}`
        : "待下载分块 未知";
    const bytesPart =
      estDlBytes !== null
        ? `预计净下载 ${formatBytes(estDlBytes)}${estManBytes && estManBytes > 0 ? `（含 sidecar 清单 ${formatBytes(estManBytes)}）` : ""}${unknownSizeCount && unknownSizeCount > 0 ? `（另有 ${unknownSizeCount} 个未报大小清单项）` : ""}`
        : "预计净下载 未知";
    const covNote = partialCoverage
      ? ` · 部分覆盖${pendingOmitted ? `（未密封 ${pendingOmitted}）` : ""}${gapCount ? `（缺口 ${gapCount}）` : ""}`
      : "";
    summaryText = `固定截点 ${asOfNow} · 锁定修订 ${resolvedRevisionId ?? "未锁定"} · ${chunksPart} · ${bytesPart}${covNote}（${state.offline ? "离线本地核验，0 次网络请求" : "在线估算完成"}）`;
  } else {
    summaryText = `固定截点 ${asOfNow} · ${state.dlMarket.toUpperCase()} ${sym} [${streams.join(", ")}]${includeBaseline ? "（含 L2 快照基线依赖）" : ""} · ${state.offline ? "当前为离线模式（0 次网络请求）" : "浏览器预览可保存离线估算请求 JSON"}`;
  }

  state.dlPreview = {
    mode: state.downloadMode,
    as_of_now_utc: asOfNow,
    market: state.dlMarket,
    symbol: sym,
    streams,
    include_baseline: includeBaseline,
    start_utc_ns: startNs,
    end_utc_ns: endNs,
    revision_id: resolvedRevisionId,
    offline: state.offline,
    request_arguments: lockedArgs,
    estimate_response: estResp,
    plan_digest: planDigest,
    summary_text: summaryText,
    error: estErr,
    error_detail: estErrDetail,
    download_chunks: downloadChunks,
    total_job_items: totalJobItems,
    already_cached_chunks: alreadyCached,
    estimated_download_bytes: estDlBytes,
    estimated_raw_bytes: estRawBytes,
    estimated_catalog_bytes: estCatBytes,
    unknown_size_manifest_count: unknownSizeCount,
    partial_coverage: partialCoverage,
    pending_omitted_count: pendingOmitted,
    gap_count: gapCount,
    warmup_note: warmupNote,
  };
  renderDownloadDialogBody();
}

async function submitDownloadPlan(): Promise<void> {
  if (!state.dlPreview || state.dlPreview.error || state.dlPreviewLoading || state.dlSubmitting) return;
  if (state.offline) {
    setFeedback("err", "已阻断：离线模式下禁止触发在线下载（HTTP 请求数必须为 0）。请切换至在线模式后再提交。");
    renderDownloadDialogBody();
    renderPage();
    return;
  }
  const preview = state.dlPreview;
  const prefetchArgs: Record<string, unknown> = {
    ...preview.request_arguments,
    action: "prefetch",
    offline: false,
  };
  if (preview.revision_id) {
    prefetchArgs.revision_id = preview.revision_id;
  }
  if (isTauriRuntime() && state.cfg) {
    state.dlSubmitting = true;
    renderDownloadDialogBody();
    try {
      const res = await runMcpTool("recorder", "manage_local_cache", prefetchArgs, false);
      if (res) {
        const jobObj = (res.job && typeof res.job === "object" ? (res.job as Record<string, unknown>) : null) ?? res;
        const jobId = String(jobObj.job_id ?? jobObj.id ?? "");
        if (jobId) {
          state.recorderJobMeta[jobId] = {
            market: preview.market,
            symbol: preview.symbol,
            streams: [...preview.streams],
            start_utc_ns: preview.start_utc_ns,
            end_utc_ns: preview.end_utc_ns,
            revision_id: preview.revision_id,
          };
        }
        await refreshRemoteRecorderJobs(false);
        ensureTaskPolling();
        closeDownloadModal();
        openTasksModal("btn-open-tasks");
      }
    } finally {
      state.dlSubmitting = false;
      if (state.downloadModalOpen) renderDownloadDialogBody();
    }
  } else {
    // Browser preview: export the exact canonical plan JSON
    const blob = new Blob([JSON.stringify({ plan: preview, prefetch_arguments: prefetchArgs }, null, 2)], {
      type: "application/json",
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `download_plan_${preview.market}_${preview.symbol}.json`;
    a.click();
    URL.revokeObjectURL(url);
    setFeedback("ok", "已保存规范下载计划 JSON（桌面端将直接提交至 Recorder Go JobCoordinator）。");
    renderPage();
  }
}

async function refreshRemoteRecorderJobs(rerender = true): Promise<void> {
  if (!isTauriRuntime() || !state.cfg) return;
  try {
    const res = await mcpCallTool({
      server: "recorder",
      cfg: state.cfg,
      dataRoot: state.dataRoot,
      workspaceRoot: state.workspaceRoot,
      toolName: "manage_local_cache",
      arguments: { action: "jobs", offline: state.offline },
    });
    const jobs = Array.isArray(res.jobs) ? (res.jobs as Array<Record<string, unknown>>) : [];
    state.remoteRecorderJobs = jobs;
    if (jobs.some(isRecorderJobActive)) {
      ensureTaskPolling();
    }
    updateTopbarTaskBadge();
    if (rerender && state.tasksModalOpen) renderTasksDialogBody();
  } catch {
    // ignore if recorder binary unavailable
  }
}

// ---------------------------------------------------------------------------
// Rendering helpers
// ---------------------------------------------------------------------------
function renderLegendHtml(): string {
  const cut = activeCutoffNs();
  if (state.trackMode === "trade_klines") {
    const bars = state.klineData?.bars ?? [];
    const targetBar = state.hoverInfo?.bar ?? (bars.length ? bars[bars.length - 1] : null);
    if (!targetBar) {
      return `<span>当前可见范围：<b>0 根 K 线 · 0 笔成交</b>${cut ? `（游标 T = ${esc(formatNsTimestamp(cut, state.timezone))} 之前尚未收到首笔成交）` : ""}</span>`;
    }
    const statusZh =
      targetBar.bar_status === "forming"
        ? '<span class="tag warn">形成中</span>'
        : targetBar.bar_status === "late_revision"
          ? '<span class="tag warn">迟到修订</span>'
          : '<span class="tag ok">已收口</span>';
    return `
      <span>时间 <b>${esc(formatNsShortTime(targetBar.open_ts_ns, state.timezone))}</b></span>
      <span>开 <b>${targetBar.open.toFixed(2)}</b></span>
      <span>高 <b>${targetBar.high.toFixed(2)}</b></span>
      <span>低 <b>${targetBar.low.toFixed(2)}</b></span>
      <span>收 <b>${targetBar.close.toFixed(2)}</b></span>
      <span>量 <b>${targetBar.volume.toFixed(4)}</b></span>
      <span>VWAP <b>${targetBar.vwap.toFixed(2)}</b></span>
      <span>笔数 <b>${targetBar.trade_count}</b></span>
      ${statusZh}
    `;
  }
  const q = state.hoverInfo?.quote ?? state.quoteData?.points[state.quoteData.points.length - 1] ?? null;
  if (!q) return `<span class="sub">当前可见范围无盘口报价点。</span>`;
  return `
    <span>时间 <b>${esc(formatNsShortTime(q.last_ts_ns || q.ts_ns, state.timezone))}</b></span>
    <span>中间价 <b>${q.close.toFixed(2)}</b></span>
    <span>买一 <b>${q.bid.toFixed(2)}</b></span>
    <span>卖一 <b>${q.ask.toFixed(2)}</b></span>
    <span>样本 <b>${q.sample_count}</b></span>
    <span class="tag neutral">${esc(q.source)}</span>
  `;
}

function renderL2LadderCard(): string {
  const asOf = state.l2AsOf;
  const f = asOf?.frame ?? null;

  if (!asOf || asOf.status === "NO_ORDERBOOK") {
    return `
      <article class="card">
        <div class="card-head">
          <h2>十档盘口深度 (L2)</h2>
          <span class="tag neutral">无盘口数据</span>
        </div>
        <div class="card-pad">
          <p class="sub">当前标的尚未导入 L2 盘口帧。可从“数据目录”导入真实盘口归档或通过下载面板补齐。</p>
        </div>
      </article>
    `;
  }

  if (asOf.status === "MISSING_EXCHANGE_TIME") {
    return `
      <article class="card">
        <div class="card-head">
          <h2>十档盘口深度 (L2)</h2>
          <span class="tag warn">缺少交易所时间戳</span>
        </div>
        <div class="card-pad col-stack" style="gap:8px;">
          <div class="note-box warn">${esc(asOf.message ?? "当前 L2 盘口帧缺少原始交易所时间戳（已留空，禁止以接收时间伪造）。")}</div>
          <div class="sub">总帧数 ${asOf.total_frames_for_symbol} · 缺失交易所时间戳 ${asOf.missing_exchange_ts_count ?? asOf.total_frames_for_symbol} 帧 · 请切换“策略可见时间（接收时钟）”查看。</div>
        </div>
      </article>
    `;
  }

  if (!f || asOf.stale) {
    const winRange =
      asOf.available_window_min_ns && asOf.available_window_max_ns
        ? `${formatNsShortTime(asOf.available_window_min_ns, state.timezone)} – ${formatNsShortTime(asOf.available_window_max_ns, state.timezone)} ${state.timezone}`
        : "未知窗口";
    return `
      <article class="card">
        <div class="card-head">
          <h2>十档盘口深度 (L2)</h2>
          <span class="tag warn">${esc(zhStatus(asOf.status))}</span>
        </div>
        <div class="card-pad col-stack" style="gap:8px;">
          <div class="note-box warn">${esc(asOf.message ?? "当前游标时刻无新鲜盘口，已拒绝展示过期旧簿。")}</div>
          <div class="sub">可用盘口实录窗：<span class="mono">${esc(winRange)}</span>（共 ${asOf.total_frames_for_symbol} 帧）</div>
          <div>
            <button id="btn-jump-l2-window" class="sm primary">跳至盘口实录窗口 (${esc(winRange)})</button>
          </div>
        </div>
      </article>
    `;
  }

  const asks = f.asks.slice(0, 10);
  const bids = f.bids.slice(0, 10);
  const asksWithCum = asks.map((lv, idx) => ({
    level: idx + 1,
    px: lv[0],
    qty: lv[1],
    cum: asks.slice(0, idx + 1).reduce((s, x) => s + x[1], 0),
  }));
  const bidsWithCum = bids.map((lv, idx) => ({
    level: idx + 1,
    px: lv[0],
    qty: lv[1],
    cum: bids.slice(0, idx + 1).reduce((s, x) => s + x[1], 0),
  }));
  const maxCum = Math.max(
    1e-9,
    asksWithCum[asksWithCum.length - 1]?.cum ?? 0,
    bidsWithCum[bidsWithCum.length - 1]?.cum ?? 0,
  );
  const ageMs = asOf.age_ns ? (Number(BigInt(asOf.age_ns)) / 1e6).toFixed(1) : "0.0";

  return `
    <article class="card">
      <div class="card-head">
        <h2>十档盘口深度 (L2)</h2>
        <div class="row">
          <span class="tag ok">正常 · 龄 ${esc(ageMs)}ms</span>
          <span class="sub mono">UID ${esc(f.update_id)}</span>
        </div>
      </div>
      <div class="book-table-wrap">
        <table aria-label="十档买卖盘口">
          <thead>
            <tr>
              <th>方向 / 档位</th>
              <th>价格</th>
              <th>数量</th>
              <th>累计量</th>
            </tr>
          </thead>
          <tbody>
            ${asksWithCum
              .slice()
              .reverse()
              .map((r) => {
                const pct = Math.min(100, (r.cum / maxCum) * 100).toFixed(1);
                return `<tr class="book-row-ask depth-row" style="--depth-pct:${pct}%" data-depth-side="ask" data-depth-level="${r.level}" data-px="${r.px}" data-qty="${r.qty}" data-cum="${r.cum}">
                  <td class="down">卖 ${r.level} ▼</td>
                  <td class="mono down">${r.px.toFixed(2)}</td>
                  <td class="mono">${r.qty.toFixed(4)}</td>
                  <td class="mono">${r.cum.toFixed(4)}</td>
                </tr>`;
              })
              .join("")}
          </tbody>
        </table>
      </div>
      <div class="book-spread-bar">
        <span>中间价 <b>${f.mid.toFixed(2)}</b></span>
        <span>价差 <b>${f.spread.toFixed(2)}</b></span>
        <span>前5失衡 <b>${(f.imb5 * 100).toFixed(1)}%</b></span>
      </div>
      <div class="book-table-wrap">
        <table>
          <tbody>
            ${bidsWithCum
              .map((r) => {
                const pct = Math.min(100, (r.cum / maxCum) * 100).toFixed(1);
                return `<tr class="book-row-bid depth-row" style="--depth-pct:${pct}%" data-depth-side="bid" data-depth-level="${r.level}" data-px="${r.px}" data-qty="${r.qty}" data-cum="${r.cum}">
                  <td class="up">买 ${r.level} ▲</td>
                  <td class="mono up">${r.px.toFixed(2)}</td>
                  <td class="mono">${r.qty.toFixed(4)}</td>
                  <td class="mono">${r.cum.toFixed(4)}</td>
                </tr>`;
              })
              .join("")}
          </tbody>
        </table>
      </div>
      ${
        state.selectedDepthRow
          ? `<div class="card-pad sub">已选：${state.selectedDepthRow.side === "bid" ? "买" : "卖"}${state.selectedDepthRow.level} · 价 ${state.selectedDepthRow.price.toFixed(2)} · 量 ${state.selectedDepthRow.qty.toFixed(4)} · 名义额 ${formatUsdt(state.selectedDepthRow.notional)}</div>`
          : `<div class="card-pad sub">接收时刻：${esc(formatNsTimestamp(f.ts_ns, state.timezone))} · 交易所时刻：${f.exch_ts_ns ? esc(formatNsTimestamp(f.exch_ts_ns, state.timezone)) : "缺失（留空）"} · 有效档位 买${bids.length}/卖${asks.length}</div>`
      }
    </article>
  `;
}

function renderMarketPage(): string {
  const isReplayPage = state.page === "market_replay";
  const cut = activeCutoffNs();
  const analytics = state.analyticsData;
  const klines = state.klineData;
  const liq = state.liqData;
  const inv = state.inventory;
  const availableMarkets = inv?.markets.length ? inv.markets : ["USD_M", "SPOT"];
  const availableSymbols = inv?.symbols.length ? inv.symbols : ["BTCUSDT", "ETHUSDT", "SOLUSDT"];

  const hasData =
    (klines?.bars.length ?? 0) > 0 ||
    (state.quoteData?.points.length ?? 0) > 0 ||
    (state.l2Data?.frames.length ?? 0) > 0 ||
    state.fullTimelineStepsNs.length > 0;

  return `
    <div class="card">
      <div class="card-head">
        <div class="row">
          <h2>${esc(state.symbol)} · ${esc(state.market)}</h2>
          <span class="tag ${state.viewMode === "causal_replay" ? "warn" : ""}">${esc(ZH.viewMode[state.viewMode])}</span>
          <span class="tag neutral">${esc(ZH.clock[state.clockMode])}</span>
          ${cut ? `<span class="sub mono">游标 T = ${esc(formatNsTimestamp(cut, state.timezone))}</span>` : ""}
        </div>
        <div class="row">
          <button id="btn-view-full" class="sm" aria-pressed="${state.viewMode === "historical_full_window"}">历史全窗</button>
          <button id="btn-view-causal" class="sm" aria-pressed="${state.viewMode === "causal_replay"}">从此处回放（因果游标）</button>
          <button id="btn-clock-toggle" class="sm" title="切换策略可见接收时钟与交易所诊断时钟">切换时钟</button>
          <label class="row sm">
            <input type="checkbox" id="chk-vwap" ${state.showVwap ? "checked" : ""} /> VWAP
          </label>
        </div>
      </div>
      <div class="card-pad row">
        <label class="sub">市场
          <select id="sel-market">
            ${availableMarkets.map((m) => `<option value="${esc(m)}" ${m === state.market ? "selected" : ""}>${esc(m)}</option>`).join("")}
          </select>
        </label>
        <label class="sub">标的
          <select id="sel-symbol">
            ${availableSymbols.map((s) => `<option value="${esc(s)}" ${s === state.symbol ? "selected" : ""}>${esc(s)}</option>`).join("")}
          </select>
        </label>
        <label class="sub">跨币对比 (%)
          <select id="sel-compare">
            <option value="">无对比</option>
            ${availableSymbols
              .filter((s) => s !== state.symbol)
              .map((s) => `<option value="${esc(s)}" ${s === state.compareSymbol ? "selected" : ""}>${esc(s)}</option>`)
              .join("")}
          </select>
        </label>
        <div class="row" role="group" aria-label="行情轨道">
          <button class="sm track-mode-btn" data-track-mode="trade_klines" aria-pressed="${state.trackMode === "trade_klines"}">真实成交 K 线</button>
          <button class="sm track-mode-btn" data-track-mode="l2_orderbook" aria-pressed="${state.trackMode === "l2_orderbook"}">L2 十档盘口</button>
          <button class="sm track-mode-btn" data-track-mode="quote_mid" aria-pressed="${state.trackMode === "quote_mid"}">盘口中间价</button>
        </div>
        <div class="row" style="margin-left:auto;">
          <input id="browser-file-input" type="file" multiple accept=".jsonl,.ndjson,.csv" style="max-width:210px;" aria-label="导入本地真实 JSONL 或 CSV 文件" />
          <button id="btn-pick-import-files" class="sm">导入本地文件</button>
        </div>
      </div>
    </div>

    ${
      !hasData
        ? `<div class="card card-pad">
             <div class="note-box">当前尚无已索引的真实行情数据。请点击上方“导入本地文件”或右上角“下载数据”载入真实归档（工作台严格禁止生成合成行情）。</div>
           </div>`
        : ""
    }

    <div class="overview-grid">
      <div class="col-stack">
        <article class="card">
          <div class="card-head">
            <h2>价格与成交（${esc(ZH.tracks[state.trackMode])}）</h2>
            <span class="sub">1 分钟自然归桶 · 交易时间归桶 + 接收时钟因果过滤</span>
          </div>
          <div id="chart-legend" class="chart-legend">${renderLegendHtml()}</div>
          ${
            state.trackMode === "l2_orderbook" && state.l2Data?.warning
              ? `<div class="card-pad"><div class="note-box warn">${esc(state.l2Data.warning)}</div></div>`
              : ""
          }
          <div id="lwc-main" class="lwc-main-host" aria-label="行情主图"></div>
          <div class="chart-attribution">
            <span>Charting powered by <a href="https://www.tradingview.com/" target="_blank" rel="noreferrer">TradingView Lightweight Charts™</a> (v5.3.0 · Apache 2.0)</span>
            <span class="mono">${
              state.trackMode === "l2_orderbook" && state.l2Data
                ? `L2 共 ${state.l2Data.total_frames_in_window.toLocaleString()} 帧 · 当前页 ${state.l2PageOffset + 1}–${state.l2PageOffset + state.l2Data.returned_frames}${state.l2Data.missing_exchange_ts_count ? ` · 缺交易所时间戳 ${state.l2Data.missing_exchange_ts_count}` : ""}`
                : klines
                  ? `K 线 ${klines.returned_bars} 根 · 累计成交 ${klines.total_trades_in_window.toLocaleString()} 笔 · 累计量 ${klines.total_volume.toFixed(3)}`
                  : ""
            }</span>
          </div>
        </article>

        <article class="card">
          <div class="card-head">
            <h2>Taker 主动流向与累计净主动额</h2>
            <span class="sub mono">
              ${
                analytics
                  ? `主动买 ${formatUsdt(analytics.total_buy_notional)} · 主动卖 ${formatUsdt(analytics.total_sell_notional)} · 净额 <b class="${analytics.net_taker_notional >= 0 ? "up" : "down"}">${formatUsdt(analytics.net_taker_notional)}</b>`
                  : "—"
              }
            </span>
          </div>
          <div id="lwc-flow" class="lwc-flow-host" aria-label="Taker 主动流向图"></div>
        </article>

        <article class="card">
          <div class="card-head">
            <h2>大单聚合成交分布</h2>
            <div class="row">
              <span class="sub">≥10万: <b>${analytics?.large_100k_count ?? 0}</b> · ≥50万: <b>${analytics?.large_500k_count ?? 0}</b> · ≥100万: <b>${analytics?.large_1m_count ?? 0}</b></span>
              <select id="sel-large-threshold" aria-label="大单阈值">
                <option value="100000" ${state.largeThresholdUsdt === 100000 ? "selected" : ""}>≥ 10 万 USDT</option>
                <option value="500000" ${state.largeThresholdUsdt === 500000 ? "selected" : ""}>≥ 50 万 USDT</option>
                <option value="1000000" ${state.largeThresholdUsdt === 1000000 ? "selected" : ""}>≥ 100 万 USDT</option>
              </select>
            </div>
          </div>
          <canvas id="big-trades-canvas" class="scatter-canvas" aria-label="大单聚合成交散点图"></canvas>
        </article>

        <article class="card">
          <div class="card-head">
            <h2>最大聚合成交 Top 20</h2>
            <span class="sub">按名义额降序 · 严格与当前游标可见前缀同步</span>
          </div>
          <div class="scroll-box">
            <table>
              <thead>
                <tr>
                  <th>时刻 (${esc(state.timezone)})</th>
                  <th>方向</th>
                  <th>成交价</th>
                  <th>数量</th>
                  <th>名义额 (USDT)</th>
                  <th>聚合成交 ID</th>
                </tr>
              </thead>
              <tbody>
                ${
                  (analytics?.top_trades ?? []).length
                    ? (analytics?.top_trades ?? [])
                        .map(
                          (t) => `<tr>
                            <td class="mono">${esc(formatNsShortTime(t.exch_ts_ns, state.timezone))}</td>
                            <td class="${t.buyer_is_maker ? "down" : "up"}">${t.buyer_is_maker ? "主动卖 ▼" : "主动买 ▲"}</td>
                            <td class="mono">${t.price.toFixed(2)}</td>
                            <td class="mono">${t.qty.toFixed(4)}</td>
                            <td class="mono"><b>${formatUsdt(t.notional_usdt)}</b></td>
                            <td class="mono sub">${esc(t.agg_trade_id)}</td>
                          </tr>`,
                        )
                        .join("")
                    : `<tr><td colspan="6" style="text-align:center;" class="sub">当前可见范围无聚合成交记录</td></tr>`
                }
              </tbody>
            </table>
          </div>
        </article>
      </div>

      <aside class="col-stack">
        <article class="card">
          <div class="card-head">
            <h2>当前可见窗口统计</h2>
            <span class="tag">${esc(ZH.viewMode[state.viewMode])}</span>
          </div>
          <div class="card-pad kpi-grid">
            <div class="kpi-box">
              <div class="k-label">累计成交笔数</div>
              <div class="k-val">${(analytics?.total_trades ?? 0).toLocaleString()}</div>
            </div>
            <div class="kpi-box">
              <div class="k-label">累计成交量</div>
              <div class="k-val">${(analytics?.total_volume ?? 0).toFixed(3)}</div>
            </div>
            <div class="kpi-box">
              <div class="k-label">可见 K 线数</div>
              <div class="k-val">${klines?.returned_bars ?? 0}</div>
            </div>
            <div class="kpi-box">
              <div class="k-label">净主动成交额</div>
              <div class="k-val ${(analytics?.net_taker_notional ?? 0) >= 0 ? "up" : "down"}">${formatUsdt(analytics?.net_taker_notional ?? 0)}</div>
            </div>
          </div>
        </article>

        ${renderL2LadderCard()}

        <article class="card">
          <div class="card-head">
            <h2>已观测强平 (forceOrder)</h2>
            <select id="sel-liq-filter" aria-label="强平筛选">
              <option value="CURRENT" ${state.liqSymbolFilter === "CURRENT" ? "selected" : ""}>${esc(state.symbol)}</option>
              <option value="ALL" ${state.liqSymbolFilter === "ALL" ? "selected" : ""}>全部标的 (${liq?.symbols_observed.length ?? 0})</option>
            </select>
          </div>
          <div class="card-pad">
            <div class="sub">已观测 <b>${liq?.total_observed ?? 0}</b> 笔 · 总额 <b>${formatUsdt(liq?.total_notional_usdt ?? 0)}</b></div>
            <div class="sub" style="margin-top:4px;">说明：Binance forceOrder 为按时间片推送的观测快照，不可等同全市场强平总量。</div>
          </div>
          <div class="scroll-box">
            <table>
              <thead>
                <tr><th>标的</th><th>方向</th><th>均价</th><th>已成交/原量</th><th>名义额</th></tr>
              </thead>
              <tbody>
                ${
                  (liq?.records ?? []).length
                    ? (liq?.records ?? [])
                        .slice(0, 12)
                        .map(
                          (r) => `<tr>
                            <td class="mono">${esc(r.symbol)}</td>
                            <td class="${r.side === "SELL" ? "down" : "up"}">${esc(r.side)}</td>
                            <td class="mono">${r.avg_price.toFixed(2)}</td>
                            <td class="mono">${r.filled_qty.toFixed(3)} / ${r.orig_qty.toFixed(3)}</td>
                            <td class="mono">${formatUsdt(r.notional_usdt)}</td>
                          </tr>`,
                        )
                        .join("")
                    : `<tr><td colspan="5" style="text-align:center;" class="sub">当前范围未观测到强平记录</td></tr>`
                }
              </tbody>
            </table>
          </div>
        </article>

        <article class="card">
          <div class="card-head">
            <h2>最近逐笔成交（≤ T）</h2>
            <span class="sub">最多 25 笔</span>
          </div>
          <div class="scroll-box">
            <table>
              <thead>
                <tr><th>时刻</th><th>方向</th><th>价格</th><th>数量</th></tr>
              </thead>
              <tbody>
                ${
                  state.recentTrades.length
                    ? state.recentTrades
                        .map(
                          (t) => `<tr>
                            <td class="mono">${esc(formatNsShortTime(t.ts_ns, state.timezone))}</td>
                            <td class="${t.buyer_is_maker ? "down" : "up"}">${t.buyer_is_maker ? "卖 ▼" : "买 ▲"}</td>
                            <td class="mono">${t.price.toFixed(2)}</td>
                            <td class="mono">${t.qty.toFixed(4)}</td>
                          </tr>`,
                        )
                        .join("")
                    : `<tr><td colspan="4" style="text-align:center;" class="sub">游标 T 之前暂无成交</td></tr>`
                }
              </tbody>
            </table>
          </div>
        </article>
      </aside>
    </div>

    ${
      isReplayPage || state.viewMode === "causal_replay"
        ? `<div class="transport-bar" role="region" aria-label="回放控制条">
            <div class="transport-row">
              <button id="btn-play-toggle" class="primary sm">${state.isPlaying ? "暂停" : "播放"}</button>
              <button id="btn-step-prev" class="sm" ${state.cursorIndex <= 0 ? "disabled" : ""}>上一步</button>
              <button id="btn-step-next" class="sm" ${state.cursorIndex >= state.fullTimelineStepsNs.length - 1 ? "disabled" : ""}>下一步</button>
              <select id="sel-play-mode" class="sm" aria-label="播放推进模式">
                <option value="event_step" ${state.playbackMode === "event_step" ? "selected" : ""}>逐事件步进</option>
                <option value="market_time" ${state.playbackMode === "market_time" ? "selected" : ""}>按市场时间间隔</option>
              </select>
              <select id="sel-speed" class="sm" aria-label="倍速">
                ${[0.5, 1, 2, 5, 10].map((sp) => `<option value="${sp}" ${sp === state.speedMultiplier ? "selected" : ""}>${sp}x</option>`).join("")}
              </select>
              <button id="btn-next-gap" class="sm">跳至下一缺口</button>
              <span class="sub mono" style="margin-left:auto;">第 ${state.fullTimelineStepsNs.length ? state.cursorIndex + 1 : 0}/${state.fullTimelineStepsNs.length} 步 · ${esc(formatNsTimestamp(cut, state.timezone))}</span>
            </div>
            <div class="transport-row">
              <input id="replay-slider" class="transport-slider" type="range" min="0" max="${Math.max(0, state.fullTimelineStepsNs.length - 1)}" value="${state.cursorIndex}" aria-label="因果游标位置" />
              <button id="btn-query-orderbook-reconstruct" class="sm" title="调用 Recorder query_orderbook(mode=reconstruct, depth_levels=10)">重建十档盘口 (MCP)</button>
              <button id="btn-open-freeze-confirm" class="sm primary" title="将当前选区冻结为研究数据集">冻结选区为研究集</button>
            </div>
            ${
              state.freezeConfirmOpen
                ? `<div class="note-box">
                     <b>确认冻结研究数据集：</b> 市场=${esc(state.market)} · 标的=${esc(state.symbol)} · 数据窗 [${esc(formatNsShortTime(state.fullTimelineStepsNs[0], state.timezone))}, ${esc(formatNsShortTime(cut ?? state.fullTimelineStepsNs[state.fullTimelineStepsNs.length - 1], state.timezone))}) · 时钟=${esc(state.clockMode === "strategy_visible" ? "recorder_receive_utc_ns" : "exchange_event_diagnostic")} · 严格完整性=true
                     <div class="row" style="margin-top:8px;">
                       <button id="btn-confirm-freeze" class="sm primary">确认冻结</button>
                       <button id="btn-cancel-freeze" class="sm">取消</button>
                     </div>
                   </div>`
                : ""
            }
          </div>`
        : ""
    }
  `;
}

function renderCatalogPage(): string {
  const di = state.dataInsp;
  return `
    <div class="card">
      <div class="card-head">
        <h2>本地数据目录与逐字节 SHA-256 校验</h2>
        <div class="row">
          <button id="btn-pick-data-root" class="sm">选择数据目录</button>
          <button id="btn-rescan-dirs" class="sm primary">重新校验目录</button>
          <button id="btn-pick-import-files" class="sm">后台导入文件</button>
        </div>
      </div>
      <div class="card-pad col-stack" style="gap:10px;">
        <div class="sub mono">数据根目录：${esc(state.dataRoot)} · 状态：<b>${esc(zhStatus(di?.status))}</b> · ${esc(state.scanStatus)}</div>
        <div class="kpi-grid">
          <div class="kpi-box"><div class="k-label">清单已索引分块</div><div class="k-val">${di?.indexed_chunks_total ?? 0}</div></div>
          <div class="kpi-box"><div class="k-label">本地已缓存原始块</div><div class="k-val">${di?.locally_cached_raw_total ?? 0}</div></div>
          <div class="kpi-box"><div class="k-label">SHA-256 通过</div><div class="k-val up">${di?.verified_chunks_total ?? 0}</div></div>
          <div class="kpi-box"><div class="k-label">完整解压至 EOF</div><div class="k-val up">${di?.decoded_chunks_total ?? 0}</div></div>
          <div class="kpi-box"><div class="k-label">L2 盘口可接桥</div><div class="k-val">${di?.book_bridgeable_chunks_total ?? 0}</div></div>
          <div class="kpi-box"><div class="k-label">损坏分块</div><div class="k-val ${(di?.corrupted_chunks_total ?? 0) > 0 ? "down" : ""}">${di?.corrupted_chunks_total ?? 0}</div></div>
        </div>
        <div class="row">
          <button id="btn-rec-cache-inspect" class="sm">Recorder 缓存检查 (MCP)</button>
          <button id="btn-rec-overview" class="sm">Recorder 行情总览 (MCP)</button>
          <button id="btn-rec-jobs" class="sm">查询 Recorder 任务</button>
          <button id="btn-run-diag" class="sm">工具链自检</button>
        </div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <h2>本地已导出行情文件 (${di?.exported_files.length ?? 0})</h2>
        <span class="sub">点击单文件可通过后台可取消任务导入本地 SQLite v2 索引</span>
      </div>
      <div class="scroll-box">
        <table>
          <thead><tr><th>文件名</th><th>市场/标的</th><th>可用图层</th><th>大小</th><th>SHA-256 (前12位)</th><th>操作</th></tr></thead>
          <tbody>
            ${
              (di?.exported_files ?? []).length
                ? (di?.exported_files ?? [])
                    .map(
                      (f, idx) => `<tr>
                        <td class="mono">${esc(f.file_name)}</td>
                        <td class="mono">${esc(f.market ?? "UNKNOWN")} / ${esc(f.symbol ?? "UNKNOWN")}</td>
                        <td>${f.available_layers.map((l) => `<span class="tag neutral">${esc(l)}</span>`).join(" ")}</td>
                        <td class="mono">${esc(formatBytes(f.size_bytes))}</td>
                        <td class="mono sub">${esc(f.sha256.slice(0, 12))}</td>
                        <td><button class="sm primary btn-import-one" data-file-idx="${idx}">后台导入</button></td>
                      </tr>`,
                    )
                    .join("")
                : `<tr><td colspan="6" style="text-align:center;" class="sub">未检测到导出 JSONL / CSV 文件</td></tr>`
            }
          </tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <h2>独立性能 Benchmark（严格隔离缓存，不污染业务目录）</h2>
        <span class="tag neutral">workbench-bench</span>
      </div>
      <div class="card-pad col-stack" style="gap:8px;">
        <div class="row">
          <select id="sel-bench-suite">
            ${state.benchSuites.map((s) => `<option value="${esc(s.id)}" ${s.id === state.benchSelectedSuite ? "selected" : ""}>${esc(s.id)} (${esc(s.data_origin)})</option>`).join("")}
          </select>
          <button id="btn-run-bench" class="sm primary" ${state.benchRunning ? "disabled" : ""}>${state.benchRunning ? "运行中…" : "运行隔离基准"}</button>
        </div>
        ${state.benchReport ? `<pre class="json-box">${esc(JSON.stringify(state.benchReport, null, 2))}</pre>` : ""}
      </div>
    </div>
  `;
}

function renderResearchPage(): string {
  const wi = state.wsInsp;
  return `
    <div class="card">
      <div class="card-head">
        <h2>研究工作区与实验流水线 (BinanceResearchMCP)</h2>
        <div class="row">
          <button id="btn-pick-ws-root" class="sm">切换研究工作区</button>
          <button id="btn-res-inspect" class="sm">查询数据集</button>
          <button id="btn-jobs-refresh" class="sm">查询研究任务</button>
        </div>
      </div>
      <div class="card-pad col-stack" style="gap:10px;">
        <div class="sub mono">工作区：${esc(state.workspaceRoot)} · 数据集 ${wi?.datasets_count ?? 0} · 实验 ${wi?.experiments_count ?? 0} · 模型 ${wi?.models_count ?? 0} · 回测运行 ${wi?.runs_count ?? 0}</div>
        <div class="row">
          <button id="btn-step1-register" class="sm primary">1. 注册候选实验</button>
          <button id="btn-res-export-feat" class="sm">2. 导出因果特征</button>
          <button id="btn-res-train" class="sm">3. Walk-Forward 训练</button>
          <button id="btn-step2-validate" class="sm">4. 验证策略门禁</button>
          <button id="btn-step3-backtest" class="sm primary">5. 运行 Nautilus 回测（后台任务）</button>
        </div>
        ${state.lastMcpResult ? `<pre class="json-box">${esc(JSON.stringify(state.lastMcpResult, null, 2))}</pre>` : ""}
      </div>
    </div>
  `;
}

function renderHistoryPage(): string {
  const runs = state.wsInsp?.runs ?? [];
  return `
    <div class="card">
      <div class="card-head">
        <h2>历史回测运行与产物追溯 (${runs.length})</h2>
        <button id="btn-rescan-dirs" class="sm">刷新运行记录</button>
      </div>
      <div class="scroll-box">
        <table>
          <thead><tr><th>Run ID</th><th>市场/标的</th><th>状态</th><th>策略/候选</th><th>操作</th></tr></thead>
          <tbody>
            ${
              runs.length
                ? runs
                    .map(
                      (r) => `<tr>
                        <td class="mono">${esc(r.run_id)}</td>
                        <td class="mono">${esc(r.market ?? "")} / ${esc(r.symbol ?? "")}</td>
                        <td><span class="tag">${esc(zhStatus(String(r.status ?? "")))}</span></td>
                        <td class="mono sub">${esc(r.candidate_id ?? "")}</td>
                        <td><button class="sm btn-read-run" data-run-id="${esc(r.run_id)}">读取成交产物</button></td>
                      </tr>`,
                    )
                    .join("")
                : `<tr><td colspan="5" style="text-align:center;" class="sub">当前研究工作区暂无历史运行记录</td></tr>`
            }
          </tbody>
        </table>
      </div>
      ${state.artifactPage ? `<div class="card-pad"><pre class="json-box">${esc(JSON.stringify(state.artifactPage, null, 2))}</pre></div>` : ""}
    </div>
  `;
}

function renderDownloadDialogBody(): void {
  const host = document.getElementById("download-dialog-content");
  if (!host) return;
  const pv = state.dlPreview;
  host.innerHTML = `
    <div class="card-head">
      <h2 id="download-dialog-title">同窗下载与智能补齐</h2>
      <span class="tag ${state.offline ? "warn" : "ok"}">${state.offline ? "离线模式（0 网络请求）" : "在线模式"}</span>
    </div>
    <div class="dialog-body">
      <div class="row" role="group" aria-label="下载模式">
        <button id="btn-dl-mode-manual" class="sm" aria-pressed="${state.downloadMode === "manual"}">手动选择时间窗</button>
        <button id="btn-dl-mode-smart" class="sm" aria-pressed="${state.downloadMode === "smart_backfill"}">智能补齐到现在</button>
      </div>

      <div class="field-grid">
        <label class="field">市场（规范 Recorder 枚举）
          <select id="dl-market">
            <option value="usdm" ${state.dlMarket === "usdm" ? "selected" : ""}>USD-M 永续 (usdm)</option>
            <option value="spot" ${state.dlMarket === "spot" ? "selected" : ""}>现货 (spot)</option>
          </select>
        </label>
        <label class="field">交易对
          <input id="dl-symbol" type="text" value="${esc(state.dlSymbol)}" maxlength="24" />
        </label>
      </div>

      <fieldset class="stream-group">
        <legend>数据流（多选）</legend>
        <label><input type="checkbox" class="dl-stream-chk" value="agg_trade" ${state.dlStreams.has("agg_trade") ? "checked" : ""} /> 聚合成交 (agg_trade)</label>
        <label><input type="checkbox" class="dl-stream-chk" value="book_ticker" ${state.dlStreams.has("book_ticker") ? "checked" : ""} /> 盘口 BBO (book_ticker)</label>
        <label><input type="checkbox" class="dl-stream-chk" value="diff_depth" ${state.dlStreams.has("diff_depth") ? "checked" : ""} /> L2 深度（自动附带快照基线）</label>
        ${
          state.dlMarket === "usdm"
            ? `<label><input type="checkbox" class="dl-stream-chk" value="liquidation" ${state.dlStreams.has("liquidation") ? "checked" : ""} /> 强平 (liquidation)</label>`
            : ""
        }
      </fieldset>

      <div class="field-grid">
        <label class="field">起点 UTC
          <input id="dl-start-utc" type="datetime-local" value="${esc(state.dlStartUtc)}" />
        </label>
        <label class="field">终点 UTC ${state.downloadMode === "smart_backfill" ? "（智能补齐自动锁定至当前水位）" : ""}
          <input id="dl-end-utc" type="datetime-local" value="${esc(state.dlEndUtc)}" ${state.downloadMode === "smart_backfill" ? "disabled" : ""} />
        </label>
      </div>

      <div class="sub">目标目录：<span class="mono">${esc(state.dataRoot)}</span></div>

      ${
        state.dlPreviewLoading
          ? `<div class="note-box">正在向 Recorder 估算目标时间窗与锁定不可变修订…</div>`
          : pv
            ? pv.error
              ? `<div class="feedback-bar err">${esc(pv.error)}</div>
                 ${
                   pv.error_detail
                     ? `<details><summary class="sub" style="cursor:pointer;">查看清理后的技术错误详情</summary><pre class="json-box" style="margin-top:6px;">${esc(pv.error_detail)}</pre></details>`
                     : ""
                 }`
              : `<div class="note-box">
                   <div><b>计划摘要 (${esc(pv.plan_digest)})</b></div>
                   <div style="margin-top:4px;">${esc(pv.summary_text)}</div>
                   ${pv.warmup_note ? `<div class="sub" style="margin-top:4px;">${esc(pv.warmup_note)}</div>` : ""}
                 </div>
                 <details>
                   <summary class="sub" style="cursor:pointer;">查看将提交的规范 MCP 请求参数（已锁定 revision_id）</summary>
                   <pre class="json-box" style="margin-top:6px;">${esc(JSON.stringify(pv.request_arguments, null, 2))}</pre>
                 </details>`
            : `<div class="sub">请先点击“计算补齐并预览”，核对目标时间窗、锁定修订与预计下载量后再提交。</div>`
      }
    </div>
    <div class="dialog-foot">
      <button id="btn-dl-close" title="仅收起弹窗，不影响后台正在运行的任务">收起</button>
      <button id="btn-dl-preview" ${state.dlPreviewLoading || state.dlSubmitting ? "disabled" : ""}>${state.dlPreviewLoading ? "估算中…" : "计算补齐并预览"}</button>
      <button id="btn-dl-submit" class="primary" ${!pv || Boolean(pv.error) || state.offline || state.dlPreviewLoading || state.dlSubmitting ? "disabled" : ""} title="${state.offline ? "离线模式下禁止联网下载" : "按同一不可变 revision_id 与计划摘要提交下载任务"}">${state.dlSubmitting ? "提交中…" : isTauriRuntime() ? "提交下载任务" : "保存请求 JSON"}</button>
    </div>
  `;

  document.getElementById("btn-dl-mode-manual")?.addEventListener("click", () => {
    state.downloadMode = "manual";
    invalidateDownloadPreview();
    renderDownloadDialogBody();
  });
  document.getElementById("btn-dl-mode-smart")?.addEventListener("click", () => {
    state.downloadMode = "smart_backfill";
    invalidateDownloadPreview();
    renderDownloadDialogBody();
  });
  document.getElementById("dl-market")?.addEventListener("change", (ev) => {
    state.dlMarket = (ev.target as HTMLSelectElement).value === "spot" ? "spot" : "usdm";
    if (state.dlMarket === "spot") state.dlStreams.delete("liquidation");
    invalidateDownloadPreview();
    renderDownloadDialogBody();
  });
  document.getElementById("dl-symbol")?.addEventListener("input", (ev) => {
    state.dlSymbol = (ev.target as HTMLInputElement).value.toUpperCase();
    invalidateDownloadPreview();
  });
  document.querySelectorAll<HTMLInputElement>(".dl-stream-chk").forEach((chk) => {
    chk.addEventListener("change", () => {
      if (chk.checked) state.dlStreams.add(chk.value);
      else state.dlStreams.delete(chk.value);
      invalidateDownloadPreview();
      renderDownloadDialogBody();
    });
  });
  document.getElementById("dl-start-utc")?.addEventListener("change", (ev) => {
    state.dlStartUtc = (ev.target as HTMLInputElement).value;
    invalidateDownloadPreview();
    renderDownloadDialogBody();
  });
  document.getElementById("dl-end-utc")?.addEventListener("change", (ev) => {
    state.dlEndUtc = (ev.target as HTMLInputElement).value;
    invalidateDownloadPreview();
    renderDownloadDialogBody();
  });
  document.getElementById("btn-dl-close")?.addEventListener("click", closeDownloadModal);
  document.getElementById("btn-dl-preview")?.addEventListener("click", () => void computeDownloadPreview());
  document.getElementById("btn-dl-submit")?.addEventListener("click", () => void submitDownloadPlan());
}

function renderTasksDialogBody(): void {
  const host = document.getElementById("tasks-dialog-content");
  if (!host) return;

  const localHtml = state.tasks.length
    ? state.tasks
        .map((t) => {
          const isActive = ["queued", "running", "cancel_requested"].includes(t.state);
          const pctAttr = t.total && t.total > 0 ? `value="${t.completed}" max="${t.total}"` : "";
          const elapsedS = ((t.updated_at_ms - t.started_at_ms) / 1000).toFixed(1);
          const partialCov = Boolean(t.result_ref && t.result_ref.partial_coverage === true);
          return `
            <div class="task-item">
              <div class="row" style="justify-content:space-between;">
                <b>${esc(t.operation)}</b>
                <div class="row">
                  ${partialCov ? `<span class="tag warn">部分覆盖</span>` : ""}
                  <span class="tag ${t.state === "completed" ? "ok" : t.state === "failed" ? "err" : isActive ? "warn" : "neutral"}">${esc(zhStatus(t.state))}</span>
                </div>
              </div>
              <div class="sub mono">${esc(t.scope)} · 阶段：${esc(t.stage)} · ${t.completed}${t.total !== null ? `/${t.total}` : ""} ${esc(t.unit)} · ${elapsedS}s</div>
              <progress ${pctAttr}></progress>
              ${t.error ? `<div class="down" style="font-size:12px;">${esc(t.error)}</div>` : ""}
              <div class="row">
                ${
                  isActive && t.cancel_capability !== "none"
                    ? `<button class="sm danger btn-cancel-local-task" data-task-id="${esc(t.id)}">${t.state === "cancel_requested" ? "正在停止…" : "取消任务"}</button>`
                    : ""
                }
                ${
                  t.state === "completed"
                    ? `<button class="sm primary btn-open-in-market" data-task-id="${esc(t.id)}">在行情中打开</button>`
                    : ""
                }
              </div>
            </div>
          `;
        })
        .join("")
    : `<div class="sub">当前暂无本地后台导入/扫描任务。</div>`;

  const remoteHtml = state.remoteRecorderJobs.length
    ? state.remoteRecorderJobs
        .map((j) => {
          const jid = String(j.job_id ?? j.id ?? "");
          const st = String(j.status ?? j.state ?? "unknown");
          const stLow = st.toLowerCase();
          const isActive = stLow === "queued" || stLow === "running" || stLow === "in_progress";
          const canResume = stLow === "cancelled" || stLow === "canceled" || stLow === "failed";
          const isCompleted = stLow === "completed" || stLow === "succeeded";
          const completedItems = Number(j.completed_items ?? 0);
          const totalItems = Number(j.total_items ?? 0);
          const pctAttr = totalItems > 0 ? `value="${completedItems}" max="${totalItems}"` : "";
          const errRaw = j.last_error ? sanitizeDownloadError(String(j.last_error)).detail : "";
          const specObj = j.spec && typeof j.spec === "object" ? (j.spec as Record<string, unknown>) : null;
          const specMkt = typeof specObj?.market === "string" ? specObj.market : "";
          const specSyms = Array.isArray(specObj?.symbols) ? specObj.symbols.map((s) => String(s)).join(",") : "";
          const specStreams = Array.isArray(specObj?.requested_streams)
            ? specObj.requested_streams.map((s) => String(s)).join(",")
            : "";
          const specRev =
            (typeof specObj?.revision_id === "string" && specObj.revision_id) ||
            (typeof j.revision_id === "string" && j.revision_id) ||
            "—";
          const specLine = specObj
            ? `${specMkt.toUpperCase()} ${specSyms || "—"} [${specStreams || "—"}]`
            : "旧任务（未持久化规格，重开会话需重新指定范围）";
          return `
            <div class="task-item">
              <div class="row" style="justify-content:space-between;">
                <b class="mono">Recorder Job · ${esc(jid)}</b>
                <span class="tag ${isCompleted ? "ok" : stLow === "failed" ? "err" : isActive ? "warn" : "neutral"}">${esc(zhStatus(st))}</span>
              </div>
              <div class="sub mono">修订 ${esc(specRev)} · ${esc(specLine)}</div>
              <div class="sub mono">已完成对象 ${esc(completedItems)}/${esc(totalItems || "?")} · 已校验字节 ${formatBytes(Number(j.completed_bytes ?? 0))}</div>
              <progress ${pctAttr}></progress>
              ${errRaw ? `<div class="down" style="font-size:12px;">${esc(errRaw)}</div>` : ""}
              <div class="row">
                ${isActive ? `<button class="sm danger btn-cancel-rec-job" data-job-id="${esc(jid)}">取消下载任务</button>` : ""}
                ${canResume ? `<button class="sm primary btn-resume-rec-job" data-job-id="${esc(jid)}">恢复下载 (核对并补下)</button>` : ""}
                ${isCompleted ? `<button class="sm btn-verify-rec-archive" data-job-id="${esc(jid)}">校验归档</button>` : ""}
                ${isCompleted ? `<button class="sm primary btn-index-rec-archive" data-job-id="${esc(jid)}">建立索引并打开行情</button>` : ""}
              </div>
            </div>
          `;
        })
        .join("")
    : `<div class="sub">暂无 Recorder 远端下载任务记录。</div>`;

  host.innerHTML = `
    <div class="card-head">
      <h2 id="tasks-dialog-title">后台任务中心</h2>
      <button id="btn-refresh-tasks-modal" class="sm">刷新状态</button>
    </div>
    <div class="dialog-body" role="status" aria-live="polite">
      <div class="sub"><b>本地索引与目录任务</b></div>
      ${localHtml}
      <div class="sub" style="margin-top:8px;"><b>Recorder 下载任务 (Go JobCoordinator)</b></div>
      ${remoteHtml}
    </div>
    <div class="dialog-foot">
      <button id="btn-tasks-close" title="仅收起任务窗口，不会终止正在运行的任务">收起</button>
    </div>
  `;

  document.getElementById("btn-tasks-close")?.addEventListener("click", closeTasksModal);
  document.getElementById("btn-refresh-tasks-modal")?.addEventListener("click", () => {
    void pollTasksOnce();
    void refreshRemoteRecorderJobs();
  });
  document.querySelectorAll<HTMLButtonElement>(".btn-cancel-local-task").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const tid = btn.dataset.taskId;
      if (!tid) return;
      await cancelBackgroundTask(tid);
      await pollTasksOnce();
    });
  });
  document.querySelectorAll<HTMLButtonElement>(".btn-open-in-market").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const tid = btn.dataset.taskId;
      const task = state.tasks.find((t) => t.id === tid);
      const refObj = task?.result_ref;
      if (refObj && typeof refObj.market === "string" && refObj.market) {
        const rm = refObj.market.toUpperCase();
        state.market = rm === "USDM" || rm === "USD_M_PERPETUAL" ? "USD_M" : rm;
      }
      if (refObj && typeof refObj.symbol === "string" && refObj.symbol) {
        state.symbol = refObj.symbol.toUpperCase();
      }
      closeTasksModal();
      state.page = "market_overview";
      bumpSession();
      await refreshAllDirectories();
      await loadFullMarketData();
    });
  });
  document.querySelectorAll<HTMLButtonElement>(".btn-cancel-rec-job").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const jid = btn.dataset.jobId;
      if (!jid) return;
      await runMcpTool("recorder", "manage_local_cache", { action: "cancel", job_id: jid, offline: state.offline }, false);
      await refreshRemoteRecorderJobs();
    });
  });
  document.querySelectorAll<HTMLButtonElement>(".btn-resume-rec-job").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const jid = btn.dataset.jobId;
      if (!jid) return;
      if (state.offline) {
        setFeedback("err", "已阻断：离线模式下禁止恢复远端下载，请先切换至在线模式。");
        renderPage();
        return;
      }
      await runMcpTool("recorder", "manage_local_cache", { action: "resume", job_id: jid, offline: false }, false);
      await refreshRemoteRecorderJobs();
      ensureTaskPolling();
    });
  });
  document.querySelectorAll<HTMLButtonElement>(".btn-verify-rec-archive").forEach((btn) => {
    btn.addEventListener("click", async () => {
      await runMcpTool("recorder", "manage_local_cache", { action: "inspect", verify: true, offline: true }, true);
    });
  });
  document.querySelectorAll<HTMLButtonElement>(".btn-index-rec-archive").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const jid = btn.dataset.jobId;
      if (!jid || !state.cfg) return;
      const meta = state.recorderJobMeta[jid];
      const jobObj = state.remoteRecorderJobs.find((x) => String(x.job_id ?? x.id ?? "") === jid);
      const spec =
        jobObj && jobObj.spec && typeof jobObj.spec === "object"
          ? (jobObj.spec as Record<string, unknown>)
          : null;
      const specSymbols = Array.isArray(spec?.symbols)
        ? spec.symbols.map((s) => String(s).trim().toUpperCase()).filter(Boolean)
        : [];
      const specStreams = Array.isArray(spec?.requested_streams)
        ? spec.requested_streams.map((s) => String(s).trim()).filter(Boolean)
        : [];
      const revId =
        (typeof spec?.revision_id === "string" && spec.revision_id.trim()) ||
        (typeof jobObj?.revision_id === "string" && jobObj.revision_id.trim()) ||
        meta?.revision_id ||
        null;
      const market =
        (typeof spec?.market === "string" && spec.market.trim()) || meta?.market || "";
      const symbol = specSymbols[0] || meta?.symbol || "";
      const streams = specStreams.length ? specStreams : meta?.streams?.length ? meta.streams : [];
      const startUtcNs =
        (typeof spec?.start_utc_ns === "string" && spec.start_utc_ns.trim()) ||
        (typeof spec?.start_utc_ns === "number" && Number.isFinite(spec.start_utc_ns) ? String(spec.start_utc_ns) : "") ||
        meta?.start_utc_ns ||
        null;
      const endUtcNs =
        (typeof spec?.end_utc_ns === "string" && spec.end_utc_ns.trim()) ||
        (typeof spec?.end_utc_ns === "number" && Number.isFinite(spec.end_utc_ns) ? String(spec.end_utc_ns) : "") ||
        meta?.end_utc_ns ||
        null;

      // Doc 22 Item 5: NEVER silently fall back to current download form state (state.dlMarket/state.dlStreams/null)
      // when reopening a legacy job that lacks a persisted JobSpec!
      if (!revId || !market || !symbol || !streams.length || !startUtcNs || !endUtcNs) {
        setFeedback(
          "err",
          `已阻断建索引：任务 ${jid} 缺少持久化规格（revision_id / 市场 / 标的 / 流 / 时间窗），禁止静默回退当前表单参数。请在下载面板重新选择范围并确认后建立索引。`,
        );
        renderPage();
        return;
      }

      const exportScript = deriveArchiveExportScript(state.cfg.default_research_script);
      try {
        const task = await startArchiveIndexTask({
          dataRoot: state.dataRoot,
          revisionId: revId,
          market,
          symbol,
          streams,
          startUtcNs,
          endUtcNs,
          pythonBin: state.cfg.default_python_bin,
          exportScript,
          appendExisting: true,
        });
        setFeedback("ok", `已启动归档建索引任务 ${task.id}（修订 ${revId} · ${market.toUpperCase()} ${symbol}），完成后可点击“在行情中打开”。`);
        ensureTaskPolling();
        await pollTasksOnce();
      } catch (err) {
        setFeedback("err", `启动归档建索引失败：${String(err)}`);
        renderPage();
      }
    });
  });
}

function mountChartsIfVisible(fitContent = false): void {
  const mainEl = document.getElementById("lwc-main");
  const flowEl = document.getElementById("lwc-flow");
  if (mainEl) {
    chartCtrl.mount(mainEl, flowEl, state.themeResolved, (hover) => {
      state.hoverInfo = hover;
      const leg = document.getElementById("chart-legend");
      if (leg) leg.innerHTML = renderLegendHtml();
    });
    chartCtrl.updateData({
      trackMode: state.trackMode,
      clockMode: state.clockMode,
      bars: state.klineData?.bars ?? [],
      quotes: state.quoteData?.points ?? [],
      l2Frames: state.l2Data?.frames ?? [],
      comparePoints: state.compareData?.points ?? [],
      showVwap: state.showVwap,
      fitContent,
    });
  }

  const scatterCanvas = document.getElementById("big-trades-canvas") as HTMLCanvasElement | null;
  if (scatterCanvas) {
    renderBigTradesScatter(
      scatterCanvas,
      state.analyticsData?.big_trades ?? [],
      state.themeResolved,
      state.timezone,
    );
  }
}

function ensureAppShellMounted(): void {
  const root = document.getElementById("app");
  if (!root || document.getElementById("page-root")) return;
  root.innerHTML = `
    <div class="app-shell">
      <header class="topbar">
        <div class="brand"><span class="brand-mark"></span>${esc(ZH.appTitle)}</div>
        <div class="topbar-controls">
          <button id="btn-offline-toggle" class="sm" aria-pressed="${state.offline}" title="离线模式下严禁发起任何在线 HTTP 请求">${state.offline ? "离线模式" : "在线模式"}</button>
          <button id="btn-tz-toggle" class="sm" title="切换 UTC 与本地时间显示">${esc(state.timezone)}</button>
          <label class="sub row" style="gap:4px;">外观
            <select id="appearance-select" class="sm" aria-label="外观主题">
              <option value="system" ${state.themePref === "system" ? "selected" : ""}>跟随系统</option>
              <option value="light" ${state.themePref === "light" ? "selected" : ""}>浅色</option>
              <option value="dark" ${state.themePref === "dark" ? "selected" : ""}>深色</option>
            </select>
          </label>
          <button id="btn-open-tasks" class="sm" title="打开后台任务中心（查看进度或取消任务）">任务</button>
          <button id="btn-open-download" class="sm primary" title="在同一窗口打开下载与智能补齐面板">下载数据</button>
        </div>
      </header>
      <div class="workspace-body">
        <nav class="sidebar" role="tablist" aria-label="主导航">
          ${(["market_overview", "market_replay", "research_workspace", "data_catalog", "history_compare"] as PageId[])
            .map(
              (pid) =>
                `<button class="nav-btn" data-page="${pid}" role="tab" aria-selected="${state.page === pid}">${esc(ZH.pages[pid])}</button>`,
            )
            .join("")}
          <div class="sidebar-footer">
            <span class="sub">M-NT4.6 · 零合成数据</span>
            <span class="sub mono">${esc(isTauriRuntime() ? "Tauri 桌面端" : "浏览器只读预览")}</span>
          </div>
        </nav>
        <main id="page-root" class="main-pane"></main>
      </div>
    </div>
    <div id="modal-root">
      <dialog id="download-dialog" class="wb-dialog" aria-labelledby="download-dialog-title">
        <div id="download-dialog-content"></div>
      </dialog>
      <dialog id="tasks-dialog" class="wb-dialog" aria-labelledby="tasks-dialog-title">
        <div id="tasks-dialog-content"></div>
      </dialog>
    </div>
  `;

  // Bind persistent topbar & nav listeners ONCE (never lost when page-root updates!)
  document.getElementById("btn-offline-toggle")?.addEventListener("click", () => {
    state.offline = !state.offline;
    invalidateDownloadPreview();
    const btn = document.getElementById("btn-offline-toggle");
    if (btn) {
      btn.setAttribute("aria-pressed", String(state.offline));
      btn.textContent = state.offline ? "离线模式" : "在线模式";
    }
    setFeedback("ok", state.offline ? "已切换至离线模式（严禁网络请求）。" : "已切换至在线模式（允许经确认的下载与估算）。");
    if (state.downloadModalOpen) renderDownloadDialogBody();
    renderPage();
  });

  document.getElementById("btn-tz-toggle")?.addEventListener("click", () => {
    state.timezone = state.timezone === "UTC" ? "Local" : "UTC";
    const btn = document.getElementById("btn-tz-toggle");
    if (btn) btn.textContent = state.timezone;
    renderPage();
  });

  document.getElementById("appearance-select")?.addEventListener("change", (ev) => {
    const pref = (ev.target as HTMLSelectElement).value as ThemePreference;
    state.themePref = pref;
    state.themeResolved = setThemePreference(pref);
    chartCtrl.applyTheme(state.themeResolved);
    mountChartsIfVisible(false);
  });

  document.getElementById("btn-open-download")?.addEventListener("click", () => openDownloadModal("btn-open-download"));
  document.getElementById("btn-open-tasks")?.addEventListener("click", () => openTasksModal("btn-open-tasks"));

  document.getElementById("download-dialog")?.addEventListener("cancel", (ev) => {
    ev.preventDefault();
    closeDownloadModal();
  });
  document.getElementById("tasks-dialog")?.addEventListener("cancel", (ev) => {
    ev.preventDefault();
    closeTasksModal();
  });

  document.querySelectorAll<HTMLButtonElement>(".nav-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const target = btn.dataset.page as PageId;
      if (!target) return;
      state.page = target;
      if (target === "market_replay") {
        state.viewMode = "causal_replay";
        void refreshVisibleSnapshot(false);
      } else if (target === "market_overview") {
        void refreshVisibleSnapshot(false);
      }
      document.querySelectorAll<HTMLButtonElement>(".nav-btn").forEach((b) => {
        b.setAttribute("aria-selected", String(b.dataset.page === state.page));
      });
      renderPage(true);
    });
  });

  // Keyboard shortcuts (Space: play/pause, ArrowLeft/Right: step in replay)
  window.addEventListener("keydown", (ev) => {
    const tag = (ev.target as HTMLElement | null)?.tagName;
    if (tag === "INPUT" || tag === "SELECT" || tag === "TEXTAREA") return;
    if (state.downloadModalOpen || state.tasksModalOpen) return;
    if (state.page !== "market_replay" && state.viewMode !== "causal_replay") return;
    if (ev.code === "Space") {
      ev.preventDefault();
      if (state.isPlaying) {
        stopPlayback();
        renderPage();
      } else {
        startPlayback();
      }
    } else if (ev.key === "ArrowLeft" && state.cursorIndex > 0) {
      ev.preventDefault();
      stopPlayback();
      state.cursorIndex -= 1;
      void refreshVisibleSnapshot(false);
    } else if (ev.key === "ArrowRight" && state.cursorIndex < state.fullTimelineStepsNs.length - 1) {
      ev.preventDefault();
      stopPlayback();
      state.cursorIndex += 1;
      void refreshVisibleSnapshot(false);
    }
  });
}

function renderPage(fitContent = false): void {
  ensureAppShellMounted();
  const pageRoot = document.getElementById("page-root");
  if (!pageRoot) return;

  // Update active nav highlight
  document.querySelectorAll<HTMLButtonElement>(".nav-btn").forEach((b) => {
    b.setAttribute("aria-selected", String(b.dataset.page === state.page));
  });

  const feedbackHtml = state.actionFeedback
    ? `<div class="feedback-bar ${state.actionFeedback.level}" role="status" aria-live="polite">
         <span>${esc(state.actionFeedback.message)}</span>
         <button id="btn-dismiss-feedback" class="sm">关闭提示</button>
       </div>`
    : "";

  let bodyHtml = "";
  if (state.page === "market_overview" || state.page === "market_replay") {
    bodyHtml = renderMarketPage();
  } else if (state.page === "data_catalog") {
    bodyHtml = renderCatalogPage();
  } else if (state.page === "research_workspace") {
    bodyHtml = renderResearchPage();
  } else {
    bodyHtml = renderHistoryPage();
  }

  // Dispose Lightweight Charts cleanly before replacing DOM host if host will be recreated
  chartCtrl.dispose();
  pageRoot.innerHTML = feedbackHtml + bodyHtml;
  bindPageHandlers();
  mountChartsIfVisible(fitContent);
  updateTopbarTaskBadge();
}

function bindPageHandlers(): void {
  document.getElementById("btn-dismiss-feedback")?.addEventListener("click", () => {
    state.actionFeedback = null;
    renderPage();
  });

  // Market & Replay controls
  document.getElementById("btn-view-full")?.addEventListener("click", () => {
    stopPlayback();
    state.viewMode = "historical_full_window";
    void refreshVisibleSnapshot(true);
  });
  document.getElementById("btn-view-causal")?.addEventListener("click", () => {
    stopPlayback();
    state.viewMode = "causal_replay";
    void refreshVisibleSnapshot(false);
  });
  document.getElementById("btn-clock-toggle")?.addEventListener("click", () => {
    state.clockMode = state.clockMode === "strategy_visible" ? "exchange_diagnostic" : "strategy_visible";
    bumpSession();
    setFeedback("ok", `已切换至 ${ZH.clock[state.clockMode]}`);
    void loadFullMarketData();
  });
  document.getElementById("chk-vwap")?.addEventListener("change", (ev) => {
    state.showVwap = (ev.target as HTMLInputElement).checked;
    mountChartsIfVisible(false);
  });
  document.getElementById("sel-market")?.addEventListener("change", (ev) => {
    state.market = (ev.target as HTMLSelectElement).value;
    bumpSession();
    void loadFullMarketData();
  });
  document.getElementById("sel-symbol")?.addEventListener("change", (ev) => {
    state.symbol = (ev.target as HTMLSelectElement).value;
    bumpSession();
    void loadFullMarketData();
  });
  document.getElementById("sel-compare")?.addEventListener("change", (ev) => {
    state.compareSymbol = (ev.target as HTMLSelectElement).value;
    void refreshVisibleSnapshot(false);
  });
  document.getElementById("sel-large-threshold")?.addEventListener("change", (ev) => {
    state.largeThresholdUsdt = Number((ev.target as HTMLSelectElement).value) || 100_000;
    void refreshVisibleSnapshot(false);
  });
  document.getElementById("sel-liq-filter")?.addEventListener("change", (ev) => {
    state.liqSymbolFilter = (ev.target as HTMLSelectElement).value;
    void refreshVisibleSnapshot(false);
  });

  document.querySelectorAll<HTMLButtonElement>(".track-mode-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const m = btn.dataset.trackMode as ReplayTrackMode;
      if (m && m !== state.trackMode) {
        stopPlayback();
        state.trackMode = m;
        void loadFullMarketData();
      }
    });
  });

  document.getElementById("btn-jump-l2-window")?.addEventListener("click", () => {
    stopPlayback();
    state.trackMode = "l2_orderbook";
    state.viewMode = "causal_replay";
    state.page = "market_replay";
    void loadFullMarketData();
  });

  // File import (browser input + Tauri native background import task)
  document.getElementById("browser-file-input")?.addEventListener("change", async (ev) => {
    const input = ev.target as HTMLInputElement;
    if (!input.files || !input.files.length) return;
    const files = Array.from(input.files);
    if (isTauriRuntime()) {
      // Fallback if user used HTML input inside Tauri
      const sum = await importLocalBrowserFiles(files, false);
      setFeedback("ok", `已读取 ${files.length} 个文件（成交 ${sum.trades_inserted} / L2 ${sum.l2_frames_inserted}）`);
      await loadFullMarketData();
    } else {
      startBrowserImportTask(files, false, async (sum, err) => {
        if (err || !sum) {
          setFeedback("err", `导入未完成：${err ?? "未知错误"}`);
          renderPage();
          return;
        }
        bumpSession();
        if (sum.markets.length) state.market = sum.markets.find((m) => m !== "UNKNOWN") ?? sum.markets[0];
        if (sum.symbols.length) state.symbol = sum.symbols.find((s) => s !== "UNKNOWN") ?? sum.symbols[0];
        setFeedback(
          "ok",
          `导入完成：成交 ${sum.trades_inserted}（去重 ${sum.trades_deduplicated}）· L2 ${sum.l2_frames_inserted} · 强平 ${sum.liquidations_inserted ?? 0} · 报价 ${sum.quotes_inserted}`,
        );
        await refreshAllDirectories();
        await loadFullMarketData();
      });
      ensureTaskPolling();
    }
  });

  document.getElementById("btn-pick-import-files")?.addEventListener("click", async () => {
    if (!isTauriRuntime()) {
      document.getElementById("browser-file-input")?.click();
      return;
    }
    const paths = await pickFilesDialog("选择真实 Recorder 导出的 JSONL / CSV 行情文件", state.dataRoot);
    if (!paths.length) return;
    const task = await startImportTask({
      dataRoot: state.dataRoot,
      revisionId: state.dataInsp?.revision_id ?? null,
      filePaths: paths,
      appendExisting: true,
    });
    setFeedback("ok", `已提交后台导入任务 ${task.id}（可在任务中心查看进度或取消）`);
    ensureTaskPolling();
    await pollTasksOnce();
    openTasksModal("btn-open-tasks");
  });

  // Replay transport handlers
  document.getElementById("btn-play-toggle")?.addEventListener("click", () => {
    if (state.isPlaying) {
      stopPlayback();
      renderPage();
    } else {
      startPlayback();
    }
  });
  document.getElementById("btn-step-prev")?.addEventListener("click", () => {
    stopPlayback();
    state.viewMode = "causal_replay";
    if (state.cursorIndex > 0) {
      state.cursorIndex -= 1;
      void refreshVisibleSnapshot(false);
    }
  });
  document.getElementById("btn-step-next")?.addEventListener("click", () => {
    stopPlayback();
    state.viewMode = "causal_replay";
    if (state.cursorIndex < state.fullTimelineStepsNs.length - 1) {
      state.cursorIndex += 1;
      void refreshVisibleSnapshot(false);
    }
  });
  document.getElementById("sel-play-mode")?.addEventListener("change", (ev) => {
    state.playbackMode = (ev.target as HTMLSelectElement).value === "market_time" ? "market_time" : "event_step";
  });
  document.getElementById("sel-speed")?.addEventListener("change", (ev) => {
    state.speedMultiplier = Number((ev.target as HTMLSelectElement).value) || 1;
  });
  document.getElementById("replay-slider")?.addEventListener("input", (ev) => {
    stopPlayback();
    state.viewMode = "causal_replay";
    state.cursorIndex = Number((ev.target as HTMLInputElement).value) || 0;
    void refreshVisibleSnapshot(false);
  });
  document.getElementById("btn-next-gap")?.addEventListener("click", () => {
    const gaps = state.quoteData?.gap_segments ?? [];
    const cur = activeCutoffNs();
    if (!gaps.length || !cur) {
      setFeedback("warn", "当前窗口未检测到数据缺口。");
      renderPage();
      return;
    }
    const curBig = BigInt(cur);
    const nextGap = gaps.find(([gs]) => BigInt(gs) > curBig);
    if (!nextGap) {
      setFeedback("warn", "当前游标之后没有更多缺口。");
      renderPage();
      return;
    }
    const idx = state.fullTimelineStepsNs.findIndex((s) => BigInt(s) >= BigInt(nextGap[0]));
    if (idx >= 0) {
      stopPlayback();
      state.viewMode = "causal_replay";
      state.cursorIndex = idx;
      void refreshVisibleSnapshot(false);
    }
  });

  // L2 depth click detail
  document.querySelectorAll<HTMLElement>(".depth-row").forEach((row) => {
    row.addEventListener("click", () => {
      const side = row.dataset.depthSide as "ask" | "bid";
      const level = Number(row.dataset.depthLevel ?? 0);
      const price = Number(row.dataset.px ?? 0);
      const qty = Number(row.dataset.qty ?? 0);
      const cumQty = Number(row.dataset.cum ?? 0);
      state.selectedDepthRow = { side, level, price, qty, cumQty, notional: price * qty };
      renderPage(false);
    });
  });

  // FIXED Recorder query_orderbook: uses canonical market ("spot"|"usdm"), depth_levels (NOT top_k!), explicit offline!
  document.getElementById("btn-query-orderbook-reconstruct")?.addEventListener("click", () => {
    const recMkt = toRecorderMarket(state.market);
    if (!recMkt) {
      setFeedback("err", `不支持的市场类型 '${state.market}'：Recorder query_orderbook 仅支持 spot / usdm。`);
      renderPage();
      return;
    }
    const startNs = state.fullTimelineStepsNs[0] ?? undefined;
    const endNs = activeCutoffNs() ?? state.fullTimelineStepsNs[state.fullTimelineStepsNs.length - 1] ?? undefined;
    const args: Record<string, unknown> = {
      mode: "reconstruct",
      market: recMkt,
      symbol: state.symbol,
      depth_levels: 10,
      offline: state.offline,
    };
    if (startNs) args.start_utc_ns = startNs;
    if (endNs) args.end_utc_ns = endNs;
    if (state.dataInsp?.revision_id) args.revision_id = state.dataInsp.revision_id;
    void runMcpTool("recorder", "query_orderbook", args);
  });

  // FIXED Research freeze_dataset: explicit market mapping, source_id=dataRoot, valid clock_policy, and strict half-open [start, end)!
  document.getElementById("btn-open-freeze-confirm")?.addEventListener("click", () => {
    state.freezeConfirmOpen = true;
    renderPage();
  });
  document.getElementById("btn-cancel-freeze")?.addEventListener("click", () => {
    state.freezeConfirmOpen = false;
    renderPage();
  });
  document.getElementById("btn-confirm-freeze")?.addEventListener("click", async () => {
    state.freezeConfirmOpen = false;
    const resMkt = toResearchMarket(state.market);
    if (!resMkt) {
      setFeedback("err", `无法冻结：研究服务暂不支持市场 '${state.market}'（仅支持 SPOT / USD_M_PERPETUAL）。`);
      renderPage();
      return;
    }
    if (!state.symbol || state.symbol === "UNKNOWN") {
      setFeedback("err", "无法冻结：当前数据缺少明确标的归属（UNKNOWN）。");
      renderPage();
      return;
    }
    const startNs = state.fullTimelineStepsNs[0];
    const asOfNs = activeCutoffNs() ?? state.fullTimelineStepsNs[state.fullTimelineStepsNs.length - 1];
    if (!startNs || !asOfNs) {
      setFeedback("err", "无法冻结：当前未选中有效时间窗口。");
      renderPage();
      return;
    }
    const startBig = BigInt(startNs);
    const asOfBig = BigInt(asOfNs);
    const endExclusiveBig = asOfBig >= startBig ? asOfBig + 1n : startBig + 1n;
    const args: Record<string, unknown> = {
      source_id: state.dataRoot,
      market: resMkt,
      symbols: [state.symbol],
      streams: state.trackMode === "trade_klines" ? ["agg_trade", "book_ticker"] : ["book_ticker", "diff_depth"],
      clock_policy: state.clockMode === "strategy_visible" ? "recorder_receive_utc_ns" : "exchange_event_diagnostic",
      start_utc_ns: startBig.toString(),
      end_utc_ns: endExclusiveBig.toString(),
      require_complete: true,
    };
    if (state.dataInsp?.revision_id) args.revision_id = state.dataInsp.revision_id;
    await runMcpTool("research", "freeze_dataset", args);
  });

  // Catalog page handlers
  document.getElementById("btn-pick-data-root")?.addEventListener("click", async () => {
    const chosen = await pickFolderDialog("选择本地行情数据目录", state.dataRoot);
    if (!chosen) return;
    state.dataRoot = chosen;
    await mcpDisconnect("recorder");
    bumpSession();
    await refreshAllDirectories();
    await loadFullMarketData();
  });
  document.getElementById("btn-pick-ws-root")?.addEventListener("click", async () => {
    const chosen = await pickFolderDialog("选择研究工作区目录", state.workspaceRoot);
    if (!chosen) return;
    state.workspaceRoot = chosen;
    await mcpDisconnect("research");
    await refreshAllDirectories();
  });
  document.getElementById("btn-rescan-dirs")?.addEventListener("click", () => void refreshAllDirectories());
  document.getElementById("btn-run-diag")?.addEventListener("click", async () => {
    state.diag = await diagnoseToolchain();
    setFeedback(state.diag.ok ? "ok" : "warn", state.diag.ok ? "本地工具链自检通过。" : "部分工具链待配置，请查看详情。");
    state.lastMcpResult = state.diag as unknown as Record<string, unknown>;
    renderPage();
  });

  document.querySelectorAll<HTMLButtonElement>(".btn-import-one").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const idx = Number(btn.dataset.fileIdx ?? -1);
      const file = state.dataInsp?.exported_files[idx];
      if (!file) return;
      const task = await startImportTask({
        dataRoot: state.dataRoot,
        revisionId: state.dataInsp?.revision_id ?? null,
        filePaths: [file.file_path],
        appendExisting: true,
      });
      setFeedback("ok", `已提交后台导入任务 ${task.id}：${file.file_name}`);
      ensureTaskPolling();
      await pollTasksOnce();
      openTasksModal("btn-open-tasks");
    });
  });

  document.getElementById("btn-rec-overview")?.addEventListener("click", () => {
    const recMkt = toRecorderMarket(state.market);
    if (!recMkt) {
      setFeedback("err", `Recorder 仅支持 spot / usdm，不支持 '${state.market}'。`);
      renderPage();
      return;
    }
    void runMcpTool("recorder", "query_market_overview", { market: recMkt, symbol: state.symbol, offline: state.offline });
  });
  document.getElementById("btn-rec-cache-inspect")?.addEventListener("click", () =>
    void runMcpTool("recorder", "manage_local_cache", { action: "inspect", verify: true, offline: state.offline }),
  );
  document.getElementById("btn-rec-jobs")?.addEventListener("click", () => {
    void refreshRemoteRecorderJobs().then(() => openTasksModal("btn-open-tasks"));
  });

  // Benchmark handlers
  document.getElementById("sel-bench-suite")?.addEventListener("change", (ev) => {
    state.benchSelectedSuite = (ev.target as HTMLSelectElement).value;
  });
  document.getElementById("btn-run-bench")?.addEventListener("click", async () => {
    state.benchRunning = true;
    renderPage();
    try {
      state.benchReport = await runIsolatedBenchmark({
        suite: state.benchSelectedSuite,
        readonlyInput: state.benchReadonlyInput || null,
      });
      setFeedback("ok", `独立 Benchmark 完成：${state.benchReport.suite}（语义校验=${state.benchReport.semantic_verified}）`);
    } catch (err) {
      setFeedback("err", `Benchmark 运行失败：${String(err)}`);
    } finally {
      state.benchRunning = false;
      renderPage();
    }
  });

  // Research page handlers
  document.getElementById("btn-res-inspect")?.addEventListener("click", () => void runMcpTool("research", "inspect_datasets", {}));
  document.getElementById("btn-jobs-refresh")?.addEventListener("click", () => void runMcpTool("research", "list_jobs", {}));
  document.getElementById("btn-step1-register")?.addEventListener("click", () => {
    const resMkt = toResearchMarket(state.market);
    if (!resMkt) {
      setFeedback("err", `研究服务不支持市场 '${state.market}'。`);
      renderPage();
      return;
    }
    void runMcpTool("research", "register_experiment", {
      hypothesis: `真实盘口微结构验证 (${state.symbol})`,
      candidate_name: "neutral_bbo_imbalance_v1",
      market: resMkt,
      symbols: [state.symbol],
    });
  });
  document.getElementById("btn-res-export-feat")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets[0]?.dataset_id ?? "");
    void runMcpTool("research", "export_features", { dataset_id: dsId });
  });
  document.getElementById("btn-res-train")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets[0]?.dataset_id ?? "");
    const expId = state.wsInsp?.active_experiment_id ?? String(state.wsInsp?.experiments[0]?.experiment_id ?? "");
    void runMcpTool("research", "train_model", { dataset_id: dsId, experiment_id: expId });
  });
  document.getElementById("btn-step2-validate")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets[0]?.dataset_id ?? "");
    const expId = state.wsInsp?.active_experiment_id ?? String(state.wsInsp?.experiments[0]?.experiment_id ?? "");
    void runMcpTool("research", "validate_strategy", { dataset_id: dsId, experiment_id: expId });
  });
  document.getElementById("btn-step3-backtest")?.addEventListener("click", () => {
    const dsId = String(state.wsInsp?.datasets[0]?.dataset_id ?? "");
    const expId = state.wsInsp?.active_experiment_id ?? String(state.wsInsp?.experiments[0]?.experiment_id ?? "");
    void runMcpTool("research", "run_backtest", { dataset_id: dsId, experiment_id: expId, background: true });
  });

  // History page handlers
  document.querySelectorAll<HTMLButtonElement>(".btn-read-run").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const rid = btn.dataset.runId;
      if (!rid) return;
      const res = await runMcpTool("research", "read_artifact", { run_id: rid, kind: "fills", cursor: 0, limit: 50 }, false);
      if (res) {
        state.artifactPage = res;
        renderPage();
      }
    });
  });
}

async function bootstrap(): Promise<void> {
  onThemeChange((pref, resolved) => {
    state.themePref = pref;
    state.themeResolved = resolved;
    const sel = document.getElementById("appearance-select") as HTMLSelectElement | null;
    if (sel) sel.value = pref;
    chartCtrl.applyTheme(resolved);
    const scatterCanvas = document.getElementById("big-trades-canvas") as HTMLCanvasElement | null;
    if (scatterCanvas) {
      renderBigTradesScatter(scatterCanvas, state.analyticsData?.big_trades ?? [], resolved, state.timezone);
    }
  });

  const [cfg, caps, suites] = await Promise.all([
    getInitialConfig(),
    getAlignedCapabilities(),
    listBenchmarkSuites(),
  ]);
  state.cfg = cfg;
  state.caps = caps;
  state.benchSuites = suites;
  if (suites.length > 0) {
    state.benchSelectedSuite = suites[0].id;
  }
  state.dataRoot = cfg.default_data_root;
  state.workspaceRoot = cfg.default_workspace_root;
  if (caps.endpoints_catalog.length > 0) {
    state.selectedEndpointId = caps.endpoints_catalog[0].endpoint_id;
  }

  renderPage();
  await refreshAllDirectories();
  await loadFullMarketData();
}

void bootstrap();
