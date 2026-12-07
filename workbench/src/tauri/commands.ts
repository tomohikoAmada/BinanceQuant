/**
 * Typed Tauri command layer (M-WB1 1.3 / WD3).
 * In desktop Tauri runtime, EVERY command invokes the real Rust backend.
 * In browser dev/Playwright/Vitest mode (when __TAURI_INTERNALS__ is absent),
 * commands route cleanly to the deterministic gold-standard fixture adapter
 * (NO 700-line TS fake SQLite query engine!).
 */
import type {
  AlignedCapabilityManifest,
  BackgroundTaskSnapshot,
  BenchmarkReport,
  ClockMode,
  DataRootInspection,
  IndexImportSummary,
  IndexInventory,
  L2AsOfResponse,
  L2FramesResponse,
  MarketSnapshotResponse,
  ResearchWorkspaceInspection,
  SuiteCatalogEntry,
  SymbolSpecResponse,
  TimelineResponse,
  ToolchainDiagnostics,
  TradeKlinesResponse,
  WorkbenchConfig,
} from "../types";

declare global {
  interface Window {
    __TAURI_INTERNALS__?: unknown;
  }
}

export function isTauriRuntime(): boolean {
  return typeof window !== "undefined" && Boolean(window.__TAURI_INTERNALS__);
}

export async function invokeCommand<T>(cmd: string, args: Record<string, unknown> = {}): Promise<T> {
  if (!isTauriRuntime()) {
    if (import.meta.env.DEV || import.meta.env.MODE === "test" || import.meta.env.VITE_ENABLE_FIXTURES === "1") {
      const { dispatchFixtureCommand } = await import("../fixtures/goldFixtures");
      return dispatchFixtureCommand<T>(cmd, args);
    }
    throw new Error(`Tauri desktop runtime is required for command '${cmd}'`);
  }
  const { invoke } = await import("@tauri-apps/api/core");
  return invoke<T>(cmd, args);
}

export async function pickFolderDialog(title: string, defaultPath?: string): Promise<string | null> {
  if (!isTauriRuntime()) {
    return typeof window !== "undefined" ? window.prompt(title, defaultPath ?? "") : null;
  }
  const { open } = await import("@tauri-apps/plugin-dialog");
  const selected = await open({ directory: true, multiple: false, title, defaultPath });
  return typeof selected === "string" ? selected : null;
}

export async function pickFilesDialog(title: string, defaultPath?: string): Promise<string[]> {
  if (!isTauriRuntime()) return [];
  const { open } = await import("@tauri-apps/plugin-dialog");
  const selected = await open({
    directory: false,
    multiple: true,
    title,
    defaultPath,
    filters: [{ name: "行情导出文件 (JSONL / CSV)", extensions: ["jsonl", "ndjson", "csv"] }],
  });
  if (Array.isArray(selected)) return selected;
  if (typeof selected === "string") return [selected];
  return [];
}

export const getInitialConfig = () => invokeCommand<WorkbenchConfig>("get_initial_config");
export const diagnoseToolchain = () => invokeCommand<ToolchainDiagnostics>("diagnose_toolchain");
export const getAlignedCapabilities = () =>
  invokeCommand<AlignedCapabilityManifest>("get_aligned_capabilities");

export const inspectDataRoot = (path: string, offline: boolean) =>
  invokeCommand<DataRootInspection>("inspect_data_root", { path, offline });

export const inspectResearchWorkspace = (path: string) =>
  invokeCommand<ResearchWorkspaceInspection>("inspect_research_workspace", { path });

export const inspectIndexInventory = (dataRoot: string, revisionId?: string | null) =>
  invokeCommand<IndexInventory>("inspect_index_inventory", { dataRoot, revisionId: revisionId ?? null });

export const getSymbolSpec = (dataRoot: string, revisionId: string | null, market: string, symbol: string) =>
  invokeCommand<SymbolSpecResponse>("get_symbol_spec", { dataRoot, revisionId, market, symbol });

export const queryTimeline = (params: {
  dataRoot: string;
  revisionId?: string | null;
  market: string;
  symbol: string;
  startNs?: string | null;
  endNs?: string | null;
  clockMode: ClockMode;
  track: string;
  stepIndex?: number | null;
  targetTsNs?: string | null;
  maxSamples?: number;
}) =>
  invokeCommand<TimelineResponse>("query_timeline", {
    dataRoot: params.dataRoot,
    revisionId: params.revisionId ?? null,
    market: params.market,
    symbol: params.symbol,
    startNs: params.startNs ?? null,
    endNs: params.endNs ?? null,
    clockMode: params.clockMode,
    track: params.track,
    stepIndex: params.stepIndex ?? null,
    targetTsNs: params.targetTsNs ?? null,
    maxSamples: params.maxSamples ?? 300,
  });

export const queryMarketSnapshot = (params: {
  dataRoot: string;
  revisionId?: string | null;
  market: string;
  symbol: string;
  intervalNs?: string;
  startNs?: string | null;
  endNs?: string | null;
  clockMode: ClockMode;
  visibleCutoffNs?: string | null;
  maxPoints?: number;
  recentLimit?: number;
  l2MaxAgeNs?: string;
}) =>
  invokeCommand<MarketSnapshotResponse>("query_market_snapshot", {
    dataRoot: params.dataRoot,
    revisionId: params.revisionId ?? null,
    market: params.market,
    symbol: params.symbol,
    intervalNs: params.intervalNs ?? "60000000000",
    startNs: params.startNs ?? null,
    endNs: params.endNs ?? null,
    clockMode: params.clockMode,
    visibleCutoffNs: params.visibleCutoffNs ?? null,
    maxPoints: params.maxPoints ?? 400,
    recentLimit: params.recentLimit ?? 30,
    l2MaxAgeNs: params.l2MaxAgeNs ?? "30000000000",
  });

export const queryTradeKlines = (params: {
  dataRoot: string;
  revisionId?: string | null;
  market: string;
  symbol: string;
  intervalNs?: string;
  startNs?: string | null;
  endNs?: string | null;
  clockMode: ClockMode;
  visibleCutoffNs?: string | null;
}) =>
  invokeCommand<TradeKlinesResponse>("query_trade_klines", {
    dataRoot: params.dataRoot,
    revisionId: params.revisionId ?? null,
    market: params.market,
    symbol: params.symbol,
    intervalNs: params.intervalNs ?? "60000000000",
    startNs: params.startNs ?? null,
    endNs: params.endNs ?? null,
    clockMode: params.clockMode,
    visibleCutoffNs: params.visibleCutoffNs ?? null,
  });

export const queryL2Frames = (params: {
  dataRoot: string;
  revisionId?: string | null;
  market: string;
  symbol: string;
  startNs?: string | null;
  endNs?: string | null;
  clockMode: ClockMode;
  visibleCutoffNs?: string | null;
  limit?: number;
  offset?: number;
}) =>
  invokeCommand<L2FramesResponse>("query_l2_frames", {
    dataRoot: params.dataRoot,
    revisionId: params.revisionId ?? null,
    market: params.market,
    symbol: params.symbol,
    startNs: params.startNs ?? null,
    endNs: params.endNs ?? null,
    clockMode: params.clockMode,
    visibleCutoffNs: params.visibleCutoffNs ?? null,
    limit: params.limit ?? 500,
    offset: params.offset ?? 0,
  });

export const queryL2AsOf = (params: {
  dataRoot: string;
  revisionId?: string | null;
  market: string;
  symbol: string;
  clockMode: ClockMode;
  cursorTsNs: string;
  maxAgeNs?: string;
}) =>
  invokeCommand<L2AsOfResponse>("query_l2_as_of", {
    dataRoot: params.dataRoot,
    revisionId: params.revisionId ?? null,
    market: params.market,
    symbol: params.symbol,
    clockMode: params.clockMode,
    cursorTsNs: params.cursorTsNs,
    maxAgeNs: params.maxAgeNs ?? "30000000000",
  });

export const startImportTask = (params: {
  dataRoot: string;
  revisionId?: string | null;
  filePaths: string[];
  market?: string;
  symbol?: string;
  appendExisting?: boolean;
}) =>
  invokeCommand<BackgroundTaskSnapshot>("start_import_task", {
    dataRoot: params.dataRoot,
    revisionId: params.revisionId ?? null,
    filePaths: params.filePaths,
    market: params.market ?? null,
    symbol: params.symbol ?? null,
    appendExisting: params.appendExisting ?? true,
  });

export const startArchiveIndexTask = (params: {
  dataRoot: string;
  revisionId: string | null;
  market: string;
  symbol: string;
  streams: string[];
  startUtcNs?: string | null;
  endUtcNs?: string | null;
  pythonBin: string;
  exportScript: string;
  appendExisting?: boolean;
}) =>
  invokeCommand<BackgroundTaskSnapshot>("start_archive_index_task", {
    dataRoot: params.dataRoot,
    revisionId: params.revisionId,
    market: params.market,
    symbol: params.symbol,
    streams: params.streams,
    startUtcNs: params.startUtcNs ?? null,
    endUtcNs: params.endUtcNs ?? null,
    pythonBin: params.pythonBin,
    exportScript: params.exportScript,
    appendExisting: params.appendExisting ?? true,
  });

export const startDownloadPipeline = (params: {
  recorderBin: string;
  dataRoot: string;
  prefetchArguments: Record<string, unknown>;
  streams: string[];
  estimatedDownloadBytes?: number;
  startUtcNs?: string | null;
  endUtcNs?: string | null;
  autoIndex?: boolean;
}) =>
  invokeCommand<BackgroundTaskSnapshot>("start_download_pipeline", {
    recorderBin: params.recorderBin,
    dataRoot: params.dataRoot,
    prefetchArguments: params.prefetchArguments,
    streams: params.streams,
    estimatedDownloadBytes: params.estimatedDownloadBytes ?? 0,
    startUtcNs: params.startUtcNs ?? null,
    endUtcNs: params.endUtcNs ?? null,
    autoIndex: params.autoIndex ?? false,
  });

export const startScanTask = (path: string, offline: boolean) =>
  invokeCommand<BackgroundTaskSnapshot>("start_scan_task", { path, offline });

export const getBackgroundTasks = () => invokeCommand<BackgroundTaskSnapshot[]>("get_background_tasks");

export const cancelBackgroundTask = (taskId: string) =>
  invokeCommand<BackgroundTaskSnapshot | null>("cancel_background_task", { taskId });

export async function subscribeTasksChannel(
  onUpdate: (snap: BackgroundTaskSnapshot) => void,
): Promise<BackgroundTaskSnapshot[]> {
  if (!isTauriRuntime()) {
    return getBackgroundTasks();
  }
  const { invoke, Channel } = await import("@tauri-apps/api/core");
  const ch = new Channel<BackgroundTaskSnapshot>();
  ch.onmessage = onUpdate;
  return invoke<BackgroundTaskSnapshot[]>("subscribe_tasks", { onEvent: ch });
}

export const pollExternalJobsOnce = (params: {
  recorderBin: string;
  dataRoot: string;
  offline: boolean;
  pythonBin?: string;
  researchScript?: string;
  workspaceRoot?: string;
  researchJobIds?: string[];
}) =>
  invokeCommand<{
    recorder_jobs: Array<Record<string, unknown>>;
    research_jobs: Array<Record<string, unknown>>;
    tasks: BackgroundTaskSnapshot[];
  }>("poll_external_jobs_once", {
    recorderBin: params.recorderBin,
    dataRoot: params.dataRoot,
    offline: params.offline,
    pythonBin: params.pythonBin ?? null,
    researchScript: params.researchScript ?? null,
    workspaceRoot: params.workspaceRoot ?? null,
    researchJobIds: params.researchJobIds ?? [],
  });

export const listBenchmarkSuites = () => invokeCommand<SuiteCatalogEntry[]>("list_benchmark_suites");

export const runIsolatedBenchmark = (params: {
  suite: string;
  readonlyInput?: string | null;
  rowsOverride?: number | null;
  seedOverride?: number | null;
}) =>
  invokeCommand<BenchmarkReport>("run_isolated_benchmark", {
    suite: params.suite,
    readonlyInput: params.readonlyInput ?? null,
    rowsOverride: params.rowsOverride ?? null,
    seedOverride: params.seedOverride ?? null,
  });

export const importRealFilesToIndex = (params: {
  dataRoot: string;
  revisionId?: string | null;
  filePaths: string[];
  market?: string;
  symbol?: string;
  appendExisting?: boolean;
}) =>
  invokeCommand<IndexImportSummary>("import_real_files_to_index", {
    dataRoot: params.dataRoot,
    revisionId: params.revisionId ?? null,
    filePaths: params.filePaths,
    market: params.market ?? null,
    symbol: params.symbol ?? null,
    appendExisting: params.appendExisting ?? true,
  });

export async function mcpCallTool(params: {
  server: "recorder" | "research";
  cfg: WorkbenchConfig;
  dataRoot: string;
  workspaceRoot: string;
  toolName: string;
  arguments: Record<string, unknown>;
}): Promise<Record<string, unknown>> {
  const command = params.server === "recorder" ? params.cfg.default_recorder_bin : params.cfg.default_python_bin;
  const args =
    params.server === "recorder"
      ? ["serve"]
      : [params.cfg.default_research_script, "--workspace", params.workspaceRoot];
  const env: Record<string, string> =
    params.server === "recorder"
      ? { BINANCE_MCP_DATA_DIR: params.dataRoot }
      : { BQ_RESEARCH_WORKSPACE: params.workspaceRoot, BINANCE_MCP_DATA_DIR: params.dataRoot };

  return invokeCommand<Record<string, unknown>>("mcp_call_tool", {
    server: params.server,
    command,
    args,
    env,
    toolName: params.toolName,
    arguments: params.arguments,
  });
}

export const mcpDisconnect = (server: string) => invokeCommand<boolean>("mcp_disconnect", { server });
